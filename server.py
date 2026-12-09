#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Archive Mailbox API —— 两台归档机共用值班邮箱的取信 / 勾销服务。

设计要点（对应任务约束）：
  * 每次投递都把原始字节原样写入数据卷 eml/msg-<seq>.eml，全局 seq 单调
    递增、永不复用；内容相同的两次投递也是两条记录、两个原件文件。
  * 开取信单(POST /api/orders)时，把当时所有未销(active)的信按投递顺序
    快照编号为 1..N（单号 + 单内序号是取原件的唯一凭据）。
  * 结单(POST /api/orders/{id}/close)可勾销单上多封信；勾销只把信件置为
    canceled 并写入持久化 delete_tasks 队列。仅当没有任何未结单(open)
    引用该信时，队列才删除 .eml 原件；删除后容量立即释放。
  * 容量 = 卷内现存原件文件长度之和（DB 按 live 行 size 汇总，启动时与磁盘
    对账），余量不足返回 413。
  * 批量删信逐份进行，每份删除在 SQLite 事务中落账；进程在任意时刻被
    强杀（包括“刚删掉第一份”的故障点），重启时 recover() 会把队列
    全部办完，幂等删除，其他未结单与已投递未销邮件不受影响。

仅使用 Python 标准库。
"""
from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
import re
import secrets
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, parse_qs, unquote

log = logging.getLogger("archive-mailbox")

VERSION = "1.0.0"
DEFAULT_CAPACITY = 1024 * 1024 * 1024  # 1 GiB
DEFAULT_PORT = 8080
MAX_BODY_DEFAULT = 256 * 1024 * 1024  # 256 MiB，防止异常大请求撑爆内存


def env_int(name: str, default: int) -> int:
    try:
        return int(str(os.environ.get(name, "")).strip())
    except (ValueError, TypeError):
        return default


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def new_id(prefix: str) -> str:
    return f"{prefix}-{secrets.token_hex(6)}"


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str, **details):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details


class FaultController:
    """确定性故障注入：可让批量删信在“刚删掉第一份原件”后暂停。

    暂停只是测试钩子；真正的崩溃安全由持久化删除队列保证，即使强杀时
    正处于暂停，重启也会续办。
    """

    def __init__(self):
        # RLock：arm/disarm 在持锁期间会调用同样取锁的 status()
        self.lock = threading.RLock()
        self.armed = False
        self.paused = False
        self.point = None
        self.pause_started_at = None
        self.last_delete = None
        self.events = []
        self._release = threading.Event()

    def arm(self, point: str = "after_first_delete") -> dict:
        with self.lock:
            self.armed = True
            self.paused = False
            self.point = point
            self.pause_started_at = None
            self.last_delete = None
            self._release.clear()
            self.events.append({"at": now_iso(), "event": "armed", "point": point})
            return self.status()

    def disarm(self) -> dict:
        with self.lock:
            self.armed = False
            self.paused = False
            self._release.set()
            self.events.append({"at": now_iso(), "event": "disarmed"})
            return self.status()

    def release(self) -> dict:
        self._release.set()
        return {"released": True}

    def status(self) -> dict:
        with self.lock:
            return {
                "armed": self.armed,
                "paused": self.paused,
                "point": self.point,
                "pause_started_at": self.pause_started_at,
                "last_delete": self.last_delete,
                "events": list(self.events[-20:]),
            }

    def after_delete(self, info: dict) -> None:
        with self.lock:
            if not self.armed:
                return
            self.armed = False  # 一次性：只在本批第一份删除后暂停
            self.paused = True
            self.pause_started_at = now_iso()
            self.last_delete = dict(info)
            self.events.append({"at": now_iso(), "event": "paused_after_first_delete", **info})
            release_event = self._release
        # 等待测试放行；超时 300s 后自行继续，避免任何情况下永久挂起
        release_event.wait(timeout=300)
        with self.lock:
            self.paused = False
            self.events.append({"at": now_iso(), "event": "resumed"})


FAULT = FaultController()
STORE = None  # main() 中初始化


class Store:
    def __init__(self, data_dir: str, initial_capacity: int):
        self.data_dir = os.path.abspath(data_dir)
        self.eml_dir = os.path.join(self.data_dir, "eml")
        self.tmp_dir = os.path.join(self.data_dir, "tmp")
        os.makedirs(self.eml_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)
        self.db_path = os.path.join(self.data_dir, "mailbox.db")

        self.db_lock = threading.RLock()      # 保护共享连接与事务
        self.queue_lock = threading.Lock()   # 串行化删除队列排空
        self.ingest_lock = threading.Lock()  # 串行化投递的容量判定+落盘

        self.conn = sqlite3.connect(
            self.db_path, check_same_thread=False, isolation_level=None
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self._init_schema()
        if self.capacity_bytes() is None:
            self.set_capacity(initial_capacity, source="env")
        self.recover()

    # ---------------- schema / meta ----------------
    def _init_schema(self) -> None:
        c = self.conn
        c.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                k TEXT PRIMARY KEY,
                v TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS deliveries (
                seq INTEGER PRIMARY KEY,          -- 全局投递序号，单调永不复用
                public_id TEXT NOT NULL UNIQUE,
                file_name TEXT NOT NULL UNIQUE,    -- eml/msg-XXXXXXXXXX.eml
                size INTEGER NOT NULL,             -- 原件字节数（= 文件长度）
                sha256 TEXT NOT NULL,
                created_at TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'active',
                    -- active=在箱未销; canceled=已勾销但原件可能因他单引用而保留;
                    -- deleted=原件已删; lost/failed=崩溃残留/写入失败
                deleted_at TEXT
            );
            CREATE TABLE IF NOT EXISTS orders (
                id TEXT PRIMARY KEY,
                label TEXT,
                state TEXT NOT NULL DEFAULT 'open',  -- open=未结单; closed=已结单
                created_at TEXT NOT NULL,
                closed_at TEXT
            );
            CREATE TABLE IF NOT EXISTS order_items (
                order_id TEXT NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
                local_seq INTEGER NOT NULL,          -- 开单时按投递顺序从 1 编号
                delivery_seq INTEGER NOT NULL REFERENCES deliveries(seq),
                checked INTEGER NOT NULL DEFAULT 0,  -- 本单上是否已勾销
                checked_at TEXT,
                PRIMARY KEY (order_id, local_seq),
                UNIQUE (order_id, delivery_seq)
            );
            CREATE TABLE IF NOT EXISTS delete_tasks (
                delivery_seq INTEGER PRIMARY KEY REFERENCES deliveries(seq),
                batch_id TEXT NOT NULL,             -- 产生该删除意图的结单批次
                created_at TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_items_delivery ON order_items(delivery_seq);
            CREATE INDEX IF NOT EXISTS idx_orders_state ON orders(state);
            CREATE INDEX IF NOT EXISTS idx_deliveries_state ON deliveries(state);
            """
        )

    def capacity_bytes(self):
        with self.db_lock:
            row = self.conn.execute(
                "SELECT v FROM meta WHERE k='capacity_bytes'").fetchone()
        return int(row["v"]) if row else None

    def set_capacity(self, n: int, source: str = "api") -> dict:
        with self.db_lock:
            self.conn.execute(
                "INSERT INTO meta(k,v) VALUES('capacity_bytes',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (str(int(n)),),
            )
            self.conn.execute(
                "INSERT INTO meta(k,v) VALUES('capacity_source',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (source,),
            )
        return self.volume()

    def used_bytes(self) -> int:
        with self.db_lock:
            row = self.conn.execute(
                "SELECT COALESCE(SUM(size),0) AS u FROM deliveries "
                "WHERE state IN ('active','canceled')"
            ).fetchone()
        return int(row["u"])

    def volume(self) -> dict:
        cap = self.capacity_bytes() or DEFAULT_CAPACITY
        used = self.used_bytes()
        eml_count = 0
        try:
            eml_count = sum(
                1 for n in os.listdir(self.eml_dir)
                if n.endswith(".eml") and os.path.isfile(os.path.join(self.eml_dir, n))
            )
        except OSError:
            pass
        with self.db_lock:
            pending = self.conn.execute(
                "SELECT COUNT(*) AS c FROM delete_tasks"
            ).fetchone()["c"]
            src_row = self.conn.execute(
                "SELECT v FROM meta WHERE k='capacity_source'"
            ).fetchone()
        return {
            "capacity_bytes": cap,
            "used_bytes": used,
            "free_bytes": max(0, cap - used),
            "eml_files": eml_count,
            "pending_deletions": int(pending),
            "capacity_source": src_row["v"] if src_row else "default",
        }

    # ---------------- delivery ----------------
    def deliver(self, data: bytes) -> dict:
        with self.ingest_lock:
            cap = self.capacity_bytes() or DEFAULT_CAPACITY
            used = self.used_bytes()
            if used + len(data) > cap:
                raise ApiError(
                    413,
                    "CAPACITY_EXCEEDED",
                    "原件卷余量不足，本次投递被拒收",
                    capacity_bytes=cap,
                    used_bytes=used,
                    size_bytes=len(data),
                    free_bytes=max(0, cap - used),
                )
            ts = now_iso()
            with self.db_lock:
                seq = int(
                    self.conn.execute(
                        "SELECT COALESCE(MAX(seq),0)+1 AS s FROM deliveries"
                    ).fetchone()["s"]
                )
            public_id = f"msg-{seq:010d}"
            file_name = public_id + ".eml"
            digest = sha256_hex(data)
            with self.db_lock:
                self.conn.execute("BEGIN IMMEDIATE")
                try:
                    self.conn.execute(
                        "INSERT INTO deliveries"
                        "(seq,public_id,file_name,size,sha256,created_at,state) "
                        "VALUES(?,?,?,?,?,?,'active')",
                        (seq, public_id, file_name, len(data), digest, ts),
                    )
                    self.conn.execute("COMMIT")
                except Exception:
                    self.conn.execute("ROLLBACK")
                    raise
            # 原件落盘：临时文件 + fsync + 原子改名 + 目录 fsync
            tmp_path = os.path.join(
                self.tmp_dir, f".{file_name}.{uuid.uuid4().hex}.part"
            )
            final_path = os.path.join(self.eml_dir, file_name)
            try:
                with open(tmp_path, "wb") as f:
                    f.write(data)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_path, final_path)
                fsync_dir(self.eml_dir)
            except OSError as e:
                with self.db_lock:
                    self.conn.execute(
                        "UPDATE deliveries SET state='failed' WHERE seq=?", (seq,)
                    )
                raise ApiError(500, "WRITE_FAILED", f"原件写入失败: {e}") from e
            return {
                "seq": seq,
                "id": public_id,
                "file": f"eml/{file_name}",
                "size": len(data),
                "sha256": digest,
                "created_at": ts,
                "state": "active",
            }

    def list_messages(self, since: int = 0, limit: int = 500,
                      include_inactive: bool = True) -> dict:
        limit = max(1, min(int(limit), 10000))
        sql = "SELECT * FROM deliveries WHERE seq > ?"
        params = [int(since)]
        if not include_inactive:
            sql += " AND state='active'"
        sql += " ORDER BY seq ASC LIMIT ?"
        params.append(limit + 1)
        with self.db_lock:
            rows = self.conn.execute(sql, params).fetchall()
        has_more = len(rows) > limit
        rows = rows[:limit]
        items = [
            {
                "seq": r["seq"],
                "id": r["public_id"],
                "size": r["size"],
                "sha256": r["sha256"],
                "created_at": r["created_at"],
                "state": r["state"],
            }
            for r in rows
        ]
        next_since = items[-1]["seq"] if items else int(since)
        return {"items": items, "next_since": next_since, "has_more": has_more}

    def get_delivery(self, seq: int) -> sqlite3.Row:
        with self.db_lock:
            row = self.conn.execute(
                "SELECT * FROM deliveries WHERE seq=?", (int(seq),)
            ).fetchone()
        if row is None:
            raise ApiError(404, "MESSAGE_NOT_FOUND", f"投递序号不存在: {seq}")
        return row

    def read_delivery_bytes(self, row: sqlite3.Row) -> bytes:
        path = os.path.join(self.eml_dir, row["file_name"])
        if row["state"] in ("deleted",) or not os.path.exists(path):
            raise ApiError(
                410, "ORIGINAL_DELETED",
                f"原件 {row['public_id']} 已按销信流程删除",
                delivery_seq=row["seq"],
            )
        try:
            with open(path, "rb") as f:
                return f.read()
        except OSError as e:
            raise ApiError(410, "ORIGINAL_UNREADABLE", f"原件不可读: {e}") from e

    # ---------------- orders ----------------
    def create_order(self, label):
        oid = new_id("ord")
        ts = now_iso()
        with self.db_lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                self.conn.execute(
                    "INSERT INTO orders(id,label,state,created_at) "
                    "VALUES(?,?,'open',?)",
                    (oid, label, ts),
                )
                seqs = [
                    r["seq"]
                    for r in self.conn.execute(
                        "SELECT seq FROM deliveries WHERE state='active' ORDER BY seq ASC"
                    ).fetchall()
                ]
                for local, dseq in enumerate(seqs, start=1):
                    self.conn.execute(
                        "INSERT INTO order_items(order_id,local_seq,delivery_seq) "
                        "VALUES(?,?,?)",
                        (oid, local, dseq),
                    )
                self.conn.execute("COMMIT")
            except Exception:
                self.conn.execute("ROLLBACK")
                raise
        return self.order_dict(oid)

    def list_orders(self) -> list:
        with self.db_lock:
            rows = self.conn.execute(
                """SELECT o.*,
                          (SELECT COUNT(*) FROM order_items i WHERE i.order_id=o.id) AS letter_count,
                          (SELECT COUNT(*) FROM order_items i WHERE i.order_id=o.id AND i.checked=1) AS checked_count
                   FROM orders o ORDER BY o.created_at ASC, o.id ASC"""
            ).fetchall()
        return [dict(r) for r in rows]

    def order_dict(self, oid: str):
        with self.db_lock:
            o = self.conn.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
            if o is None:
                return None
            items = self.conn.execute(
                """SELECT i.local_seq AS seq, i.checked, i.checked_at,
                          d.seq AS delivery_seq, d.public_id AS delivery_id,
                          d.size, d.sha256, d.state AS delivery_state
                   FROM order_items i
                   JOIN deliveries d ON d.seq = i.delivery_seq
                   WHERE i.order_id=? ORDER BY i.local_seq ASC""",
                (oid,),
            ).fetchall()
        d = dict(o)
        d["letters"] = [dict(x) for x in items]
        d["letter_count"] = len(items)
        d["checked_count"] = sum(1 for x in items if x["checked"])
        return d

    def fetch_order_letter(self, oid: str, local_seq: int):
        order = self.order_dict(oid)
        if order is None:
            raise ApiError(404, "ORDER_NOT_FOUND", f"取信单不存在: {oid}")
        letter = next(
            (l for l in order["letters"] if l["seq"] == int(local_seq)), None
        )
        if letter is None:
            raise ApiError(
                404, "LETTER_NOT_ON_ORDER",
                f"序号 {local_seq} 不在取信单 {oid} 上（本单共 {order['letter_count']} 封）",
            )
        if order["state"] != "open":
            raise ApiError(
                409, "ORDER_CLOSED",
                f"取信单 {oid} 已结单，不能再凭单取件；"
                f"若该信仍被其他未结单引用，可用那些单号按原序号取回",
                order_id=oid,
            )
        row = self.get_delivery(letter["delivery_seq"])
        data = self.read_delivery_bytes(row)
        return order, letter, row, data

    def open_order_refs(self, delivery_seq: int) -> list:
        with self.db_lock:
            rows = self.conn.execute(
                """SELECT DISTINCT o.id, o.state
                   FROM orders o
                   JOIN order_items i ON i.order_id = o.id
                   WHERE i.delivery_seq=? AND o.state='open'
                   ORDER BY o.created_at ASC, o.id ASC""",
                (int(delivery_seq),),
            ).fetchall()
        return [r["id"] for r in rows]

    # ---------------- batch close / deletion queue ----------------
    def close_order(self, oid: str, targets, all_flag: bool, pause_hook=None) -> dict:
        with self.db_lock:
            o = self.conn.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
            if o is None:
                raise ApiError(404, "ORDER_NOT_FOUND", f"取信单不存在: {oid}")
            if o["state"] != "open":
                raise ApiError(409, "ORDER_CLOSED", f"取信单 {oid} 已结单，请勿重复结单")
            items = self.conn.execute(
                "SELECT local_seq, delivery_seq FROM order_items "
                "WHERE order_id=? ORDER BY local_seq ASC",
                (oid,),
            ).fetchall()
            by_seq = {r["local_seq"]: r for r in items}

            if all_flag:
                wanted = [r["local_seq"] for r in items]
            else:
                wanted = []
                for t in targets:
                    if isinstance(t, bool) or not isinstance(t, int):
                        raise ApiError(400, "BAD_SEQ", f"非法序号: {t!r}")
                    if t not in by_seq:
                        raise ApiError(
                            404, "LETTER_NOT_ON_ORDER",
                            f"序号 {t} 不在本单上（本单共 {len(items)} 封）",
                        )
                    if t not in wanted:
                        wanted.append(t)

            batch_id = new_id("bat")
            ts = now_iso()
            checked = [(ls, by_seq[ls]["delivery_seq"]) for ls in wanted]

            self.conn.execute("BEGIN IMMEDIATE")
            try:
                for ls, dseq in checked:
                    self.conn.execute(
                        "UPDATE order_items SET checked=1, checked_at=? "
                        "WHERE order_id=? AND local_seq=?",
                        (ts, oid, ls),
                    )
                    # 信件全局置为已销；若此前已被别的单勾销，状态保持 canceled
                    self.conn.execute(
                        "UPDATE deliveries SET state='canceled' "
                        "WHERE seq=? AND state='active'",
                        (dseq,),
                    )
                    # 持久化删除意图（同一封信只入队一次，batch_id 记首次批次）
                    self.conn.execute(
                        "INSERT OR IGNORE INTO delete_tasks"
                        "(delivery_seq,batch_id,created_at) VALUES(?,?,?)",
                        (dseq, batch_id, ts),
                    )
                self.conn.execute(
                    "UPDATE orders SET state='closed', closed_at=? WHERE id=?",
                    (ts, oid),
                )
                self.conn.execute("COMMIT")
            except Exception:
                self.conn.execute("ROLLBACK")
                raise

        drain = self.drain_queue(pause_hook=pause_hook)

        results = []
        for ls, dseq in checked:
            with self.db_lock:
                row = self.conn.execute(
                    "SELECT public_id,state FROM deliveries WHERE seq=?", (dseq,)
                ).fetchone()
            blockers = self.open_order_refs(dseq) if row["state"] == "canceled" else []
            if row["state"] == "deleted":
                action = "deleted"
            elif blockers:
                action = "retained"
            else:
                action = row["state"]
            results.append({
                "seq": ls,
                "delivery_seq": dseq,
                "delivery_id": row["public_id"],
                "action": action,
                "blockers": blockers,
            })
        return {
            "order": self.order_dict(oid),
            "batch_id": batch_id,
            "checked_seqs": wanted,
            "results": results,
            "deletions": drain,
            "volume": self.volume(),
        }

    def drain_queue(self, pause_hook=None) -> list:
        """排空删除队列：无未结单引用的信才真正 unlink。幂等、可重入恢复。"""
        done = []
        with self.queue_lock:
            with self.db_lock:
                tasks = self.conn.execute(
                    """SELECT t.delivery_seq AS dseq, t.batch_id AS batch_id,
                              d.file_name AS fname, d.state AS dstate
                       FROM delete_tasks t
                       JOIN deliveries d ON d.seq = t.delivery_seq
                       ORDER BY t.rowid ASC"""
                ).fetchall()
            for t in tasks:
                dseq = t["dseq"]
                blockers = self.open_order_refs(dseq)
                if blockers:
                    done.append({
                        "delivery_seq": dseq,
                        "batch_id": t["batch_id"],
                        "action": "retained",
                        "blockers": blockers,
                    })
                    continue
                path = os.path.join(self.eml_dir, t["fname"])
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass  # 崩溃在 unlink 与落账之间：幂等继续
                fsync_dir(self.eml_dir)
                with self.db_lock:
                    self.conn.execute("BEGIN IMMEDIATE")
                    try:
                        self.conn.execute(
                            "UPDATE deliveries SET state='deleted', deleted_at=? "
                            "WHERE seq=?",
                            (now_iso(), dseq),
                        )
                        self.conn.execute(
                            "DELETE FROM delete_tasks WHERE delivery_seq=?", (dseq,)
                        )
                        self.conn.execute("COMMIT")
                    except Exception:
                        self.conn.execute("ROLLBACK")
                        raise
                item = {
                    "delivery_seq": dseq,
                    "batch_id": t["batch_id"],
                    "action": "deleted",
                    "file": t["fname"],
                }
                done.append(item)
                log.info("deleted original %s (batch %s)", t["fname"], t["batch_id"])
                if pause_hook is not None:
                    pause_hook({"delivery_seq": dseq, "batch_id": t["batch_id"],
                                "file": t["fname"]})
        return done

    def list_delete_tasks(self) -> list:
        with self.db_lock:
            rows = self.conn.execute(
                """SELECT t.delivery_seq, t.batch_id, t.created_at, t.attempts,
                          d.public_id, d.file_name, d.state
                   FROM delete_tasks t JOIN deliveries d ON d.seq=t.delivery_seq
                   ORDER BY t.rowid ASC"""
            ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["blockers"] = self.open_order_refs(r["delivery_seq"])
            out.append(d)
        return out

    # ---------------- crash recovery / reconciliation ----------------
    def recover(self) -> dict:
        report = {
            "removed_orphan_files": [],
            "removed_leftover_files": [],
            "removed_tmp_parts": [],
            "marked_lost": [],
            "deletions": [],
        }
        with self.db_lock:
            rows = self.conn.execute(
                "SELECT seq,file_name,state FROM deliveries"
            ).fetchall()
        known = {r["file_name"]: r for r in rows}

        try:
            disk_names = os.listdir(self.eml_dir)
        except OSError:
            disk_names = []
        for name in disk_names:
            p = os.path.join(self.eml_dir, name)
            if not os.path.isfile(p):
                continue
            row = known.get(name)
            if row is None:
                try:
                    os.unlink(p)
                    report["removed_orphan_files"].append(name)
                except OSError:
                    pass
            elif row["state"] == "deleted":
                try:
                    os.unlink(p)
                    report["removed_leftover_files"].append(name)
                except OSError:
                    pass

        try:
            tmp_names = os.listdir(self.tmp_dir)
        except OSError:
            tmp_names = []
        for name in tmp_names:
            if name.startswith(".") and name.endswith(".part"):
                try:
                    os.unlink(os.path.join(self.tmp_dir, name))
                    report["removed_tmp_parts"].append(name)
                except OSError:
                    pass

        for r in rows:
            if r["state"] in ("active", "canceled"):
                if not os.path.exists(os.path.join(self.eml_dir, r["file_name"])):
                    with self.db_lock:
                        self.conn.execute(
                            "UPDATE deliveries SET state='lost' "
                            "WHERE seq=? AND state IN ('active','canceled')",
                            (r["seq"],),
                        )
                    report["marked_lost"].append(r["file_name"])

        # 关键：重启后把持久化的批量销信队列办完（启动恢复不注入暂停）
        report["deletions"] = self.drain_queue(pause_hook=None)
        log.info("recovery complete: %s", {
            k: (len(v) if isinstance(v, list) else v) for k, v in report.items()
        })
        return report
# ---------------- HTTP 工具 ----------------
def read_chunked(rfile, max_total: int) -> bytes:
    out = bytearray()
    while True:
        line = rfile.readline()
        if not line:
            break
        size_part = line.strip().split(b";", 1)[0]
        try:
            size = int(size_part, 16)
        except ValueError:
            raise ApiError(400, "BAD_CHUNKED", "非法的 chunked 编码")
        if size == 0:
            rfile.readline()
            break
        chunk = rfile.read(size)
        if len(chunk) != size:
            raise ApiError(400, "BAD_CHUNKED", "chunk 长度不足")
        out.extend(chunk)
        rfile.read(2)  # 块尾 CRLF
        if len(out) > max_total:
            raise ApiError(413, "BODY_TOO_LARGE", "投递内容超过大小上限")
    return bytes(out)


def parse_multipart(body: bytes, content_type: str):
    m = re.search(r'boundary=(?:"([^"]+)"|([^;]+))', content_type, re.I)
    if not m:
        return None, None
    boundary = (m.group(1) or m.group(2) or "").strip().encode()
    if not boundary:
        return None, None
    delim = b"--" + boundary
    for part in body.split(delim):
        if not part or part in (b"--", b"--\r\n", b"\r\n"):
            continue
        if part.startswith(b"\r\n"):
            part = part[2:]
        header_blob, sep, content = part.partition(b"\r\n\r\n")
        if not sep:
            continue
        headers = header_blob.decode("utf-8", "replace")
        if content.endswith(b"\r\n"):
            content = content[:-2]
        fn = None
        fm = re.search(r'filename="([^"]*)"', headers, re.I)
        if fm:
            fn = fm.group(1)
        if fn is not None or "content-disposition" in headers.lower():
            return content, fn
    return None, None


def decode_delivery_payload(payload: dict) -> bytes:
    for key in ("eml_base64", "content_base64", "eml_b64", "data_base64", "file_base64"):
        if key in payload and payload[key] is not None:
            try:
                return base64.b64decode(str(payload[key]), validate=True)
            except (binascii.Error, ValueError) as e:
                raise ApiError(400, "BAD_BASE64", f"{key} 不是合法 base64: {e}")
    if "eml" in payload and payload["eml"] is not None:
        v = payload["eml"]
        if isinstance(v, (dict, list)):
            raise ApiError(400, "BAD_PAYLOAD", "eml 字段应为字符串")
        try:
            return base64.b64decode(str(v), validate=True)
        except (binascii.Error, ValueError):
            return str(v).encode("utf-8")
    if "content" in payload and payload["content"] is not None:
        return str(payload["content"]).encode("utf-8")
    if "data" in payload and payload["data"] is not None:
        v = payload["data"]
        if isinstance(v, str):
            try:
                return base64.b64decode(v, validate=True)
            except (binascii.Error, ValueError):
                return v.encode("utf-8")
        if isinstance(v, (bytes, bytearray)):
            return bytes(v)
    raise ApiError(400, "EMPTY_DELIVERY",
                   "JSON 投递需提供 eml_base64 / content / eml 字段")


def q1(qs: dict, key: str, default=None):
    v = qs.get(key)
    return v[0] if v else default


INDEX = {
    "service": "archive-mailbox",
    "version": VERSION,
    "description": "两台归档机共用值班邮箱：投递留 .eml 原件；开单按投递顺序编号；凭单号+序号取原件；结单勾销多封信；删除队列崩溃可续办。",
    "endpoints": [
        "GET  /healthz",
        "GET  /api/info",
        "GET  /api/volume",
        "PUT  /api/admin/capacity  {\"capacity_bytes\": 1024}",
        "POST /api/messages                 （raw .eml 字节 / multipart 文件 / JSON base64）",
        "GET  /api/messages?since=<全局序号>",
        "GET  /api/messages/<seq>           （按全局投递序号取原件）",
        "POST /api/orders                   {\"label\":\"...\"}  开取信单并快照编号",
        "GET  /api/orders",
        "GET  /api/orders/<oid>",
        "GET  /api/orders/<oid>/letters/<local_seq>   （凭单号+序号取 .eml 原件）",
        "GET  /api/fetch?order_id=<oid>&seq=<local_seq>",
        "POST /api/orders/<oid>/close       {\"seqs\":[1,2]} 或 {\"all\":true}  结单并勾销",
        "GET  /api/admin/deletions",
        "POST /api/admin/recover",
        "POST /api/admin/fault/arm",
        "GET  /api/admin/fault/status",
        "POST /api/admin/fault/release",
    ],
}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = f"archive-mailbox/{VERSION}"

    def log_message(self, fmt, *args):
        log.info("%s - %s", self.address_string(), fmt % args)

    # ---------- response helpers ----------
    def send_json(self, obj, status: int = 200):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def send_eml(self, data: bytes, extra_headers: dict, status: int = 200):
        self.send_response(status)
        self.send_header("Content-Type", "message/rfc822")
        self.send_header("Content-Length", str(len(data)))
        for k, v in extra_headers.items():
            self.send_header(k, str(v))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def send_api_error(self, e: ApiError):
        self.send_json(
            {"error": {"code": e.code, "message": e.message, "details": e.details}},
            e.status,
        )

    # ---------- request helpers ----------
    def read_body(self) -> bytes:
        max_body = env_int("MAILBOX_MAX_BODY_BYTES", MAX_BODY_DEFAULT)
        # curl 对较大的投递体会发 Expect: 100-continue；先回 100 让客户端立即发体
        expect = self.headers.get("Expect", "") or ""
        if "100-continue" in expect.lower():
            try:
                self.wfile.write(b"HTTP/1.1 100 Continue\r\n\r\n")
                self.wfile.flush()
            except OSError:
                pass
        te = self.headers.get("Transfer-Encoding", "").lower()
        if "chunked" in te:
            return read_chunked(self.rfile, max_body)
        cl = self.headers.get("Content-Length")
        if cl is None:
            return b""
        n = int(cl)
        if n < 0:
            raise ApiError(400, "BAD_CONTENT_LENGTH", "非法 Content-Length")
        if n > max_body:
            raise ApiError(413, "BODY_TOO_LARGE",
                           f"投递体 {n} 字节超过上限 {max_body}")
        return self.rfile.read(n) if n else b""

    def read_json_body(self) -> dict:
        raw = self.read_body()
        if not raw.strip():
            return {}
        try:
            obj = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as e:
            raise ApiError(400, "BAD_JSON", f"请求体不是合法 JSON: {e}")
        if not isinstance(obj, dict):
            raise ApiError(400, "BAD_JSON", "JSON 请求体必须是对象")
        return obj

    # ---------- dispatch ----------
    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")

    def do_PUT(self):
        self._dispatch("PUT")

    def do_DELETE(self):
        self._dispatch("DELETE")

    def _dispatch(self, method: str):
        try:
            parts = urlsplit(self.path)
            path = unquote(parts.path)
            if len(path) > 1 and path.endswith("/"):
                path = path.rstrip("/")
            qs = parse_qs(parts.query, keep_blank_values=True)
            for m, rx, fn in ROUTES:
                if m != method:
                    continue
                mt = rx.match(path)
                if mt:
                    fn(self, mt.groupdict(), qs)
                    return
            raise ApiError(404, "NOT_FOUND", f"没有这个接口: {method} {path}")
        except ApiError as e:
            try:
                self.send_api_error(e)
            except Exception:
                log.exception("failed to send error response")
        except Exception as e:  # noqa: BLE001
            log.exception("handler error")
            try:
                self.send_json(
                    {"error": {"code": "INTERNAL", "message": f"服务内部错误: {e}"}},
                    500,
                )
            except Exception:
                pass


def route(method: str, pattern: str):
    rx = re.compile("^" + pattern + "$")

    def deco(fn):
        ROUTES.append((method, rx, fn))
        return fn

    return deco


ROUTES = []


# ---------------- 端点实现 ----------------
@route("GET", r"/")
def h_index(h, g, q):
    h.send_json(INDEX)


@route("GET", r"/healthz")
@route("GET", r"/health")
@route("GET", r"/api/health")
def h_health(h, g, q):
    h.send_json({"ok": True, "status": "ok", "service": "archive-mailbox",
                 "version": VERSION, "time": now_iso()})


@route("GET", r"/api/info")
def h_info(h, g, q):
    h.send_json(INDEX)


@route("GET", r"/api/volume")
def h_volume(h, g, q):
    h.send_json({"ok": True, "volume": STORE.volume()})


@route("PUT", r"/api/admin/capacity")
@route("POST", r"/api/admin/capacity")
def h_capacity(h, g, q):
    p = h.read_json_body()
    raw = p.get("capacity_bytes", p.get("capacity", p.get("limit_bytes")))
    if raw is None:
        raise ApiError(400, "BAD_CAPACITY", "需要字段 capacity_bytes（非负整数）")
    try:
        n = int(raw)
    except (ValueError, TypeError):
        raise ApiError(400, "BAD_CAPACITY", f"容量必须是整数字节数: {raw!r}")
    if n < 0:
        raise ApiError(400, "BAD_CAPACITY", "容量不能为负")
    h.send_json({"ok": True, "volume": STORE.set_capacity(n, source="api")})


@route("POST", r"/api/messages")
@route("POST", r"/api/deliveries")
@route("POST", r"/api/mail")
@route("POST", r"/mailbox/deliver")
@route("POST", r"/deliver")
def h_deliver(h, g, q):
    ct = h.headers.get("Content-Type", "") or ""
    body = h.read_body()
    low = ct.lower()
    if "multipart/form-data" in low:
        data, filename = parse_multipart(body, ct)
        if data is None:
            raise ApiError(400, "NO_FILE", "multipart 投递中未找到文件部分")
        if filename:
            log.info("multipart delivery filename=%s bytes=%d", filename, len(data))
    elif "application/json" in low:
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as e:
            raise ApiError(400, "BAD_JSON", f"JSON 解析失败: {e}")
        if not isinstance(payload, dict):
            raise ApiError(400, "BAD_JSON", "JSON 投递体必须是对象")
        data = decode_delivery_payload(payload)
    else:
        data = body
    if not data:
        raise ApiError(400, "EMPTY_DELIVERY", "投递内容为空，拒收")
    rec = STORE.deliver(data)
    h.send_json({"ok": True, "delivery": rec, "volume": STORE.volume()}, 201)


@route("GET", r"/api/messages")
def h_list_messages(h, g, q):
    since = int(q1(q, "since", q1(q, "after", 0)) or 0)
    limit = int(q1(q, "limit", 500) or 500)
    active_only = q1(q, "active") in ("1", "true", "yes")
    h.send_json({"ok": True, **STORE.list_messages(since, limit, not active_only)})


@route("GET", r"/api/messages/(?P<seq>\d+)")
def h_get_message(h, g, q):
    row = STORE.get_delivery(int(g["seq"]))
    data = STORE.read_delivery_bytes(row)
    h.send_eml(data, {
        "X-Mailbox-Delivery-Seq": row["seq"],
        "X-Mailbox-Id": row["public_id"],
        "X-Mailbox-SHA256": row["sha256"],
        "Content-Disposition": f'inline; filename="{row["file_name"]}"',
    })


@route("POST", r"/api/orders")
@route("POST", r"/api/tickets")
@route("POST", r"/orders")
@route("POST", r"/tickets")
def h_create_order(h, g, q):
    try:
        p = h.read_json_body()
    except ApiError:
        p = {}
    label = p.get("label") or p.get("name") or q1(q, "label")
    order = STORE.create_order(str(label) if label else None)
    h.send_json({"ok": True, "order": order}, 201)


@route("GET", r"/api/orders")
@route("GET", r"/api/tickets")
@route("GET", r"/orders")
@route("GET", r"/tickets")
def h_list_orders(h, g, q):
    h.send_json({"ok": True, "orders": STORE.list_orders()})


@route("GET", r"/api/orders/(?P<oid>[A-Za-z0-9_.-]+)")
@route("GET", r"/api/tickets/(?P<oid>[A-Za-z0-9_.-]+)")
@route("GET", r"/orders/(?P<oid>[A-Za-z0-9_.-]+)")
def h_get_order(h, g, q):
    order = STORE.order_dict(g["oid"])
    if order is None:
        raise ApiError(404, "ORDER_NOT_FOUND", f"取信单不存在: {g['oid']}")
    h.send_json({"ok": True, "order": order})


@route("GET", r"/api/orders/(?P<oid>[A-Za-z0-9_.-]+)/letters")
@route("GET", r"/api/tickets/(?P<oid>[A-Za-z0-9_.-]+)/letters")
def h_order_letters(h, g, q):
    order = STORE.order_dict(g["oid"])
    if order is None:
        raise ApiError(404, "ORDER_NOT_FOUND", f"取信单不存在: {g['oid']}")
    h.send_json({"ok": True, "order_id": g["oid"], "letters": order["letters"]})


@route("GET", r"/api/orders/(?P<oid>[A-Za-z0-9_.-]+)/letters/(?P<lseq>\d+)")
@route("GET", r"/api/orders/(?P<oid>[A-Za-z0-9_.-]+)/messages/(?P<lseq>\d+)")
@route("GET", r"/api/orders/(?P<oid>[A-Za-z0-9_.-]+)/fetch/(?P<lseq>\d+)")
@route("GET", r"/api/tickets/(?P<oid>[A-Za-z0-9_.-]+)/letters/(?P<lseq>\d+)")
@route("GET", r"/api/tickets/(?P<oid>[A-Za-z0-9_.-]+)/fetch/(?P<lseq>\d+)")
def h_fetch_order_letter(h, g, q):
    order, letter, row, data = STORE.fetch_order_letter(g["oid"], int(g["lseq"]))
    h.send_eml(data, {
        "X-Mailbox-Order-Id": order["id"],
        "X-Mailbox-Local-Seq": letter["seq"],
        "X-Mailbox-Delivery-Seq": letter["delivery_seq"],
        "X-Mailbox-Id": letter["delivery_id"],
        "X-Mailbox-SHA256": letter["sha256"],
        "Content-Disposition": f'inline; filename="{row["file_name"]}"',
    })


@route("GET", r"/api/fetch")
def h_fetch_query(h, g, q):
    oid = q1(q, "order_id", q1(q, "order", q1(q, "ticket")))
    lseq = q1(q, "seq", q1(q, "local_seq", q1(q, "index")))
    if not oid or lseq is None:
        raise ApiError(400, "BAD_FETCH", "需要 query 参数 order_id 与 seq（单内序号）")
    order, letter, row, data = STORE.fetch_order_letter(oid, int(lseq))
    h.send_eml(data, {
        "X-Mailbox-Order-Id": order["id"],
        "X-Mailbox-Local-Seq": letter["seq"],
        "X-Mailbox-Delivery-Seq": letter["delivery_seq"],
        "X-Mailbox-SHA256": letter["sha256"],
    })


CLOSE_PATHS = r"(?:close|cancel|settle|checkout|complete|checkoff)"


@route("POST", rf"/api/orders/(?P<oid>[A-Za-z0-9_.-]+)/{CLOSE_PATHS}")
@route("POST", rf"/api/tickets/(?P<oid>[A-Za-z0-9_.-]+)/{CLOSE_PATHS}")
def h_close_order(h, g, q):
    p = h.read_json_body()
    raw_seqs = p.get(
        "seqs", p.get("sequences", p.get("checked", p.get("letters",
               p.get("local_seqs", p.get("check_seqs")))))
    )
    all_flag = bool(p.get("all", p.get("all_letters", p.get("check_all"))))
    if isinstance(raw_seqs, str) and raw_seqs.strip().lower() == "all":
        all_flag = True
        raw_seqs = None
    targets = []
    if isinstance(raw_seqs, list):
        for x in raw_seqs:
            if isinstance(x, bool):
                raise ApiError(400, "BAD_SEQ", f"非法序号: {x!r}")
            try:
                targets.append(int(x))
            except (ValueError, TypeError):
                raise ApiError(400, "BAD_SEQ", f"序号必须是整数: {x!r}")
    elif raw_seqs is not None:
        raise ApiError(400, "BAD_SEQS", "seqs 必须是整数数组或 \"all\"")
    fault_header = h.headers.get("X-Fault-Pause-After-First-Delete", "") or ""
    if fault_header.strip().lower() in ("1", "true", "yes", "after_first_delete"):
        FAULT.arm("after_first_delete-header")
    report = STORE.close_order(
        g["oid"], targets, all_flag, pause_hook=FAULT.after_delete
    )
    h.send_json({"ok": True, **report})


@route("GET", r"/api/admin/deletions")
def h_admin_deletions(h, g, q):
    h.send_json({"ok": True, "tasks": STORE.list_delete_tasks()})


@route("POST", r"/api/admin/recover")
def h_admin_recover(h, g, q):
    h.send_json({"ok": True, "recovery": STORE.recover()})


@route("POST", r"/api/admin/fault/arm")
def h_fault_arm(h, g, q):
    p = {}
    try:
        p = h.read_json_body()
    except ApiError:
        pass
    h.send_json({"ok": True, "fault": FAULT.arm(p.get("point", "after_first_delete"))})


@route("POST", r"/api/admin/fault/release")
def h_fault_release(h, g, q):
    h.send_json({"ok": True, "fault": FAULT.release()})


@route("POST", r"/api/admin/fault/disarm")
def h_fault_disarm(h, g, q):
    h.send_json({"ok": True, "fault": FAULT.disarm()})


@route("GET", r"/api/admin/fault/status")
def h_fault_status(h, g, q):
    h.send_json({"ok": True, "fault": FAULT.status()})


# ---------------- main ----------------
def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    data_dir = os.environ.get("MAILBOX_DATA_DIR") or os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "data"
    )
    capacity = env_int("MAILBOX_CAPACITY_BYTES", DEFAULT_CAPACITY)
    host = os.environ.get("MAILBOX_HOST", "0.0.0.0")
    port = env_int("MAILBOX_PORT", env_int("PORT", DEFAULT_PORT))

    global STORE
    STORE = Store(data_dir, capacity)
    log.info("archive-mailbox %s starting: data=%s capacity=%d port=%d",
             VERSION, os.path.abspath(data_dir),
             STORE.capacity_bytes() or capacity, port)

    httpd = ThreadingHTTPServer((host, port), Handler)
    httpd.daemon_threads = True
    log.info("listening on http://%s:%d", host, port)
    try:
        httpd.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        log.info("shutting down (KeyboardInterrupt)")
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()

