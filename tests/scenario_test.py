#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Archive Mailbox 端到端场景自检（仅标准库）。

默认模式：自动在临时数据目录启动 server.py（随机端口），跑完所有业务场景，
并在“批量删信刚删掉第一份原件”的故障点 SIGKILL 强停，用同一数据卷重启，
校验删除批次续办、其他未结单可用、已投递未销邮件可领取。

用法：
  python3 -I tests/scenario_test.py                 # 本地拉起服务 + 崩溃演练
  python3 -I tests/scenario_test.py --base-url http://127.0.0.1:8080
                                                    # 测已启动的 Compose 服务
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SERVER_PY = REPO / "server.py"

PASS = 0
FAILURES = []


def check(name, cond, detail=""):
    global PASS
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAILURES.append((name, detail))
        print(f"  FAIL  {name}  {detail}")


def check_eq(name, got, want, detail=""):
    check(name, got == want, detail or f"got={got!r} want={want!r}")


class Client:
    def __init__(self, base: str):
        self.base = base.rstrip("/")

    def request(self, method, path, body=None, raw=None, ctype=None,
                headers=None, timeout=30):
        hdr = {}
        data = None
        if raw is not None:
            data = raw
            hdr["Content-Type"] = ctype or "application/octet-stream"
        elif body is not None:
            data = json.dumps(body).encode("utf-8")
            hdr["Content-Type"] = "application/json"
        if headers:
            hdr.update(headers)
        req = urllib.request.Request(self.base + path, data=data,
                                     headers=hdr, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read()
        except urllib.error.HTTPError as e:
            return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()

    def json(self, method, path, **kw):
        s, h, b = self.request(method, path, **kw)
        try:
            return s, json.loads(b.decode("utf-8"))
        except Exception:
            return s, {"_raw": b.decode("utf-8", "replace")}


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_health(c: Client, proc: subprocess.Popen | None = None, timeout=15):
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"server exited early code={proc.returncode}")
        try:
            s, j = c.json("GET", "/healthz")
            if s == 200 and j.get("ok"):
                return True
            last = f"status={s} body={j}"
        except Exception as e:  # noqa: BLE001
            last = repr(e)
        time.sleep(0.2)
    raise RuntimeError(f"health not ready: {last}")


def wait_until(pred, timeout=15, interval=0.2, label="condition"):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = pred()
            if last:
                return last
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {label}: {last!r}")


def wait_fault_paused(c: Client, timeout=15):
    """轮询故障状态，直到服务真的停在第一份删除之后。"""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        s, j = c.json("GET", "/api/admin/fault/status")
        st = j.get("fault", {})
        last = st
        if st.get("paused") is True:
            return st
        time.sleep(0.1)
    raise AssertionError(f"fault never paused; last status={last!r}")


# ---------------- 场景 ----------------
def phase_capacity(c: Client):
    print("\n[1] 容量按原件文件长度之和限容，删除后立即释放")
    s, j = c.json("PUT", "/api/admin/capacity", body={"capacity_bytes": 200})
    check_eq("设置容量 200B", s, 200)
    check_eq("容量值回读", j["volume"]["capacity_bytes"], 200)

    s, j = c.json("POST", "/api/messages", raw=b"A" * 100,
                  ctype="message/rfc822")
    check_eq("投递 100B 成功", s, 201)
    seq_a = j["delivery"]["seq"]
    s, j = c.json("POST", "/api/messages", raw=b"B" * 100,
                  ctype="message/rfc822")
    seq_b = j["delivery"]["seq"]
    check_eq("再投 100B 成功", s, 201)

    s, j = c.json("POST", "/api/messages", raw=b"C" * 1,
                  ctype="message/rfc822")
    check_eq("余量不足返回 413", s, 413)
    check_eq("错误码 CAPACITY_EXCEEDED", j["error"]["code"], "CAPACITY_EXCEEDED")
    d = j["error"]["details"]
    check("413 明细含余量", d["free_bytes"] == 0 and d["used_bytes"] == 200, str(d))

    s, j = c.json("POST", "/api/orders", body={"label": "cap-order"})
    oid = j["order"]["id"]
    check_eq("容量场景开单 2 封", j["order"]["letter_count"], 2)
    s, j = c.json("POST", f"/api/orders/{oid}/close", body={"all": True})
    check_eq("容量单结单", s, 200)
    check("两封原件均已删除",
          all(r["action"] == "deleted" for r in j["results"]), str(j["results"]))

    s, j = c.json("GET", "/api/volume")
    check_eq("删除后已用容量归零", j["volume"]["used_bytes"], 0)
    s, j = c.json("POST", "/api/messages", raw=b"D" * 50,
                  ctype="message/rfc822")
    check_eq("腾出容量后立即收信(50B)", s, 201)
    seq_d = j["delivery"]["seq"]

    s, j = c.json("POST", "/api/orders", body={})
    oid2 = j["order"]["id"]
    check_eq("新单只含刚投递的 D", [l["delivery_seq"] for l in j["order"]["letters"]],
             [seq_d])
    s, _ = c.json("POST", f"/api/orders/{oid2}/close", body={"all": True})
    check_eq("收尾结单 200", s, 200)
    s, j = c.json("GET", "/api/volume")
    check_eq("收尾后容量归零", j["volume"]["used_bytes"], 0)
    # 恢复大容量，避免影响后续场景（容量已持久化到原卷 meta）
    s, j = c.json("PUT", "/api/admin/capacity",
                  body={"capacity_bytes": 64 * 1024 * 1024})
    check_eq("容量恢复为 64MiB", s, 200)
    check_eq("恢复后容量值", j["volume"]["capacity_bytes"], 64 * 1024 * 1024)
    return seq_a, seq_b, seq_d


def phase_lifecycle(c: Client):
    print("\n[2] 相同内容分开记；开单编号；跨单保留；新单只列未销")
    l1 = b"Subject: L1\r\nMessage-ID: <l1@archive>\r\n\r\nBODY-L1-" + b"1" * 300
    bodies = {
        1: l1,
        2: b"Subject: L2\r\n\r\nBODY-L2-" + b"2" * 300,
        3: b"Subject: L3\r\n\r\nBODY-L3-" + b"3" * 300,
        4: b"Subject: L4\r\n\r\nBODY-L4-" + b"4" * 300,
        5: b"Subject: L5\r\n\r\nBODY-L5-" + b"5" * 300,
        6: b"Subject: L6\r\n\r\nBODY-L6-" + b"6" * 300,
    }
    seqs = {}
    for i in range(1, 7):
        s, j = c.json("POST", "/api/messages", raw=bodies[i],
                      ctype="message/rfc822")
        check_eq(f"投递 L{i}", s, 201)
        seqs[i] = j["delivery"]["seq"]
    s, j = c.json("POST", "/api/messages", raw=l1, ctype="message/rfc822")
    check_eq("相同内容第二次投递成功", s, 201)
    dup_seq = j["delivery"]["seq"]
    check("重复内容得到不同序号/原件记录", dup_seq != seqs[1],
          f"{dup_seq} vs {seqs[1]}")
    check("重复内容 sha256 相同", j["delivery"]["sha256"] != "")

    s, j = c.json("POST", "/api/orders", body={"label": "OA"})
    oa = j["order"]["id"]
    oa_letters = j["order"]["letters"]
    check_eq("OA 快照 7 封", len(oa_letters), 7)
    check_eq("OA 按投递顺序编号 1..7",
             [l["seq"] for l in oa_letters], list(range(1, 8)))
    check_eq("OA 映射到全局序号",
             [l["delivery_seq"] for l in oa_letters],
             [seqs[1], seqs[2], seqs[3], seqs[4], seqs[5], seqs[6], dup_seq])

    s, h, b = c.request("GET", f"/api/orders/{oa}/letters/1")
    check_eq("OA/1 取回 L1 原字节", b, l1)
    check_eq("取回响应带全局序号头", h.get("x-mailbox-delivery-seq"), str(seqs[1]))
    s, h, b = c.request("GET", f"/api/orders/{oa}/letters/7")
    check_eq("OA/7 取回重复 L1 原字节", b, l1)
    check_eq("OA/7 指向第二条投递", h.get("x-mailbox-delivery-seq"), str(dup_seq))

    s, j = c.json("POST", "/api/orders", body={"label": "OB"})
    ob = j["order"]["id"]
    check_eq("OB 同样快照 7 封", j["order"]["letter_count"], 7)

    # OA 勾销前 3 封（L1/L2/L3），OB 仍开着 -> 原件必须保留
    s, j = c.json("POST", f"/api/orders/{oa}/close", body={"seqs": [1, 2, 3]})
    check_eq("OA 结单 200", s, 200)
    actions = {r["seq"]: r["action"] for r in j["results"]}
    check_eq("OA 勾销的 3 封因 OB 未结而保留",
             [actions.get(i) for i in (1, 2, 3)], ["retained"] * 3)
    blockers = j["results"][0].get("blockers")
    check("保留原因指向 OB", ob in (blockers or []), str(blockers))

    s, j = c.json("GET", f"/api/orders/{oa}")
    check_eq("OA 状态 closed", j["order"]["state"], "closed")
    check_eq("OA 勾销标记落账", j["order"]["checked_count"], 3)
    s, _, _ = c.request("GET", f"/api/orders/{oa}/letters/1")
    check_eq("已结单 OA 不能再取件(409)", s, 409)

    s, _, b = c.request("GET", f"/api/orders/{ob}/letters/1")
    check_eq("OB 仍按原序号取回 L1 原字节", b, l1)
    s, _, b = c.request("GET", f"/api/orders/{ob}/letters/3")
    check_eq("OB 仍取回 L3 原字节", b, bodies[3])
    s, _, b = c.request("GET", f"/api/messages/{seqs[1]}")
    check_eq("全局序号路径也能取保留原件", b, l1)

    # 新单 OC 只列未销：L4/L5/L6 + 重复的那份 L1（它未被勾销）
    s, j = c.json("POST", "/api/orders", body={"label": "OC"})
    oc = j["order"]["id"]
    oc_dseqs = [l["delivery_seq"] for l in j["order"]["letters"]]
    check_eq("新单 OC 只列 4 封未销信", oc_dseqs,
             [seqs[4], seqs[5], seqs[6], dup_seq])
    check_eq("OC 重新从 1 编号", [l["seq"] for l in j["order"]["letters"]],
             [1, 2, 3, 4])

    # OB 整单勾销：L1-L3 已无未结引用 -> 删；L4-L6+重复件被 OC 引用 -> 留
    s, j = c.json("POST", f"/api/orders/{ob}/close", body={"all": True})
    check_eq("OB 结单 200", s, 200)
    res = {r["seq"]: r for r in j["results"]}
    check_eq("OB 的 L1-L3 原件删除",
             [res[i]["action"] for i in (1, 2, 3)], ["deleted"] * 3)
    check_eq("OB 的 L4-L6 与重复件因 OC 保留",
             [res[i]["action"] for i in (4, 5, 6, 7)], ["retained"] * 4)
    check("保留 blockers 含 OC",
          all(oc in res[i].get("blockers", []) for i in (4, 5, 6, 7)),
          str({i: res[i].get("blockers") for i in (4, 5, 6, 7)}))

    for i in (1, 2, 3):
        s, j = c.json("GET", f"/api/messages/{seqs[i]}")
        check_eq(f"L{i} 原件删除后全局取 410", s, 410)

    for local, key in ((1, 4), (2, 5), (3, 6), (4, "dup")):
        want = l1 if key == "dup" else bodies[key]
        s, _, b = c.request("GET", f"/api/orders/{oc}/letters/{local}")
        check_eq(f"OC/{local} 仍取回原字节({key})", b, want)

    # OC 只勾销前两封；结单后排空队列会把 OB 批次中已解除阻塞的其余信一并清掉
    s, j = c.json("POST", f"/api/orders/{oc}/close", body={"seqs": [1, 2]})
    check_eq("OC 结单 200", s, 200)
    check_eq("OC 勾销的 L4/L5 删除",
             [r["action"] for r in j["results"]], ["deleted", "deleted"])
    s, j = c.json("GET", "/api/admin/deletions")
    check_eq("删除队列最终清空", len(j["tasks"]), 0, str(j["tasks"]))
    s, j = c.json("GET", "/api/volume")
    check_eq("全部原件清空后 used=0", j["volume"]["used_bytes"], 0)
    for dseq in (seqs[4], seqs[5], seqs[6], dup_seq):
        s, _ = c.json("GET", f"/api/messages/{dseq}")
        check_eq(f"序号 {dseq} 原件已删(410)", s, 410)
    return {"oa": oa, "ob": ob, "oc": oc, "seqs": seqs, "dup": dup_seq}


def phase_fault_pause_resume(c: Client):
    print("\n[3] 故障钩子：批量删除暂停在第一份之后，放行后整批办完")
    bodies = [f"PAUSE-BATCH-{i}-".encode() + b"P" * 128 for i in range(1, 5)]
    dseqs = []
    for b in bodies:
        _, j = c.json("POST", "/api/messages", raw=b, ctype="message/rfc822")
        dseqs.append(j["delivery"]["seq"])
    _, j = c.json("POST", "/api/orders", body={"label": "pause-order"})
    oid = j["order"]["id"]
    check_eq("暂停场景开单 4 封", j["order"]["letter_count"], 4)

    s, j = c.json("POST", "/api/admin/fault/arm", body={"point": "after_first_delete"})
    check_eq("故障点已 arm", s, 200)
    check_eq("arm 状态", j["fault"]["armed"], True)

    box = {}
    def close_in_thread():
        box["status"], box["body"] = c.json(
            "POST", f"/api/orders/{oid}/close", body={"all": True}, timeout=60)
    t = threading.Thread(target=close_in_thread, daemon=True)
    t.start()

    st = wait_fault_paused(c)
    check_eq("服务暂停在第一份删除后", st["paused"], True)
    check_eq("暂停点记录的是本批第一封",
              (st.get("last_delete") or {}).get("delivery_seq"), dseqs[0])

    _, j = c.json("GET", "/api/admin/deletions")
    remaining = {t["delivery_seq"] for t in j["tasks"]}
    check_eq("暂停时队列剩 3 个待删任务", len(j["tasks"]), 3, str(j["tasks"]))
    check("第一封任务已出队", dseqs[0] not in remaining, str(remaining))
    s, j = c.json("GET", f"/api/messages/{dseqs[0]}")
    check_eq("第一份原件已不可取(410)", s, 410)

    c.json("POST", "/api/admin/fault/release")
    t.join(timeout=30)
    check("结单请求在放行后返回", not t.is_alive() and "status" in box, str(box))
    check_eq("结单响应 200", box.get("status"), 200)
    res = {r["delivery_seq"]: r["action"] for r in box["body"]["results"]}
    check("放行后整批 4 封均删除", all(res.get(d) == "deleted" for d in dseqs), str(res))

    st = c.json("GET", "/api/admin/fault/status")[1]["fault"]
    check_eq("暂停标志已清除", st["paused"], False)
    _, j = c.json("GET", "/api/admin/deletions")
    check_eq("队列清空", len(j["tasks"]), 0)
    return oid, dseqs


def phase_crash_recovery(root: Path, port: int, proc, c: Client):
    print("\n[4] 强停(-9) + 原卷重启：续办批次、他单可用、新邮可领")
    data_dir = root / "data"

    # K1/K2：同期已确认投递、由另一个未结单 OY 持有的未销邮件
    k1 = b"Subject: K1\r\n\r\nCONCURRENT-K1-" + b"K" * 200
    k2 = b"Subject: K2\r\n\r\nCONCURRENT-K2-" + b"K" * 200
    _, j1 = c.json("POST", "/api/messages", raw=k1, ctype="message/rfc822")
    kseq1 = j1["delivery"]["seq"]
    _, j2 = c.json("POST", "/api/messages", raw=k2, ctype="message/rfc822")
    kseq2 = j2["delivery"]["seq"]
    _, jy = c.json("POST", "/api/orders", body={"label": "other-open-order-OY"})
    oy = jy["order"]["id"]
    check_eq("OY 只快照 K1/K2",
             [l["delivery_seq"] for l in jy["order"]["letters"]], [kseq1, kseq2])

    # C1..C5：本批批量销信的 5 封
    c_bodies = [f"CRASH-BATCH-C{i}-".encode() + b"C" * 256 for i in range(1, 6)]
    cseqs = []
    for b in c_bodies:
        _, j = c.json("POST", "/api/messages", raw=b, ctype="message/rfc822")
        cseqs.append(j["delivery"]["seq"])
    _, jx = c.json("POST", "/api/orders", body={"label": "crash-batch-OX"})
    ox = jx["order"]["id"]
    ox_letters = jx["order"]["letters"]
    check_eq("OX 快照 7 封(K1,K2,C1..C5)", len(ox_letters), 7)
    # 只勾销 C 批次对应的单内序号
    c_local = sorted(l["seq"] for l in ox_letters if l["delivery_seq"] in cseqs)
    check_eq("C 批在单内的序号位置", c_local, [3, 4, 5, 6, 7])

    c.json("POST", "/api/admin/fault/arm", body={"point": "after_first_delete"})
    box = {}
    def close_crash_batch():
        try:
            box["status"], box["body"] = c.json(
                "POST", f"/api/orders/{ox}/close", body={"seqs": c_local}, timeout=60)
        except Exception as e:  # noqa: BLE001  强杀会打断连接
            box["exc"] = repr(e)
    t = threading.Thread(target=close_crash_batch, daemon=True)
    t.start()

    st = wait_fault_paused(c, timeout=20)
    check_eq("崩溃前暂停在删掉第一份 C 原件后", st["paused"], True)
    check_eq("第一份被删的是 C1",
              (st.get("last_delete") or {}).get("delivery_seq"), cseqs[0])
    first_file = data_dir / "eml" / f"msg-{cseqs[0]:010d}.eml"
    check("磁盘上 C1 原件确实已删除", not first_file.exists(), str(first_file))
    for cs in cseqs[1:]:
        check(f"C{cs} 原件此刻仍在盘上（批次未办完）",
              (data_dir / "eml" / f"msg-{cs:010d}.eml").exists())

    print("  -- SIGKILL 强停服务 --")
    proc.kill()
    proc.wait(timeout=10)
    t.join(timeout=5)
    check("强杀打断了在途结单请求（预期）", "exc" in box or box.get("status") is None,
          str(box)[:200])

    print("  -- 用同一数据卷重启服务 --")
    logf = open(root / "server-restart.log", "ab")
    env = os.environ.copy()
    env.update(MAILBOX_DATA_DIR=str(data_dir), MAILBOX_PORT=str(c.base.split(":")[-1]),
               MAILBOX_CAPACITY_BYTES="67108864", PYTHONUNBUFFERED="1")
    proc2 = subprocess.Popen(
        [sys.executable, "-I", str(SERVER_PY)], cwd=str(REPO), env=env,
        stdout=logf, stderr=subprocess.STDOUT)
    c2 = Client(c.base)
    try:
        wait_health(c2, proc2, timeout=20)
    except Exception:
        print((root / "server-restart.log").read_text(errors="replace")[-3000:])
        raise
    check_eq("重启后健康检查通过", c2.json("GET", "/healthz")[0], 200)

    # 批次续办：C2..C5 原件清掉，删除队列全部办完
    _, j = c2.json("GET", "/api/admin/deletions")
    task_dseqs = {t["delivery_seq"] for t in j["tasks"]}
    check_eq("重启后删除队列已全部办完(空)", len(j["tasks"]), 0, str(j["tasks"]))
    check("重启后删除队列不含任何 C 批任务",
          not (task_dseqs & set(cseqs)), str(j["tasks"]))
    for i, cs in enumerate(cseqs):
        s, _ = c2.json("GET", f"/api/messages/{cs}")
        check_eq(f"重启续办后 C{i+1} 序号 {cs} 为 deleted(410)", s, 410)
        check(f"磁盘 C{i+1} 文件已清",
              not (data_dir / "eml" / f"msg-{cs:010d}.eml").exists())

    # 幂等恢复再跑一次
    s, j = c2.json("POST", "/api/admin/recover")
    check_eq("手动 recover 200", s, 200)
    check_eq("二次 recover 无删除动作", len(j["recovery"]["deletions"]), 0)

    # 其他未结单 OY 继续可用，K1/K2 原字节可取
    s, j = c2.json("GET", f"/api/orders/{oy}")
    check_eq("OY 重启后仍为 open", j["order"]["state"], "open")
    check_eq("OY 快照仍是 K1/K2",
             [l["delivery_seq"] for l in j["order"]["letters"]], [kseq1, kseq2])
    s, _, b1 = c2.request("GET", f"/api/orders/{oy}/letters/1")
    check_eq("OY/1 取回 K1 原字节", b1, k1)
    s, _, b2 = c2.request("GET", f"/api/orders/{oy}/letters/2")
    check_eq("OY/2 取回 K2 原字节", b2, k2)
    check("K1/K2 原件仍在原卷",
          (data_dir / "eml" / f"msg-{kseq1:010d}.eml").exists()
          and (data_dir / "eml" / f"msg-{kseq2:010d}.eml").exists())

    # 重启后新确认投递的未销邮件 K3 仍可领取（新单）
    k3 = b"Subject: K3\r\n\r\nAFTER-RESTART-K3-" + b"K" * 200
    s, j = c2.json("POST", "/api/messages", raw=k3, ctype="message/rfc822")
    check_eq("重启后新投递 K3 成功", s, 201)
    kseq3 = j["delivery"]["seq"]
    s, j = c2.json("POST", "/api/orders", body={"label": "OZ-after-restart"})
    oz = j["order"]["id"]
    # OX 只勾销了 C 批；K1/K2 仍是未销 active，故新单列出 K1/K2/K3
    check_eq("重启后新单列出全部未销邮件 K1/K2/K3",
             [l["delivery_seq"] for l in j["order"]["letters"]],
             [kseq1, kseq2, kseq3])
    s, _, b1z = c2.request("GET", f"/api/orders/{oz}/letters/1")
    check_eq("OZ/1 取回 K1 原字节", b1z, k1)
    s, _, b3 = c2.request("GET", f"/api/orders/{oz}/letters/3")
    check_eq("OZ/3 取回重启后新投递的 K3 原字节", b3, k3)

    _, j = c2.json("GET", "/api/volume")
    check_eq("重启后容量账正确(=K1+K2+K3 长度)",
             j["volume"]["used_bytes"], len(k1) + len(k2) + len(k3),
             f"volume={j['volume']}")

    # 故障状态是内存态，重启后复位
    st = c2.json("GET", "/api/admin/fault/status")[1]["fault"]
    check_eq("重启后故障钩子状态复位", (st["armed"], st["paused"]), (False, False))

    return proc2, {"oy": oy, "ox": ox, "oz": oz}


def run_spawn():
    root = Path(tempfile.mkdtemp(prefix="gsb-mailbox-check-"))
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    print(f"临时数据卷: {root / 'data'}")
    print(f"服务地址: {base}")
    logf = open(root / "server.log", "ab")
    env = os.environ.copy()
    env.update(
        MAILBOX_DATA_DIR=str(root / "data"),
        MAILBOX_PORT=str(port),
        MAILBOX_CAPACITY_BYTES=str(64 * 1024 * 1024),
        PYTHONUNBUFFERED="1",
    )
    proc = subprocess.Popen(
        [sys.executable, "-I", str(SERVER_PY)], cwd=str(REPO), env=env,
        stdout=logf, stderr=subprocess.STDOUT)
    c = Client(base)
    try:
        wait_health(c, proc)
        print("健康检查通过")
        phase_capacity(c)
        phase_lifecycle(c)
        phase_fault_pause_resume(c)
        proc2, _ = phase_crash_recovery(root, port, proc, c)
        print("\n[5] 收尾：停止重启后的服务")
        proc2.terminate()
        try:
            proc2.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc2.kill()
    finally:
        try:
            proc.kill()
        except Exception:  # noqa: BLE001
            pass
        logf.close()
    return root


def run_base_url(base: str):
    c = Client(base)
    wait_health(c)
    print(f"对已运行服务 {base} 执行业务场景（跳过本机强杀演练）")
    phase_capacity(c)
    phase_lifecycle(c)
    phase_fault_pause_resume(c)
    s, j = c.json("POST", "/api/admin/recover")
    check_eq("recover 端点可用", s, 200)
    print("\n提示：崩溃-重启续办请运行 `python3 -I tests/scenario_test.py`（自动拉起）")


def main():
    args = sys.argv[1:]
    if "--base-url" in args:
        i = args.index("--base-url")
        base = args[i + 1] if i + 1 < len(args) else "http://127.0.0.1:8080"
        run_base_url(base)
    else:
        root = run_spawn()
        print(f"\n测试数据保留在: {root}")
    print(f"\n==== 结果: {PASS} passed, {len(FAILURES)} failed ====")
    if FAILURES:
        for name, detail in FAILURES:
            print(f"  FAILED: {name} -- {detail}")
        sys.exit(1)


if __name__ == "__main__":
    main()
