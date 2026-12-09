# 值班邮箱 API（Archive Mailbox）

两台归档机共用一个值班邮箱时的取信 / 销信服务。核心约定：

- **每次投递都原样落一份 `.eml` 原件**（数据卷 `eml/msg-<全局序号>.eml`）；
  内容完全相同的两次投递也是两条独立记录、两个独立文件。
- 全局投递序号 `seq` 单调递增、**永不复用**（即使原件已删除，序号行保留为墓碑），
  从根本上避免“清过邮箱后同一序号换了信”的歧义。
- **开取信单** `POST /api/orders` 时，把当时仍在箱内（未销）的信按投递顺序
  快照编号为单内序号 `1..N`；归档机凭 **单号 + 单内序号** 取回当初的原字节，
  之后新单如何编号都不影响旧单。
- **结单** `POST /api/orders/{id}/close` 可勾销本单上的多封信
  （`{"seqs":[1,3]}` 或 `{"all":true}`）。勾销后：
  - 新单只列未销的信；
  - 其他**未结单**仍按原序号取回原字节（原件因被引用而保留）；
  - 一封信一旦没有任何未结单可取，删除队列才删掉它的 `.eml`，容量立即释放。
- **原件卷容量按现存原件文件长度之和限容**，余量不足返回 `413 CAPACITY_EXCEEDED`；
  删除释放的容量可立刻收信。
- **批量销信的删除过程持久化、幂等、可续办**：每份删除都在 SQLite 事务中落账；
  服务在任意时刻被强杀（包括“刚删掉第一份原件”的故障点），用同一数据卷重启后，
  启动恢复会把整批删除办完，其他未结单与已确认投递的未销邮件不受影响。

纯 Python 标准库实现（HTTP + SQLite WAL），无第三方依赖。

## 目录

```
server.py                  服务本体（单文件，约 1200 行，仅用标准库）
Dockerfile                 python:3.11-slim + 纯标准库
docker-compose.yml         一键启动，命名卷 archive-mailbox-data 即“原卷”
tests/scenario_test.py     114 项端到端自检（含 SIGKILL + 原卷重启演练）
scripts/run_checks.sh      自检入口
```

## 快速开始（Docker Compose）

```bash
docker compose up -d --build
docker compose ps                 # 健康检查通过后即为就绪
curl -s http://localhost:8080/healthz
```

- 服务监听容器内 `8080`；宿主机映射 `8080` 与 `8000`（均指向容器 8080，
  可用 `MAILBOX_HOST_PORT=9090 docker compose up -d` 改主映射端口）。
- 数据全部在命名卷 `archive-mailbox-data`（容器内 `/data`）：
  `mailbox.db`（SQLite WAL 元数据/队列）、`eml/*.eml`（原件）、`tmp/`。
- 初始容量默认 1 GiB，可用环境变量 `MAILBOX_CAPACITY_BYTES` 设置，
  运行时也可通过管理接口调整（会持久化到卷内）。

> 演练崩溃恢复时使用 `docker compose kill` / `docker compose up -d`，
> **不要**加 `-v`（那会删除原卷）。

## 本地直接运行（无需 Docker）

```bash
python3 -I server.py
# 默认监听 0.0.0.0:8080，数据目录 ./data（可用 MAILBOX_DATA_DIR 覆盖）
```

一键自检（自动在临时目录拉起服务、跑完所有场景，并在故障点 `SIGKILL`
后用同一数据目录重启校验）：

```bash
./scripts/run_checks.sh
# 或：python3 -I tests/scenario_test.py
# 对已启动的 Compose 服务跑业务场景（不含本机强杀）：
python3 -I tests/scenario_test.py --base-url http://127.0.0.1:8080
```

当前自检结果：`114 passed, 0 failed`（spawn 模式）/ `78 passed, 0 failed`
（`--base-url` 模式）。

## API 一览

所有响应除原件下载外均为 JSON。错误体形如
`{"error":{"code":"...","message":"...","details":{...}}}`。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 健康检查 |
| GET | `/api/info` / `GET /` | 接口清单 |
| GET | `/api/volume` | 容量与队列状态 |
| PUT/POST | `/api/admin/capacity` | 设置容量 `{"capacity_bytes":N}`（持久化） |
| POST | `/api/messages` | 投递一封信，保存 `.eml` 原件 |
| GET | `/api/messages?since=<seq>&limit=N` | 按全局序号列信（断线续取） |
| GET | `/api/messages/<seq>` | 按全局投递序号取原件字节 |
| POST | `/api/orders` | 开取信单，快照并从 1 编号 |
| GET | `/api/orders` | 列出所有单 |
| GET | `/api/orders/<oid>` | 单详情（含单号-序号-全局序号映射与勾销标记） |
| GET | `/api/orders/<oid>/letters/<n>` | **凭单号 + 单内序号取原件** |
| GET | `/api/fetch?order_id=<oid>&seq=<n>` | 同上的 query 形式 |
| POST | `/api/orders/<oid>/close` | 结单并勾销多封信 |
| GET | `/api/admin/deletions` | 查看持久化删除队列 |
| POST | `/api/admin/recover` | 手动触发对账 + 续办删除队列 |
| POST | `/api/admin/fault/arm` | 武装“删完第一份后暂停”测试钩子 |
| GET | `/api/admin/fault/status` | 查看钩子/暂停状态 |
| POST | `/api/admin/fault/release` | 放行暂停 |
| POST | `/api/admin/fault/disarm` | 取消钩子 |

兼容别名：投递也接受 `/api/deliveries`、`/api/mail`、`/mailbox/deliver`、
`/deliver`；开单接受 `/api/tickets`、`/orders`、`/tickets`；结单路径末尾的
`close` 也可写作 `cancel|settle|checkout|complete|checkoff`；取件路径中的
`letters` 也可写作 `messages|fetch`。

### 投递的三种请求体

1. **原始 `.eml` 字节**（推荐，字节逐份留存）：
   ```bash
   curl -sS -X POST http://localhost:8080/api/messages \
        -H 'Content-Type: message/rfc822' \
        --data-binary @archive-0001.eml
   # 201 {"ok":true,"delivery":{"seq":1,"id":"msg-0000000001",
   #   "file":"eml/msg-0000000001.eml","size":57,"sha256":"...", ...},
   #   "volume":{"capacity_bytes":1073741824,"used_bytes":57,"free_bytes":...}}
   ```
2. **multipart 文件上传**：`curl -F 'file=@archive-0001.eml' .../api/messages`
   （文件名仅作日志，存储名由全局序号生成，杜绝路径问题）。
3. **JSON + base64**：
   `{"eml_base64": "<base64 of .eml>"}`（也接受 `content` 字符串按 UTF-8 编码）。

同一内容投递两次会得到不同 `seq` / `id` / 文件，`sha256` 相同。

### 开单与取件

```bash
OID=$(curl -sS -X POST http://localhost:8080/api/orders \
      -H 'Content-Type: application/json' -d '{"label":"archive-machine-A"}' \
      | python3 -c 'import sys,json;print(json.load(sys.stdin)["order"]["id"])')

curl -sS "http://localhost:8080/api/orders/$OID" | python3 -m json.tool
# order.letters[]: {"seq":1,"delivery_seq":12,"delivery_id":"msg-0000000012",
#                   "size":...,"sha256":...,"checked":0, ...}

# 归档机凭单号与单内序号取原件，响应体即原始 .eml 字节：
curl -sS -D - -o /tmp/letter-1.eml \
     "http://localhost:8080/api/orders/$OID/letters/1"
# 响应头含 X-Mailbox-Order-Id / X-Mailbox-Local-Seq /
# X-Mailbox-Delivery-Seq / X-Mailbox-SHA256 / Content-Type: message/rfc822
cmp /tmp/letter-1.eml archive-0012.eml   # 字节一致
```

### 结单与勾销

```bash
# 勾销本单第 1、3 封并结单；返回每封的处置：
#   deleted  -> 已无未结单引用，原件已删、容量已释放
#   retained -> 仍被其他未结单引用，原件保留，那些单仍可取
curl -sS -X POST "http://localhost:8080/api/orders/$OID/close" \
     -H 'Content-Type: application/json' \
     -d '{"seqs":[1,3]}' | python3 -m json.tool

# 整单勾销：
curl -sS -X POST "http://localhost:8080/api/orders/$OID/close" -d '{"all":true}'
```

结单后该单取件返回 `409 ORDER_CLOSED`；被删信件的全局序号取件返回
`410 ORIGINAL_DELETED`（序号行与映射保留，序号永不复用）。

### 容量

```bash
curl -sS -X PUT http://localhost:8080/api/admin/capacity \
     -H 'Content-Type: application/json' -d '{"capacity_bytes":2048}'
curl -sS http://localhost:8080/api/volume
# 投递时若 used + size > capacity -> 413，details 带 capacity/used/size/free
```

容量判定以数据库中 `active/canceled` 信件的 `size` 之和为准（每封 `size`
就是写入文件的字节数），启动时还会扫描 `eml/` 目录与数据库对账
（清理未提交的孤儿文件、为已删行补删残留、把缺件行标记 `lost`）。

## 崩溃恢复与“第一份删除后暂停”演练

删除流程是**持久化队列 + 幂等执行**：结单事务先把勾销结果、`orders=closed`
和 `delete_tasks` 意图一起提交；随后逐份执行“确认无 open 单引用 →
unlink → 事务标记 deleted 并出队”。进程被杀在任何一步，重启时
`Store.recover()` 都会对账并把队列排空（unlink 对 `ENOENT` 幂等）。

### 方式 A：一键自检（推荐，无需 Docker）

```bash
./scripts/run_checks.sh
```

其中阶段 [4] 会：投递 K1/K2 并开未结单 OY；投递 C1..C5 并开单 OX，
只勾销 C 批；武装故障钩子；在**第一份 C 原件删除后暂停**时用 `SIGKILL`
强杀；用同一数据目录重启；断言 C2..C5 全部续删、C1..C5 均 410、
OY 的 K1/K2 原字节仍可取、重启后新投 K3 可经新单领取、容量账正确。

### 方式 B：对 Docker Compose 手工演练

下面的顺序与 `tests/scenario_test.py` 阶段 [4] 完全一致（先投 K1/K2 并开 OY，
再投 C1..C5 并开 OX，因此 OX 上 C 批的单内序号恰为 `3..7`）：

```bash
docker compose up -d --build
BASE=http://localhost:8080
mkdir -p /tmp/mb-drill && cd /tmp/mb-drill

# 1) 准备 2 封“同期已确认投递、由另一个未结单 OY 持有”的信
printf 'Subject: K1\r\n\r\nCONCURRENT-K1-%s\n' "$(head -c 200 /dev/zero | tr '\0' K)" > k1.eml
printf 'Subject: K2\r\n\r\nCONCURRENT-K2-%s\n' "$(head -c 200 /dev/zero | tr '\0' K)" > k2.eml
curl -sS -X POST "$BASE/api/messages" -H 'Content-Type: message/rfc822' --data-binary @k1.eml >/dev/null
curl -sS -X POST "$BASE/api/messages" -H 'Content-Type: message/rfc822' --data-binary @k2.eml >/dev/null
OY=$(curl -sS -X POST "$BASE/api/orders" -H 'Content-Type: application/json' -d '{"label":"OY"}' \
     | python3 -c 'import sys,json;print(json.load(sys.stdin)["order"]["id"])')

# 2) 再投本批要销的 C1..C5，然后开 OX（快照顺序：K1=1,K2=2,C1=3..C5=7）
for i in 1 2 3 4 5; do
  printf 'Subject: C%s\r\n\r\nCRASH-BATCH-C%s-%s\n' "$i" "$i" \
    "$(head -c 256 /dev/zero | tr '\0' C)" > c$i.eml
  curl -sS -X POST "$BASE/api/messages" -H 'Content-Type: message/rfc822' --data-binary @c$i.eml >/dev/null
done
OX=$(curl -sS -X POST "$BASE/api/orders" -H 'Content-Type: application/json' -d '{"label":"OX"}' \
     | python3 -c 'import sys,json;print(json.load(sys.stdin)["order"]["id"])')
curl -sS "$BASE/api/orders/$OX" | python3 -c 'import sys,json;[print(l["seq"],l["delivery_seq"]) for l in json.load(sys.stdin)["order"]["letters"]]'

# 3) 武装“第一份删除后暂停”，后台发起只勾销 C 批（单内序号 3..7）的结单
curl -sS -X POST "$BASE/api/admin/fault/arm" -H 'Content-Type: application/json' \
     -d '{"point":"after_first_delete"}' >/dev/null
( curl -sS -X POST "$BASE/api/orders/$OX/close" -H 'Content-Type: application/json' \
    -d '{"seqs":[3,4,5,6,7]}' > /tmp/mb-drill/close-ox.json ) &

# 4) 轮询到 paused=true：此刻第一份 C 原件已删，批次停在中途
for i in $(seq 1 50); do
  paused=$(curl -sS "$BASE/api/admin/fault/status" \
    | python3 -c 'import sys,json;print(json.load(sys.stdin)["fault"]["paused"])')
  [ "$paused" = "True" ] && break
  sleep 0.2
done
curl -sS "$BASE/api/admin/fault/status" | python3 -m json.tool

# 5) 强停服务（等价于 kill -9 / 断电），原卷保留
docker compose kill -s KILL mailbox

# 6) 用同一原卷重启，并等待健康检查
docker compose up -d
for i in $(seq 1 50); do curl -sf "$BASE/healthz" >/dev/null && break; sleep 0.2; done

# 7) 校验恢复结果
curl -sS "$BASE/api/admin/deletions"            # {"tasks":[]} —— 整批已办完
curl -sS "$BASE/api/orders/$OY/letters/1" | cmp - k1.eml && echo 'OY K1 bytes OK'
curl -sS "$BASE/api/orders/$OY/letters/2" | cmp - k2.eml && echo 'OY K2 bytes OK'
curl -sS "$BASE/api/volume" | python3 -m json.tool
docker compose logs --tail=50 mailbox           # 可见 recovery complete / deleted ...
```

预期：重启后 C1..C5 原件全部清除（其全局序号取件为 `410`）；删除队列清空；
OY 仍为 `open` 且 K1/K2 原字节逐字节一致；容量账只含 K1/K2（以及重启后
新投递的邮件）。之后再投递一封 K3 并开新单，即可凭新单号取到 K3。

也可以不杀进程：暂停后调用 `POST /api/admin/fault/release`，在途结单会
把整批删完并正常返回（自检阶段 [3] 覆盖此路径）。

### 数据卷运维

```bash
docker compose logs -f mailbox
docker compose restart mailbox      # 重启即触发恢复续办
docker compose down                 # 停容器、保留命名卷
docker compose down -v              # 仅在需要彻底清空原卷时使用（危险）
# 备份：直接备份命名卷中的 /data（建议先 stop）
docker run --rm -v archive-mailbox-data:/data -v "$PWD":/backup \
  alpine tar czf /backup/mailbox-data.tgz -C /data .
```

## 实现说明（对应场景中的两台归档机）

- 机器 A“断线后按上次序号续取”：用 `GET /api/messages?since=<上次全局 seq>`
  即可按单调序号补取；全局 seq 不复用，不会因清箱而错位。
- 机器 B“清过邮箱导致同序号换信”：本服务里清箱（结单勾销 + 无引用删除）
  不会复用任何序号；而取件凭据是**开单时冻结的 `(单号, 单内序号) → 全局
  投递** 映射，旧单永远指向当时那一份字节（文件在被所有未结单释放前不删）。
- 并发安全：投递的容量判定与落盘串行化；SQLite 走 WAL + `synchronous=FULL`
  与显式事务；HTTP 为多线程服务器，所有元数据访问经同一把可重入锁。
- 故障安全的关键不是“暂停点”本身，而是**删除意图先持久化、删除操作幂等、
  启动必续办**；测试钩子只用于确定性地制造“删到第一份时强杀”的时机。
