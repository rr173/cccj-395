# 高校电镜机时 · 联批调拨系统

几所高校实验站共用一批电镜机时：各站用**自己的服务、自己的数据库**登记已完成机时；
联盟运营员把涉及多个站的额度调整**作为一单**办理。链路可能中断、服务可能重启，
系统必须保证：断联不等于拒绝、重试不重复生效、撤销可收回承诺、获准后不可逆兑现、
各站独立记账、结局可核对。

**纯 Python 标准库实现（Python ≥ 3.10，验证于 3.11.2 / SQLite 3.40），无第三方依赖。**

---

## 1. 一分钟跑起来

```bash
cd em-batch-transfer

# 端到端可复跑演示：自动选空闲端口，拉起 4 个真实进程，
# 注入“响应丢失”、杀进程重启，最后逐项核对账目（约 30~60 秒）
./run_demo.sh

# 全部可复跑测试：站端 11 项 + 运营员 10 项 + CLI 2 项 + 子进程端到端演示 1 项（共 24 项）
./run_tests.sh
```

`run_demo.sh` 成功时最后一行为 `DEMO_RESULT=PASS`，并打印 `通过 53 项，失败 0 项`；
`run_tests.sh` 全部用例 `OK`。演示每次重建 `data/demo/`，可反复重跑，结果确定。

---

## 2. 目录结构

```
em-batch-transfer/
├── README.md                 # 本说明
├── requirements.txt          # 仅说明：零第三方依赖
├── run_demo.sh               # 一键端到端演示（自动端口 + 断言核对）
├── run_tests.sh              # 一键 unittest 全套测试
├── config/stations.json      # 演示配置：三站初始可用分钟与固定端口
├── emalliance/               # 实现包
│   ├── common.py             # 校验、整单轧差、状态常量、错误类型
│   ├── client.py             # HTTP 客户端（链路异常统一为 TransportError=不确定）
│   ├── station_store.py      # 站端 SQLite 台账（实验/承诺/收回/结算/入账 + 幂等守卫）
│   ├── station_server.py     # 站端 HTTP 服务（每站一个进程/一个 DB）+ 故障注入
│   ├── operator_store.py     # 运营员 SQLite 订单库（整单与每站阶段持久化）
│   ├── operator_engine.py    # 整单状态机：承诺→获准→兑现 / 撤销补偿 / 拒发补偿
│   ├── operator_server.py     # 运营员 HTTP 服务
│   └── ctl.py                # 命令行参考客户端
├── demo/demo.py              # 可复跑剧情演示（真实子进程、丢响应、重启、对账）
├── tests/                    # unittest 接口/端到端测试（真实 HTTP + 真实 SQLite）
│   ├── _util.py              # 临时目录起停真实服务、重启夹具
│   ├── test_station.py       # 站端 11 个用例
│   ├── test_operator.py      # 编排与端到端 10 个用例
│   ├── test_cli.py           # ctl 命令行 2 个冒烟用例
│   └── test_demo_subprocess.py # 把 demo.py 当子进程完整复跑
└── scripts/
    ├── start_all.sh          # 按 config/stations.json 固定端口手工启动四服务
    └── stop_all.sh           # 停止上述服务
```

运行期生成：`data/demo/`（演示的库与日志）、`data/stations/`、`data/operator.db`（手工启动）。

---

## 3. 业务模型与状态机

### 3.1 站端账本口径（每个站一个 SQLite 文件）

| 字段 | 含义 |
|---|---|
| `initial_minutes` | 演示配置给出的初始可用分钟（仅建库时写入，重启以库为准） |
| `available` | 当前可用于**实验登记**或**新调拨承诺**的免费分钟 |
| `committed` | 未完成调拨中已承诺冻结、既不能做实验也不能用于其他调拨的净转出分钟 |
| `registered` | 已登记实验累计用机时（成功登记不可撤销） |
| `transferred_out` | 已获准整单正式转出的分钟 |
| `posted_in` | 已获准整单实际入账的净转入分钟 |

恒等式（每次变动同事务更新 `account` 与追加式 `ledger`）：

```
available + committed + registered + transferred_out == initial_minutes + posted_in
```

### 3.2 整单轧差

调拨单 = 唯一 `order_id` + 若干行 `{from, to, minutes}`，每行 `from != to`，分钟为正整数。
同一站可在多行中出现（既是转出又是转入），系统按整单轧差：

- 净差 `< 0`：**净转出站**，只须承诺 `-净差`（不管它在多少行里出现）；
- 净差 `> 0`：**净转入站**，获准后只增加 `净差`；
- 净差 `= 0`：**无额度变动**（查询中标记 `zero/skipped`）。

例：`S1→S2 100`、`S2→S3 100` ⇒ `S1=-100`、`S2=0`、`S3=+100`。

### 3.3 整单状态机（运营员库持久化，重启不丢）

```
CREATED ──advance──▶ COMMITTING
                       │  逐净转出站 commit（同单号+净额，幂等）
                       ├─ 全部 committed ──────────────▶ APPROVED（不可逆点，approved_at 落库）
                       │                                   ├─ 净转出站 settle
                       │                                   └─ 净转入站 post-in（离线则 pending，恢复续做）
                       │                                        └─ 全部 posted ─▶ COMPLETED
                       ├─ 某站明确 INSUFFICIENT_AVAILABLE ─▶ REJECTING
                       │                                   └─ 对所有净转出站 release 补偿 ─▶ REJECTED
                       └─ 链路异常/响应丢失/5xx ── 该站 unknown，下轮同号重试（不是拒绝）

运营员在 APPROVED 之前可撤销：
CREATED/COMMITTING ──cancel──▶ CANCELING ── 全部净转出站 release ─▶ CANCELED
（站端离线时 release=pending；恢复后 advance/cancel 凭原单号继续）
```

- **明确拒绝 vs 暂时不确定**：只有收到站端稳定错误码 `INSUFFICIENT_AVAILABLE` 才判定“无法足额承诺”；
  连接拒绝、超时、响应丢失、5xx 一律是 `TransportError/unknown`，可安全重试。
- **不可逆点**：所有净转出承诺齐备并把 `APPROVED` 持久化之后，撤销返回 `409 ORDER_APPROVED_IRREVERSIBLE`；
  此后即使某净转入站离线，也持续重试入账，绝不退款给转出站。
- **办结条件**：所有净转入站 `posted` 后订单才 `COMPLETED`；查询逐站给出
  `commit/release/settle/post` 四个阶段状态，可直接区分“已获准”与“仍待入账/待收回”的站。

### 3.4 幂等与晚到消息守卫

- 实验以 **实验编号** 为幂等键：同编号同分钟返回首次结果（`duplicate:true`），不重复记账；
  同编号不同分钟返回 `409 EXPERIMENT_ID_CONFLICT`。
- 调拨在站端以 **(order_id, station_id)** 为键，四个动作均幂等，且校验金额内容一致
  （同号改金额 → `409 ORDER_CONTENT_MISMATCH`）。
- 站端调拨行带顺序状态守卫：
  - `committed --release--> released`（额度退回可用）；`released` 后迟到的 `commit` 返回
    `409 COMMITMENT_RELEASED`，**不得重新冻结**；
  - release 先于 commit 到达时落 `released` 墓碑（栅栏），挡住晚到承诺；
  - `committed --settle--> settled`（正式转出，不可逆）；`settled` 后 release 返回
    `409 ORDER_SETTLED_IRREVERSIBLE`；
  - `post-in` 重复调用只入账一次。
- 运营员对同一 `order_id` 有进程内串行锁；建单以 `order_id + 内容指纹` 幂等，
  同号异内容返回 `409 ORDER_ID_CONTENT_CONFLICT`。

---

## 4. HTTP 接口

所有请求/响应均为 JSON（`Content-Type: application/json; charset=utf-8`）。
错误响应统一为 `{"error": 错误码, "message": 说明, "details": {...}}`。

### 4.1 站端服务（每个站一个 base_url，如 `http://127.0.0.1:8101`）

| 方法与路径 | 说明 |
|---|---|
| `GET /api/health` | 健康检查（含故障状态） |
| `GET /api/account` | 查询 `available_minutes / registered_minutes / committed_minutes / transferred_out_minutes / posted_in_minutes` |
| `GET /api/experiments` | 已登记实验列表 |
| `POST /api/experiments` | 登记已用机时：`{"experiment_id":"EXP-001","minutes":60}`；成功 201，幂等重试 200 `duplicate:true`；不足 `409 INSUFFICIENT_MINUTES`；同号改内容 `409 EXPERIMENT_ID_CONFLICT` |
| `PUT /api/orders/{oid}/commit` | 净转出承诺：`{"amount":100}`；不足 `409 INSUFFICIENT_AVAILABLE`；已收回后迟到承诺 `409 COMMITMENT_RELEASED` |
| `POST /api/orders/{oid}/release` | 收回承诺：`{"amount":100}`（幂等；无承诺时落 released 栅栏） |
| `POST /api/orders/{oid}/settle` | 获准后源端结算：`{"amount":100}`（幂等） |
| `POST /api/orders/{oid}/post-in` | 净转入入账：`{"amount":100}`（幂等，仅获准后由运营员调用） |
| `GET /api/orders/{oid}` | 查本站该单的站端状态（重启/对账用；无记录 404 `ORDER_NOT_AT_STATION`） |
| `POST /__fault/control` | 故障注入：`{"drop_next":1,"match":"commit"}`（业务提交后丢响应）；`{"reset":true}` 清除 |
| `GET /__fault/status` | 故障开关状态 |

### 4.2 运营员服务（如 `http://127.0.0.1:8200`）

| 方法与路径 | 说明 |
|---|---|
| `GET /api/health` | 健康检查与已配置站点 |
| `GET /api/stations` | 站点配置（id/名称/base_url/初始分钟） |
| `POST /api/orders` | 建单：`{"order_id":"T-001","rows":[{"from":"S1","to":"S2","minutes":100}, ...]}`；新单 201，同号同内容重试 200 `duplicate:true`；同号异内容 `409 ORDER_ID_CONTENT_CONFLICT`；行非法/未知站 400/409 |
| `GET /api/orders` | 全部订单及每站阶段状态（列表） |
| `GET /api/orders/{oid}` | 单订单完整快照：`status`、`rows`、`net`、`stations[]`（含 direction/amount 与四个阶段状态、attempts、last_error） |
| `POST /api/orders/{oid}/advance` | 驱动一次状态机推进（承诺/补偿/兑现/重试），返回最新快照 |
| `POST /api/orders/{oid}/cancel` | 撤销（仅 APPROVED 之前）；成功进入 `CANCELING` 并立即尝试收回；已获准/办结返回 `409 ORDER_APPROVED_IRREVERSIBLE`；终态重试幂等 |
| `POST /api/advance-all` | 推进所有未终态订单（恢复通信后的批量续办） |

状态取值：订单 `CREATED / COMMITTING / CANCELING / CANCELED / REJECTING / REJECTED / APPROVED / COMPLETED`；
站行阶段：`commit_status ∈ pending/unknown/committed/failed/released`，
`release_status ∈ none/pending/released/failed`，
`settle_status ∈ none/pending/settled`，
`post_status ∈ none/pending/posted/skipped`。

---

## 5. 手工运行（固定端口 + curl / CLI）

```bash
# 启动三站(8101/8102/8103)与运营员(8200)，日志在 data/logs，pid 在 data/run
./scripts/start_all.sh

# 站端登记实验
curl -s -X POST http://127.0.0.1:8101/api/experiments \
  -H 'Content-Type: application/json' \
  -d '{"experiment_id":"EXP-001","minutes":60}'
curl -s http://127.0.0.1:8101/api/account

# 建一单链式轧差调拨并推进
curl -s -X POST http://127.0.0.1:8200/api/orders -H 'Content-Type: application/json' \
  -d '{"order_id":"T-MANUAL-1","rows":[{"from":"S1","to":"S2","minutes":100},{"from":"S2","to":"S3","minutes":100}]}'
curl -s -X POST http://127.0.0.1:8200/api/orders/T-MANUAL-1/advance
curl -s http://127.0.0.1:8200/api/orders/T-MANUAL-1

# 撤销一单（在 APPROVED 之前）
curl -s -X POST http://127.0.0.1:8200/api/orders/T-MANUAL-2/cancel

# 也可用自带 CLI（等价于上述 HTTP 调用）
python3 -m emalliance.ctl station-account --url http://127.0.0.1:8101
python3 -m emalliance.ctl order-create --operator http://127.0.0.1:8200 \
  --id T-CLI-1 --rows S1:S2:100,S2:S3:100
python3 -m emalliance.ctl order-advance --operator http://127.0.0.1:8200 --id T-CLI-1

# 停止
./scripts/stop_all.sh
```

> 注意：手工模式的数据库在 `data/stations/*.db` 与 `data/operator.db`，重复启动会沿用已有台账
> （初始分钟只在首次建库写入）。想从干净状态重跑手工流程，先 `rm -rf data`。
> `./run_demo.sh` 使用独立的 `data/demo/` 且每次重建，互不干扰。

### 自行制造“响应丢失 / 断联 / 重启”

```bash
# 让 S1 下一次 commit 在业务落库后丢弃响应（客户端看到连接中断）
curl -s -X POST http://127.0.0.1:8101/__fault/control \
  -H 'Content-Type: application/json' -d '{"drop_next":1,"match":"commit"}'

# 模拟站点停机：直接 kill 对应进程（或 scripts/stop 该站），再用同一命令重启；
# 数据库文件不变，重启后 GET /api/account 与 GET /api/orders/<oid> 可继续对账。
# 批量恢复续办：
curl -s -X POST http://127.0.0.1:8200/api/advance-all
```

---

## 6. 测试与演示覆盖了什么

`./run_tests.sh` 共 24 个用例（含 1 个把演示脚本作为子进程完整复跑的用例），
全部使用真实 HTTP（127.0.0.1）与真实 SQLite，服务跑在后台线程或子进程中：

- `tests/test_station.py`：实验成功/幂等/改内容冲突/不足拒绝/非法参数；
  承诺-收回-结算-入账全生命周期与幂等、同号异额冲突；`released` 栅栏阻挡迟到 commit；
  `settled` 后拒绝 release；**commit 响应丢失后同号重试收敛**；实验响应丢失重试；
  **同一数据库重启**后台账与续办。
- `tests/test_operator.py`：链式轧差（含净差为零站不动账）与最终账目；
  建单幂等/改内容拒绝/非法行；明确不足额 → REJECTED + 补偿收回；
  撤销时目标净转出站离线 → CANCELING → 重启恢复 → CANCELED 且无转入、晚到 commit 被拒；
  获准后目标站离线 + **运营员重启** → 恢复后续兑现至 COMPLETED 且只入账一次、撤销被拒；
  丢响应 unknown 后收敛；**一站停机时其他站实验照常（实质隔离）**；全零单直接办结；
  `advance-all` 多单 reconcile。
- `tests/test_cli.py`：直接调用 `emalliance.ctl` 验证命令行参考客户端的建单/推进/查询/撤销，
  以及业务错误返回码 2、链路不确定返回码 3。
- `tests/test_demo_subprocess.py`：以子进程运行 `demo/demo.py --ephemeral`，
  要求退出码 0、`DEMO_RESULT=PASS` 且输出包含全部关键剧情标记。

`demo/demo.py` 的固定剧情与**预期终账**（三站初始 1000/500/300）：

| 站 | 最终可用 | 已登记 | 已冻结 | 已转出 | 已转入 | 构成 |
|---|---:|---:|---:|---:|---:|---|
| S1 | **840** | **60** | 0 | 100 | 0 | 初始 1000 − EXP-001 60 − T-001 净转出 100 |
| S2 | **150** | **350** | 0 | 0 | 0 | 500 − EXP-003 50 − EXP-004 300；T-001 净差 0；T-002/T-003 承诺均已收回 |
| S3 | **400** | **0** | 0 | 0 | 100 | 300 + T-001 净转入 100；T-002/T-003 无任何入账 |

订单结局：`T-2026-001 COMPLETED`（经历丢响应、S3 离线、运营员重启后办结）；
`T-2026-002 CANCELED`（S2 即时收回、S3 离线恢复后收回栅栏、晚到 commit 被拒）；
`T-2026-003 REJECTED`（S1 明确无法承诺 5000，S2 已承诺 100 自动收回）。
演示共 53 项断言，含每站账本恒等式校验。

---

## 7. 设计要点对照需求

| 需求 | 实现 |
|---|---|
| 各站独立数据库、断联仍可登记本站机时 | 每站独立进程 + 独立 SQLite 文件；实验登记只依赖本站库；测试/演示验证 S3 停机时 S1/S2 登记与查询正常 |
| 凭实验编号+正整数登记，不足拒绝，成功不可撤销 | `experiments` 表 + 事务内余额校验；登记只追加；无删除/撤销接口 |
| 调拨单唯一编号 + 多行，每行不同站，整单轧差 | `common.net_deltas`；建单校验 `from≠to`、正整数、站点已知；净零站不落额度变动 |
| 净转出只承诺净转出、净转入只增加净转入 | 每单每站至多一条净额行；commit 金额=−净差，post-in 金额=净差 |
| 任一净转出明确不足则整单不发、已承诺可收回 | `INSUFFICIENT_AVAILABLE` → REJECTING → 对所有 out 行幂等 release → REJECTED |
| 站端可独立停机重启；断联=暂时不确定 | SQLite 持久化 + 重启夹具/子进程重启验证；传输异常统一 `TransportError/unknown`，绝不作拒绝 |
| 未完成调拨的承诺额度不能用于实验/其他调拨；转入不提前可用 | commit 即把金额从 `available` 移入 `committed`，实验与新承诺只校验 `available`；post-in 只在 APPROVED 后发生 |
| 其他可用分钟照常办理 | 演示中承诺冻结期间 S2 成功登记 300，而尝试动用冻结额（仅剩 70）被拒 |
| 获准前运营员可撤销；撤销后恢复通信各站收回承诺、无转入 | cancel 状态机 + 幂等 release + 离线 pending + 恢复 advance；转入行终态置 skipped |
| 获准后必须兑现所有净转入，站离线也继续，不退转出 | APPROVED 为持久化不可逆点；目标 pending 重试至 posted → COMPLETED；撤销 409；settled 后 release 站端也拒绝 |
| 各站分别入账，运营查询区分已获准/待入账，全部入账才办结 | `order_stations` 四阶段状态 + 快照；COMPLETED 判定=所有 in posted |
| 晚到消息与同号重试不得颠倒结果 | 单号/实验号幂等表 + 站端状态守卫（released 栅栏、settled 不可逆）+ 运营员状态机与串行锁 |
| 恢复通信后凭原单号继续 | `POST /api/orders/{oid}/advance` 与 `/api/advance-all`；演示含运营员与站点双重启 |
| 各站可查可用与已登记分钟 | `GET /api/account`（另含冻结/转出/转入）与 `GET /api/experiments` |
| HTTP 接口、同号同内容不重复、改内容拒绝 | 见第 4 节与测试；实验号、订单号、(订单,站) 三级幂等 |
| 运行说明 + 可复跑测试 + 隔离/丢响应/重启/对账演示 | 本 README、`run_tests.sh`、`run_demo.sh`、`demo/demo.py` |

## 8. 实现假设与边界

- 服务仅记账，不接设备、不排预约；分钟为整数，单位“分钟”。
- 同一运营员进程内对同一订单串行推进（进程内锁）；本系统部署形态为**单运营员 + 多站服务**，
  站端与运营员均用 SQLite/WAL，适合演示与小规模联盟；状态转换全部先落库再发 HTTP，
  因此进程崩溃后用 `advance`/`advance-all` 即可收敛。
- 故障注入 `/__fault/*` 仅用于测试与演示，生产部署不应暴露（可在反向代理/防火墙层屏蔽）。
- 链路“断联”在演示中用两种方式真实模拟：故障开关丢响应（连接被掐断）与进程停止/重启。
