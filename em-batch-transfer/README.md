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

# 全部可复跑测试：站端 11 项 + 运营员 10 项 + CLI 3 项 + 对账 13 项 + 子进程端到端演示 1 项
# （原调拨体系共 38 项）+ 电镜预约/跨站改签/核销 25 项（tests/test_reservations.py）
# + 可追溯电镜结果包 29 项（tests/test_packages.py）+ 结果包子进程演示 1 项 = 共 93 项
./run_tests.sh
```

`run_demo.sh` 成功时最后一行为 `DEMO_RESULT=PASS`，并打印 `通过 73 项，失败 0 项`；
`run_tests.sh` 全部用例 `OK`（含预约体系 25 项：真实 HTTP + 真实 SQLite + 丢响应/重启/并发竞态）。
演示每次重建 `data/demo/`，可反复重跑，结果确定。

> **新增预约体系**：在原调拨服务中实现了“带时区整分钟时段预约 + 跨站改签 + 站端离线核销”，
> 接口、协议与测试见下文 **第 4.4 节** 与 `tests/test_reservations.py`（24 个用例）。
> 原有实验登记（`POST /api/experiments`）与调拨四动作入口完全不变；预约核销成功时
> 写入的就是现有 `experiments` 台账与对账流水。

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
│   ├── booking_engine.py     # 预约受理 + 跨站改签状态机（锁定→交出资格→新确认/补偿释放）
│   ├── operator_server.py     # 运营员 HTTP 服务（调拨 + 预约/改签/查询 + 结果包）
│   ├── package_store.py       # 结果包 SQLite 台账（清单固定/撤回永久/审计，共用 operator.db）
│   ├── package_engine.py      # 结果包求值：引用闭包、去重、撤回传递、断联等待
│   ├── reconciliation.py      # 联盟对账：发起/续办/查询、因果核对、三类在途、恒等式
│   └── ctl.py                # 命令行参考客户端（含 booking-/reschedule-/station-verify 与结果包命令）
├── demo/demo.py              # 可复跑剧情演示（真实子进程、丢响应、重启、对账）
├── tests/                    # unittest 接口/端到端测试（真实 HTTP + 真实 SQLite）
│   ├── _util.py              # 临时目录起停真实服务、重启夹具
│   ├── test_station.py       # 站端 11 个用例
│   ├── test_operator.py      # 编排与端到端 10 个用例
│   ├── test_reconciliation.py # 联盟对账 13 个用例
│   ├── test_reservations.py  # 预约/跨站改签/核销 25 个用例（含并发竞态/重启/丢响应）
│   ├── test_packages.py      # 结果包发布/领取/撤回 25 个用例（含断联/双端重启/撤回传递）
│   ├── test_cli.py           # ctl 命令行 3 个冒烟用例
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
| `POST /api/reconciliations` | 按编号发起对账：`{"reconciliation_id":"R-001","since":{...}?}`；全部就绪 201 返回 statement，否则 200 返回 `WAITING` 与等待进度；同号重复发起返回已结结果 |
| `POST /api/reconciliations/{rid}/resume` | 凭原编号续办（恢复通信/重启后）：可能结单，也可能仍 `WAITING` |
| `GET /api/reconciliations/{rid}` | 查询：已结单返回同一份 statement；未结单返回最近一次等待进度 |
| `GET /api/reconciliations` | 对账单列表与状态 |

状态取值：订单 `CREATED / COMMITTING / CANCELING / CANCELED / REJECTING / REJECTED / APPROVED / COMPLETED`；
站行阶段：`commit_status ∈ pending/unknown/committed/failed/released`，
`release_status ∈ none/pending/released/failed`，
`settle_status ∈ none/pending/settled`，
`post_status ∈ none/pending/posted/skipped`。
对账单状态：`WAITING / COMPLETED`。

站端另有一个对账确认接口（一般只由运营员调用）：

| 方法与路径 | 说明 |
|---|---|
| `POST /api/reconcile/checkpoint` | 站端确认一段已发生的本地记账范围：`{"checkpoint_id":"R-001","since":0}`。只读、不锁库、不暂停写入；返回 `local_tail`、`safe_position`、`(since, safe]` 的流水 `rows[]`（含 `seq/phase/amount/ledger_id/causal_seq`）、`order_stages`（截至该位置的逐单阶段）与 `account` 投影 |

---

## 4.3 联盟对账（按编号发起 / 续办 / 查询）

**一句话口径**：对账单覆盖运营员 + 全部配置站点，各参与方分别确认一段**已发生的本地记账范围**；
所有方都就绪才结单，任何一方失联或存在断链都只显示等待进度，绝不拿缺数结果结单。

### 覆盖范围与“连续历史”

- 对账单有一个**时间切面**：续办（以及发起）的那一刻就是各参与方一致确认的时点。
  每一位参与方都把截至该时点、从上一个覆盖位置起的**全部**本地记录纳入，
  因此自然满足“至少覆盖到确认时本地已有位置”“只能多纳入后续记录、且必须连续”，
  不可能跳过早先记录；切面之后的新记录留给下一张单。
- 各站与运营员的流水 `seq` 各自自增、互不对应，因此不设全局序号边界：
  每方报告自己的 `local_tail` 与 `safe_position`，对账单记录各方覆盖到的位置。
  同一个对账编号多次续办时，已包含的记录不会回退。
- 对账期间**照常登记实验、照常办理调拨**：站端确认只读，账户投影 = 实时账户减去“覆盖之后已发生的增量”，
  因此无需暂停写入或等台账静默；也不假设各机时钟同步或 HTTP 请求按发送顺序抵达。

### 因果规则（纳入结果必须纳入原因）

- 站端流水每行带 `causal_seq`：`release`/`settle` 依赖本单本地 `commit`，`post_in` 依赖本单承诺链路；
  依赖缺失时该站的覆盖停在缺口之前（`safe_position` 不再前进），不越过缺口结单。
- 运营员流水记录每单的运营决定（`ORDER_APPROVED` / `ORDER_CANCEL_DECIDED` / `ORDER_REJECT_DECIDED`）。
  跨站核对要求：站端 `settle`/`post_in` 能对上获准决定，`release` 能对上撤销/拒发（或获准前）决定，
  `commit` 能对上建单记录；否则保持 `WAITING`。
- 以**真正落库**为准：`commit` 业务成功但响应丢失，站端仍有承诺流水，对账单照常纳入该站动作；
  运营员记 `unknown` 不影响站端已发生的事实。

### 对账单内容

- `stations[]`：每站 `available_minutes`、`registered_minutes`、`covered_seq`（覆盖到的记录位置）等；
- `operator`：运营员覆盖到的 `covered_seq` 与纳入的流水行；
- `inflight`：三类在途分钟，逐条按 `(order_id, station_id, phase)` 列示
  `minutes`、`station_seq`、`station_ledger_id`、`operator_decision_seq`，可按编号 + 阶段复核：
  1. `pending_frozen` 待裁决的源站冻结（整单尚未获准，站端 `committed` 真实存在）；
  2. `unrecovered` 已决定拒发/撤销但尚未收回的冻结（运营决定已落库、站端 `release` 未确认）；
  3. `pending_inbound` 已获准而尚未真正入账的净转入（**按目的站列示**）。
  源站尚未补做结算的已获准承诺属于**获准拨付的资金来源**，不再计为冻结（否则同一分钟被加两次）；
- `totals`：恒等式

  ```
  Σ各站(available + registered) + Σ三类在途分钟 == 联盟初始分钟总额
  ```

  结单前必须成立，否则保持等待。

### 失联、重启与幂等

- 任一站不可达：状态 `WAITING`，`progress.waiting.stations[]` 标出 `unreachable`；查询/续办都不结单。
- 运营员、站端各自可独立重启；通信恢复后 `POST /api/reconciliations/{rid}/resume` 凭原编号续办。
- 结单结果落库；同号再次发起、续办或查询都返回同一份 `statement`（`idempotent:true`）。
- 启用功能前已存在的账目与未结订单：站端与运营员在首次打开新库时自动补录流水
  （`seed`、历史 `experiment`、已有承诺/结算/收回、已有订单与阶段），首张对账单从 0 纳入，
  无需单独生成“启用前”的对账单。

### 示例

```bash
curl -s -X POST http://127.0.0.1:8200/api/reconciliations \
  -H 'Content-Type: application/json' -d '{"reconciliation_id":"R-2026-01"}'
# 若某站离线：{"status":"WAITING","progress":{...,"waiting":{"stations":[{"station_id":"S3","state":"unreachable"}]}}}
curl -s -X POST http://127.0.0.1:8200/api/reconciliations/R-2026-01/resume
curl -s http://127.0.0.1:8200/api/reconciliations/R-2026-01
python3 -m emalliance.ctl reconcile-start --operator http://127.0.0.1:8200 --id R-2026-02
```

### 4.4 电镜预约、跨站改签与站端核销（本次新增）

在原调拨服务内新增了一条完整的“时段预约”业务线，复用同一套 HTTP/SQLite/幂等/故障注入设施，
**不改变**原有实验登记与调拨入口。每站一台电镜；运营端受理预约/改签/查询，
站端值班员凭确认凭据在本站核销（运营端不可达也可核销）。

#### 4.4.1 时段与占用口径

- 时间一律为**带时区偏移的 ISO 8601 整分钟**（秒/微秒为 0，如 `2027-03-15T09:00+08:00`
  或 `2027-03-15T01:00:00Z`）；服务端归一化为绝对 epoch 分钟比较，跨时区同一时刻等价。
- 区间语义 **含起点、不含终点** `[start_min, end_min)`；`[09:00,10:00)` 与 `[10:00,11:00)`
  首尾相接，**不冲突**。
- 站端预约行状态：`HOLDING`（改签目标锁定）/ `BOOKED`（有效预约+当前凭据）/
  `SURRENDERED`（原站已交出资格的墓碑，时段已释放）/ `VERIFIED`（已核销）/ `RELEASED`（锁定补偿释放）。
- 占用日历的状态为 `BOOKED / HOLDING / VERIFIED`：**已核销时段仍算占用，不能重叠再卖**；
  `SURRENDERED / RELEASED` 不再占用，原时段可重新预约。
- 建约与锁定**不扣分钟**；核销成功时才在本站按预约时长扣减 `available`、增加 `registered`，
  并写入与 `POST /api/experiments` 完全相同的 `experiments / ledger / station_journal`，
  因此 `GET /api/experiments`、`GET /api/account` 与联盟对账单都能查到这笔实验登记并对账。

#### 4.4.2 凭据与请求号

- 成功预约返回**预约号** `reservation_id`（运营员生成，形如 `R-3F9A...`）、站点、时段与
  **该次确认凭据** `confirmation.token`（形如 `conf_...`）与 `confirmation.version`（首版为 1）。
- 每个预约任意时刻至多一个有效确认：改签成功后目标站签发新版本凭据（version 单调 +1），
  原站凭据在“交出资格”事务中立即置空失效；改回原站时复用该站历史预约行并替换为最新凭据，
  旧凭据（含更早版本）一律 `CONFIRMATION_INVALID`。
- 三类操作各自由客户端提供 `request_id` 作为幂等键：
  - 预约：`POST /api/bookings` 的 `request_id`（运营端）；
  - 改签：`POST /api/reschedules` 的 `request_id`（运营端，同时作为各站动作的幂等键）；
  - 核销：`POST /api/reservations/<rid>/verify` 的 `request_id`（站端，离线重试也靠它）。
- 同号同参重试返回**原办理结果**（成功响应/原失败码）；同号异参返回
  `409 REQUEST_CONTENT_CONFLICT`。站端另有 `station_requests(op, request_id)` 表保存
  每个动作的原响应/原错误，响应丢失后重试不重签凭据、不重复扣账。

#### 4.4.3 跨站改签协议与竞态裁决

改签请求指定 `reservation_id`、当前 `confirmation`、`target_station` 与**等长**新时段
（时长必须等于原预约，且目标站必须不同于当前站）。运营端持久化改签请求与阶段，状态机为：

```
CREATED
  │ ① 目标站 hold：创建 HOLDING 行并占用目标时段（等待期间别人不可约）
  ├─ 目标 SLOT_CONFLICT ───────────────────────▶ FAILED(SLOT_CONFLICT)，原预约未触碰
  ▼
TARGET_HELD
  │ ② 原站 surrender(原确认)：与“站端核销”在同一 SQLite 事务内按状态+凭据裁决
  ├─ 原站已 VERIFIED（核销先成功）─┐
  ├─ 原确认不匹配（CONFIRMATION_INVALID）─┤
  │                              ▼
  │                    RELEASING_TARGET ③ release-hold 幂等释放目标锁定
  │                              └──────────────▶ FAILED（RESCHEDULE_VERIFIED_FIRST /
  │                                                CONFIRMATION_INVALID），目标时段可再约
  ├─ 链路异常/响应丢失/5xx ── 停留当前阶段，PENDING，同号 advance/重发收敛（站端幂等）
  ▼ surrender 成功（同一刻旧凭据失效、原时段释放）
SURRENDERED
  │ ④ 目标站 activate(version+1)：HOLDING → BOOKED，签发新确认（重试返回同一凭据）
  ├─ 链路异常 ── PENDING 重试
  ▼
DONE = SUCCEEDED：运营镜像切到目标站/新时段/新确认；原时段已可重新预约
```

关键竞态保证：

- **核销 vs 交出资格**：站端 `verify` 与 `surrender` 都在 `threading.RLock` 串行化的
  `BEGIN IMMEDIATE` 事务内检查“状态==BOOKED 且凭据常量时间相等”后原子翻转。
  核销先赢 → 原行 `VERIFIED` 并已扣账/写实验，surrender 返回 `RESERVATION_ALREADY_VERIFIED`，
  运营端释放目标锁定，改签终态 `RESCHEDULE_VERIFIED_FIRST`；交出先赢 → 原行 `SURRENDERED`、
  旧 token 立即置空，随后的核销得到 `CONFIRMATION_INVALID`。同一预约因此**最多成功核销一次**。
- **时段不超卖**：所有建约/锁定/激活复用同一套“占用状态区间重叠检查”，在同一写事务内完成；
  并发预约/改签/核销/其它预约由站端锁 + SQLite 写锁串行，重叠请求只有一个成功。
- **等待期锁定**：目标时段在 `HOLDING` 阶段即参与重叠判断，改签等待原站期间无法被别人购买；
  失败补偿的 `release-hold` 幂等，释放后立即可约。
- **断联/重启**：运营端预约/改签请求行与阶段落 SQLite；任何一步 TransportError/响应丢失都只置
  `PENDING`（HTTP 202 + 等待快照），`GET /api/bookings/<rid>`、`GET /api/reschedules/<req>`
  可查等待状态，`POST .../advance` 或重发同号请求继续；运营员、各站可独立重启（库文件不变），
  凭原请求号收敛。`GET /api/reservations/<rid>` 每次向当前站同步权威状态，离线核销后重启运营员
  也能查到 `VERIFIED` 与实验编号；站不可达时返回最近镜像并标注 `sync.synced=false`。

#### 4.4.4 运营端接口（`http://127.0.0.1:8200`）

| 方法与路径 | 请求体 / 说明 |
|---|---|
| `POST /api/bookings` | `{"request_id":"BK-1","station_id":"S1","start":"2027-03-15T09:00+08:00","end":"2027-03-15T10:00+08:00"}`；成功 201 返回预约快照（顶层含 `reservation_id/station_id/slot/confirmation/confirmation_token`）；同号重试 200 `duplicate:true`；未明 202 `status:PENDING`；冲突 409 `SLOT_CONFLICT`；同号异参 409 `REQUEST_CONTENT_CONFLICT`。`POST /api/reservations` 为等价 RESTful 别名 |
| `GET /api/bookings/<request_id>` | 预约请求状态：`PENDING/SUCCEEDED/FAILED`、阶段、`result`（原办理结果）、`error` |
| `POST /api/bookings/<request_id>/advance` | 凭原请求号再驱动一次（重启/恢复后续办），返回最新快照 |
| `GET /api/reservations` | 全部预约镜像列表 |
| `GET /api/reservations/<reservation_id>` | 预约详情：时段、当前 `confirmation`、`state`、`verification`、`sync`（向站端同步结果）、`pending_reschedule/latest_reschedule` |
| `POST /api/reschedules` | `{"request_id":"RS-1","reservation_id":"R-...","confirmation":"conf_...","target_station":"S2","start":"...","end":"..."}`；成功 200 `SUCCEEDED` 且顶层带新 `confirmation_token`；等待 202；目标冲突 409 `SLOT_CONFLICT`；核销先赢 409 `RESCHEDULE_VERIFIED_FIRST`；凭据错 409 `CONFIRMATION_INVALID`；同站/不等长 400；已有在途改签 409 `RESCHEDULE_IN_PROGRESS` |
| `GET /api/reschedules/<request_id>` | 改签请求状态/阶段/原结果/错误 |
| `POST /api/reschedules/<request_id>/advance` | 驱动改签状态机推进一次（补偿释放/重试等） |
| `POST /api/reschedules/advance-all` | 推进所有 PENDING 改签 |
| `POST /api/reservation-requests/advance-all` | 同时推进所有 PENDING 预约与改签 |

#### 4.4.5 站端接口（每个站一个 base_url，值班员/运营员调用）

| 方法与路径 | 说明 |
|---|---|
| `POST /api/reservations/create` | 运营员建约：`{"request_id","reservation_id","start_min","end_min","tz"}`；201/幂等 200；冲突 `SLOT_CONFLICT` |
| `POST /api/reservations/hold` | 改签目标锁定（HOLDING 占用时段），同参幂等；复用本站历史墓碑行（改回原站） |
| `POST /api/reservations/<rid>/activate` | `{"request_id","confirmation_seq"}`；HOLDING→BOOKED 并签发新凭据；同号重放同一 token |
| `POST /api/reservations/<rid>/surrender` | `{"request_id","confirmation"}`；原站交出资格；成功 `SURRENDERED` 且旧凭据失效；已核销 409 `RESERVATION_ALREADY_VERIFIED`；凭据不符 409 `CONFIRMATION_INVALID` |
| `POST /api/reservations/<rid>/release-hold` | `{"request_id"}`；失败补偿释放锁定（幂等） |
| `POST /api/reservations/<rid>/verify` | **值班员核销**：`{"request_id":"VR-1","confirmation":"conf_...","experiment_id":"EXP-001"}`；成功 201 返回 `state:VERIFIED`、扣账后的 `available_minutes/registered_minutes` 与 `experiment_id`；可用分钟不足 409 `INSUFFICIENT_MINUTES`；实验编号已被任何登记占用 409 `EXPERIMENT_ID_CONFLICT`；凭据无效/已失效 409 `CONFIRMATION_INVALID`；重复核销 409 `RESERVATION_ALREADY_VERIFIED`；同核销号异参 409 `REQUEST_CONTENT_CONFLICT`。业务失败时预约与凭据保持可用 |
| `GET /api/reservations` / `GET /api/reservations/<rid>` | 本站预约列表 / 单预约权威状态（含当前凭据或核销结果）；无记录 404 `RESERVATION_NOT_AT_STATION` |

故障注入同样适用于新路径，例如让 S1 的下一次 `surrender` 业务落库后丢响应：

```bash
curl -s -X POST http://127.0.0.1:8101/__fault/control \
  -H 'Content-Type: application/json' -d '{"drop_next":1,"match":"surrender"}'
```

#### 4.4.6 端到端 curl / CLI 示例

```bash
# 1) 运营端预约 S1 明天 09:00-10:00（+08:00），记下预约号与凭据
curl -s -X POST http://127.0.0.1:8200/api/bookings -H 'Content-Type: application/json' \
  -d '{"request_id":"BK-001","station_id":"S1","start":"2027-03-15T09:00+08:00","end":"2027-03-15T10:00+08:00"}'
# -> {"status":"SUCCEEDED","reservation_id":"R-....","confirmation_token":"conf_....", ...}

# 2) 凭原请求号重试：同一预约号、同一凭据
curl -s -X POST http://127.0.0.1:8200/api/bookings -H 'Content-Type: application/json' \
  -d '{"request_id":"BK-001","station_id":"S1","start":"2027-03-15T09:00+08:00","end":"2027-03-15T10:00+08:00"}'

# 3) 改签 S1 -> S2 的等长时段（用第 1 步的当前凭据）
curl -s -X POST http://127.0.0.1:8200/api/reschedules -H 'Content-Type: application/json' \
  -d '{"request_id":"RS-001","reservation_id":"R-....","confirmation":"conf_OLD",
       "target_station":"S2","start":"2027-03-16T09:00+08:00","end":"2027-03-16T10:00+08:00"}'
# 成功 -> 新 confirmation_token；若断联返回 202 PENDING：
curl -s http://127.0.0.1:8200/api/reschedules/RS-001
curl -s -X POST http://127.0.0.1:8200/api/reschedules/RS-001/advance

# 4) 站端值班员在 S2 核销（运营端不可达时直接打 8102 也一样）
curl -s -X POST http://127.0.0.1:8102/api/reservations/R-..../verify \
  -H 'Content-Type: application/json' \
  -d '{"request_id":"VR-001","confirmation":"conf_NEW","experiment_id":"EXP-2027-001"}'
curl -s http://127.0.0.1:8102/api/experiments        # 现有台账中可查这笔实验登记
curl -s http://127.0.0.1:8200/api/reservations/R-.... # 运营查询同步到 VERIFIED

# CLI 等价命令
python3 -m emalliance.ctl booking-create --operator http://127.0.0.1:8200 \
  --request-id BK-CLI --station S1 --start 2027-03-15T09:00+08:00 --end 2027-03-15T10:00+08:00
python3 -m emalliance.ctl reschedule-create --operator http://127.0.0.1:8200 \
  --request-id RS-CLI --reservation-id R-.... --confirmation conf_OLD \
  --target-station S2 --start 2027-03-16T09:00+08:00 --end 2027-03-16T10:00+08:00
python3 -m emalliance.ctl station-verify --url http://127.0.0.1:8102 \
  --reservation-id R-.... --request-id VR-CLI --confirmation conf_NEW --experiment-id EXP-CLI
```

---

## 4.5 可追溯电镜结果包：发布、领取与撤回（本次新增）

联合研究团队从各高校实验站领取**可追溯的电镜结果包**。某次校准发现问题时，
已经引用相关结果的其它团队也要停止从联盟服务领取受影响的包。该业务线复用同一套
HTTP/SQLite/幂等设施，**不改变**原有调拨、预约与实验登记入口。

### 4.5.1 领域模型与状态

**站端（每个站独立 SQLite，运营端断联仍可办理）**

- 校准 `calibrations`：`PENDING`（待确认）→ `CONFIRMED`（确认通过）；
  `WITHDRAWN` 为永久终态。同一校准可覆盖多个实验。
- 结果版本 `results`：以 **(本站已登记实验编号, 版本号)** 为主键，每个版本固定
  一份小型 JSON 内容和一个本站校准编号；`REGISTERED` → `WITHDRAWN`（永久）。
  已有版本内容**不能被替换**，更正结果只能登记新版本。普通实验登记与预约核销产生的
  实验都可关联结果，过去登记的实验也可补录。
- 站端只在结果登记时校验“实验与校准均已在本站存在”；**不要求校准确认**，
  确认通过后关联结果才有资格被运营端发布。
- 追加式审计 `result_audit`：校准/结果的每次登记、确认、撤回都留痕。

**运营端（与调拨共用 operator.db，独立表）**

- 结果包 `result_packages`：以发布编号 `package_id` 为幂等键，
  `PUBLISHED` / `WITHDRAWN`。第一次受理即把清单（含条目顺序）与指纹落库固定，
  同号提交不同清单一律 `409 PACKAGE_MANIFEST_CONFLICT`；撤回不删行，
  已发布或已撤回的包仍可查询原清单。
- 发布包**不缓存任何站端内容**：每次发布/领取都沿引用闭包实时向涉及站点求值。

一次办理对整套来源的结论（**响应只给状态和原因**），优先级从高到低：

| 状态 | 触发条件 | HTTP |
|---|---|---|
| `ERROR` | 引用不存在的结果版本/包、引用未发布成功的包、包环、未知站点 | 422（明确报错，不是等待） |
| `UNAVAILABLE` | 包被运营撤回、结果版本被撤回、其引用校准被撤回（影响沿引用传递） | 200 状态信封 |
| `WAITING` | 校准仍待确认，或断联/超时等原因无法确认所需状态 | 200 状态信封 |
| `DELIVERED` | 全套来源在本次办理期间确实同时有效 | 200，领取时附去重后内容 |

### 4.5.2 引用、去重与撤回传递

- 清单条目两类：明确来源 `{"type":"result","station_id","experiment_id","version"}`
  与包间引用 `{"type":"package","package_id"}`；清单必须非空。
- 求值先沿包间引用展开**传递闭包**，再把全部原始结果引用按站点分组，
  **每站一次**批量只读调用（只联系包实际涉及的站点），因此“本次办理期间
  同时有效”取自各站同一批快照。
- 同一原始版本（同站/同实验/同版本）经多条引用路径进入时**只交付一份**，
  但 `GET /api/packages/<id>/references` 仍完整给出包间边、闭包与去重后来源。
- 撤回一个包、一个原始结果版本，或该版本引用的校准，都会让依赖它的包
  `UNAVAILABLE` 并沿引用逐级传递；其它来源完整、仍然有效的包照常交付。
- 断联期间无法确认状态一律 `WAITING`，绝不当作撤回或不存在；恢复后凭原编号、
  原清单重试即可。撤回是永久的：重试历史发布不能恢复已撤回的结果或包，
  也绕不过领取校验。

### 4.5.3 站端接口（每个站一个 base_url）

| 方法与路径 | 说明 |
|---|---|
| `POST /api/calibrations` | 登记校准 `{"calibration_id","note"?}`，初始 `PENDING`；同号重试幂等 200/新登记 201 |
| `POST /api/calibrations/<cid>/confirm` | 确认通过；重复确认幂等；已撤回 `409 CALIBRATION_WITHDRAWN`；不存在 404 |
| `POST /api/calibrations/<cid>/withdraw` | **整批撤回校准**：校准与其关联的全部结果版本一并永久撤回，返回 `withdrawn_results[]` |
| `GET /api/calibrations` / `GET /api/calibrations/<cid>` | 列表 / 单个校准 |
| `POST /api/results` | 登记结果 `{"experiment_id","version","content","calibration_id"}`；实验或校准不存在 404；同 (实验,版本) 重复登记 `409 RESULT_VERSION_EXISTS`（内容不可替换） |
| `POST /api/results/<experiment_id>/<version>/withdraw` | 值班员撤回单个结果版本（永久，幂等） |
| `GET /api/results` / `GET /api/results/<experiment_id>/<version>` | 列表 / 单个结果（含 content、校准号、状态） |
| `POST /api/results/resolve` | 运营端批量求值 `{"refs":[{"experiment_id","version"}...]}`，一次只读事务返回每条的 `valid/pending/result_withdrawn/calibration_withdrawn/not_found` 与内容 |
| `GET /api/results/audit` | 本站校准/结果追加式审计 |

### 4.5.4 运营端接口（`http://127.0.0.1:8200`）

| 方法与路径 | 说明 |
|---|---|
| `POST /api/packages` | 发布：`{"package_id","manifest":[...]}`；返回 `DELIVERED/WAITING/UNAVAILABLE` 状态信封；来源问题 `422 MANIFEST_SOURCE_ERROR`；同号异清单 `409 PACKAGE_MANIFEST_CONFLICT`；同号同清单重试沿用原编号 |
| `GET /api/packages/<id>/contents` | 研究团队领取：实时重算；仅**已发布成功**的包在 `DELIVERED` 时附去重后的 `contents[]`（每份带 station/experiment/version/calibration 与 content），其余状态 `contents` 为空。受理过但从未发布成功的包，GET 不隐式发布：来源未齐按 WAITING/UNAVAILABLE/422 返回，来源已齐也返回 WAITING 并要求用原编号原清单重试发布 |
| `POST /api/packages/<id>/withdraw` | 运营员永久撤回 `{"reason"?}`；幂等；撤回后领取恒为 `UNAVAILABLE` |
| `GET /api/packages/<id>` | 查发布包（已撤回也返回，原清单固定可查） |
| `GET /api/packages/<id>/references` | 直接清单、传递闭包 `package_closure`、包间边 `package_edges`、去重后 `result_sources` |
| `GET /api/packages` / `GET /api/packages/audit` / `GET /api/packages/<id>/audit` | 列表与运营端审计 |
| 未知包 `GET .../contents` | `404 PACKAGE_NOT_FOUND` |

### 4.5.5 curl / CLI 示例

```bash
# 站端：实验（普通登记或预约核销均可）→ 校准 → 结果版本
curl -s -X POST http://127.0.0.1:8101/api/experiments -H 'Content-Type: application/json' \
  -d '{"experiment_id":"EXP-1","minutes":60}'
python3 -m emalliance.ctl calibration-register --url http://127.0.0.1:8101 --id CAL-1
python3 -m emalliance.ctl calibration-confirm  --url http://127.0.0.1:8101 --id CAL-1
python3 -m emalliance.ctl result-register --url http://127.0.0.1:8101 \
  --experiment-id EXP-1 --version v1 --calibration-id CAL-1 --content '{"mag":"200k"}'

# 运营端发布（明确来源 + 包间引用），然后领取
python3 -m emalliance.ctl package-publish --operator http://127.0.0.1:8200 --id PKG-1 \
  --manifest '[{"type":"result","station_id":"S1","experiment_id":"EXP-1","version":"v1"}]'
python3 -m emalliance.ctl package-fetch --operator http://127.0.0.1:8200 --id PKG-1

# 撤回：站端单版本 / 整批校准；运营端撤回包
python3 -m emalliance.ctl result-withdraw      --url http://127.0.0.1:8101 \
  --experiment-id EXP-1 --version v1
python3 -m emalliance.ctl calibration-withdraw --url http://127.0.0.1:8101 --id CAL-1
python3 -m emalliance.ctl package-withdraw --operator http://127.0.0.1:8200 --id PKG-1
python3 -m emalliance.ctl package-references --operator http://127.0.0.1:8200 --id PKG-1
```

### 4.5.6 测试与演示

- `tests/test_packages.py`（29 项，真实 HTTP + 真实 SQLite + 线程内服务重启）：
  校准生命周期与永久撤回、结果内容不可替换与新版本更正、历史/核销实验补录、
  整批校准联动撤回、站端无运营端自治与重启持久化、`resolve_refs` 五态分类；
  发布三态、非空清单校验、第一次受理固定清单与同号异清单拒绝、待确认→等待→确认后
  原编号重试、不存在来源/未发布包 422、三级引用闭包、多路径去重与引用边、
  结果/校准/运营撤回的传递与永久性、断联等待与恢复重试、运营端重启规则不变、
  只联系涉及站点、每次领取实时重算。
- `demo/demo_packages.py`（19 项断言，真实独立子进程 + 断联 + 双端重启）：
  `python3 demo/demo_packages.py`，成功打印 `DEMO_RESULT=PASS`；
  已纳入 `./run_demo.sh` 与 `tests/test_demo_subprocess.py`。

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

# 联盟对账：发起 -> 若某站离线则返回 WAITING；恢复后凭原编号续办 -> 查询同一份结果
python3 -m emalliance.ctl reconcile-start --operator http://127.0.0.1:8200 --id R-MANUAL-1
python3 -m emalliance.ctl reconcile-resume --operator http://127.0.0.1:8200 --id R-MANUAL-1
python3 -m emalliance.ctl reconcile-get --operator http://127.0.0.1:8200 --id R-MANUAL-1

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

`./run_tests.sh` 共 93 个用例（原调拨体系 38 个，含 1 个把演示脚本作为子进程完整复跑的用例；
预约体系 25 个；可追溯结果包 29 个 + 结果包子进程演示 1 个），全部使用真实 HTTP（127.0.0.1）
与真实 SQLite，服务跑在后台线程或子进程中：

- `tests/test_reservations.py`（25 项）：带时区整分钟/半开区间/相邻不冲突/时区等价/非法时间；
  预约返回号-站-时段-凭据且建约不动分钟；请求号幂等与同号异参拒绝；已核销时段仍占用；
  12 线程并发同段预约恰好一个成功、同请求号并发重复提交收敛为一单；
  改签成功全链路（新确认版本、旧凭据失效、原时段释放、目标段防重）；目标冲突保留原预约并可核销；
  等长/异站/在途单校验；**核销先赢 → `RESCHEDULE_VERIFIED_FIRST` + 目标释放可再约**；
  **交出先赢 → 旧凭据即刻失效**；原站不可达时 HOLDING 仍挡住目标售卖、重启后续办；
  surrender/activate/verify 三类响应丢失后同号重试得到同一凭据/同一结果；
  **运营员重启**凭改签请求号续办；改回原站只认最新确认（三版凭据仅最新可用）；
  **运营端停机时站端离线核销**、重启后查询同步 VERIFIED；不足分钟/实验号冲突失败且预约可用、
  失败请求号重放、调拨净转入补分钟后核销成功；核销请求幂等与同一预约只核销一次；
  预约核销实验进入现有台账与对账单且恒等式成立；CLI 预约/改签/核销/查询冒烟与 rc=2。

- `tests/test_reconciliation.py`：对账结单覆盖全部参与方、恒等式成立；
  三类在途分钟（待裁决冻结、已决定未收回、已获准未入账）逐项核对；
  已获准未结算的承诺不再重复计冻结；参与方失联 → WAITING 并给出等待进度，
  重启后同号续办结单；对账期间照常写入且下一张单连续纳入；缺运营决定时拒绝结单；
  同号幂等、参数校验；站端记录位置与因果；启用前站端/运营端数据自动补录。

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
- `tests/test_packages.py`（29 项）：校准 PENDING/CONFIRMED/WITHDRAWN 生命周期与永久不可恢复；
  结果版本内容不可替换、更正走新版本；历史/核销实验补录；整批校准联动撤回多实验结果；
  站端无运营端自治与重启持久化；`resolve_refs` 五态分类；发布 DELIVERED/WAITING/UNAVAILABLE/
  422 四结论；非空清单与未知站校验；第一次受理固定清单、同号异清单拒绝、同号同清单幂等；
  三级引用闭包、多路径去重只交付一份且引用边可查；结果/校准/运营三类撤回的逐级传递与永久性；
  断联 WAITING 与恢复重试、运营端重启规则不变、只联系涉及站点、每次领取实时重算。
- `tests/test_demo_subprocess.py`：以子进程运行 `demo/demo.py --ephemeral` 与
  `demo/demo_packages.py`，要求退出码 0、`DEMO_RESULT=PASS` 且输出包含全部关键剧情标记。

`demo/demo.py` 的固定剧情与**预期终账**（三站初始 1000/500/300）：

| 站 | 最终可用 | 已登记 | 已冻结 | 已转出 | 已转入 | 构成 |
|---|---:|---:|---:|---:|---:|---|
| S1 | **810** | **60** | 0 | 150 | 20 | 1000 − EXP-001 60 − T-001 100 − T-004 50 + T-005 转入 20 |
| S2 | **110** | **370** | 0 | 20 | 0 | 500 − EXP-003 50 − EXP-004 300 − EXP-005 20 − T-005 净转出 20；T-001 净差 0；T-002/T-003 承诺均已收回 |
| S3 | **450** | **0** | 0 | 0 | 150 | 300 + T-001 净转入 100 + T-004 净转入 50；T-002/T-003 无任何入账 |

订单结局：`T-2026-001 COMPLETED`（经历丢响应、S3 离线、运营员重启后办结）；
`T-2026-002 CANCELED`（S2 即时收回、S3 离线恢复后收回栅栏、晚到 commit 被拒）；
`T-2026-003 REJECTED`（S1 明确无法承诺 5000，S2 已承诺 100 自动收回）；
`T-2026-004 COMPLETED`（对账单期间 S3 离线、结单时列为“已获准未入账”，恢复后补记入账）；
`T-2026-005 COMPLETED`（对账等待期间照常办理）。
演示共 73 项断言，含每站账本恒等式、对账恒等式与在途明细校验。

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
| 联盟对账按编号发起、续办、查询 | `POST /api/reconciliations` / `POST /{rid}/resume` / `GET /{rid}`；编号为幂等键，结单结果落库 |
| 对账单覆盖运营员与全部配置站点 | 各站 checkpoint + 运营员流水各自确认；`covers.stations` 为全部配置站点 |
| 各方确认一段已发生的本地记账范围 | 续办那一刻的一致切面；从上一 `covered_seq` 起整段连续纳入 append-only 流水 |
| 可多纳入后续记录，但必须是连续本地历史 | 覆盖位置单调只增；站端流水按 `seq` 逐条，缺口处 `safe_position` 停住 |
| 纳入结果不得排除原因（跨站同理） | 站端 `causal_seq` + 运营决定位置交叉核对；缺一方即 `WAITING`，不结单 |
| 以真正落库为准，响应丢失不抹掉站端动作 | 站端流水随事务落库；运营员 `unknown` 不改变站端已发生事实 |
| 不假设时钟同步/请求按序抵达 | 不比较时间戳；只看各自 append-only 序号与因果引用 |
| 对账期间登记与调拨照常，不暂停/不等静默 | checkpoint 只读；账户投影由实时账户减“覆盖后增量”得到，无需静默 |
| 给出各站可用/已登记分钟 | `stations[].available_minutes / registered_minutes`（另含冻结/转出/转入） |
| 三类在途分钟：待裁决冻结、已决定未收回、已获准未入账 | `inflight.pending_frozen / unrecovered / pending_inbound`，后者按目的站列示 |
| 可按记录位置、调拨编号、阶段核对 | 每条在途带 `station_seq`、`station_ledger_id`、`operator_decision_seq` |
| 恒等式：Σ可用+已登记+三类在途 = 初始总额 | 结单前强制校验 `totals.identity_holds`，否则保持 `WAITING` |
| 已获准未结算承诺属资金来源，不得重复计冻结 | `_inflight` 对 APPROVED/COMPLETED 的源站行不再计 `pending_frozen` |
| 启用前账目与未结订单须计入，无需启用前对账单 | 站端/运营员首次建新库时补录流水；首张对账单从 0 纳入 |
| 参与方失联显示等待进度，不结单 | `WAITING` + `progress.waiting.stations[].state=unreachable` |
| 各服务独立重启，恢复后凭原编号续办 | 流水/对账单持久化；`resume` 同号续办 |
| 同号结单后查询得到同一份结果 | `close_reconciliation` 只写一次；后续查询/发起返回同一 `statement` |
| HTTP 接口、运行说明、可复跑测试 | 本节接口、README、`tests/test_reconciliation.py` 13 项 + 演示对账剧情 |

### 7.1 预约 / 跨站改签需求对照（本次新增）

| 需求 | 实现 |
|---|---|
| 已有预约改到另一所学校，原预约保留到新时段有着落 | 改签先在目标站建 `HOLDING` 锁定（占用时段），再让原站交出资格，最后激活新确认；任一步失败都补偿或保留原状态 |
| 运营端受理预约/改签/查询；站端值班员凭确认核销，运营端不可达也能本站核销 | 运营端 `/api/bookings|/api/reschedules|/api/reservations`；站端 `POST /api/reservations/<rid>/verify` 只依赖本站 SQLite，测试验证运营员停机时核销成功、重启后查询同步 |
| 每站一台电镜；带时区整分钟；含起点不含终点 | `common.parse_slot` 归一化绝对 epoch 分钟并校验整分钟/时区；`intervals_overlap` 用 `a.start<b.end and b.start<a.end`；相邻不冲突、跨时区等价（测试覆盖） |
| 同站同时段只容一个预约；已核销仍占用 | 站端 `reservations` 表 + 写事务内重叠检查，占用状态 `BOOKED/HOLDING/VERIFIED`；`VERIFIED` 行不释放（`test_verified_slot_still_occupies_calendar`） |
| 成功给出预约号、站点、时段、该次确认凭据 | 运营员生成 `R-xxxxxxxx`；站端签发 `conf_...`；响应顶层与 `confirmation` 对象均返回 |
| 改签指定原预约、当前确认、另一站等长时段 | 请求体三要素；校验目标站≠当前站（`RESCHEDULE_SAME_STATION`）、时长相等（`DURATION_MISMATCH`）、站点已知 |
| 目标冲突则改签失败并保留原预约 | hold 阶段收到 `SLOT_CONFLICT` 即终态 FAILED，从未调用原站；测试随后用原凭据在原站核销成功 |
| 原站未交出资格前可核销；核销先成功则改签失败、目标可再约 | verify/surrender 同事务状态守卫；surrender 遇 `VERIFIED` → 运营端补偿 release 目标 → `RESCHEDULE_VERIFIED_FIRST`；测试断言目标段立即可约 |
| 原站交出后旧凭据即刻失效，目标最终给新确认，原时段可再约 | surrender 事务内置空 `active_token` 并置 `SURRENDERED`（占用谓词排除）；故障丢响应测试证明续办前旧 token 核销即被拒；activate 签发 version+1 新凭据 |
| 目标时段在改签等待原站期间不能许给别人 | `HOLDING` 计入占用；原站停机导致 PENDING 时，第三方预约同段得到 `SLOT_CONFLICT` |
| 每预约至多一个有效确认；改回原站只认最新确认 | 每次激活替换 token 并递增 version；旧站行 surrender 时清空；改回时复用墓碑行替换为最新 token；测试三版凭据仅最新可核销 |
| 核销提交凭据 + 实验编号；成功扣预约时长并产生现有台账可查可对账的实验登记 | `verify_reservation` 同事务写 `experiments`/`account`/`ledger`/`station_journal(J_EXPERIMENT)`；`GET /api/experiments`、对账 statement 与 checkpoint 均可见 |
| 可用分钟不足或实验编号被其他登记占用 → 核销失败且预约仍可用 | 事务内校验 `available>=duration` 与实验号 PK；失败回滚并落失败请求记录，预约仍 `BOOKED`、凭据有效；测试覆盖后经调拨补分钟/换实验号成功 |
| 正常实验登记与调拨继续用原入口 | 未改 `POST /api/experiments` 与调拨四动作；原 38 项测试全绿；新增测试还用原调拨单 S2→S1 补分钟后完成核销 |
| 任意并发下同一预约只核销一次、占用时段不被重叠再卖 | 站端 `RLock`+`BEGIN IMMEDIATE`+状态/凭据守卫；12 线程同段预约仅 1 成功；16 轮 surrender/verify 原子竞态 + 10 轮端到端改签/核销竞态断言互斥结局与单次核销 |
| 预约/改签/核销凭请求号重试；同号异参拒绝 | 运营 `booking_requests/reschedule_requests` 与站端 `station_requests(op,request_id)` 三级幂等 + 内容指纹；全部有测试 |
| 断联/结果未明可查等待状态；各服务独立重启后凭原请求号继续 | PENDING 快照 + `GET .../` + `/advance` + `advance-all`；故障注入丢响应、站端停机重启、运营员重启三类夹具测试 |
| 已完成请求重试得原结果；查询可见同步后的当前确认或核销结果 | 终态请求重放存储结果（含同一 token）；`GET /api/reservations/<rid>` 实时同步当前站 |
| HTTP 接口、运行说明、可复跑测试 | 第 4.4 节接口与 curl/CLI 示例、本 README、`tests/test_reservations.py` 25 项（`./run_tests.sh` 一键全跑 63 项） |

### 7.2 可追溯电镜结果包需求对照（本次新增）

| 需求 | 实现 |
|---|---|
| 站端以本站已登记实验编号+版本号登记，每版本固定一份小型 JSON 和一个本站校准编号 | `results` 表主键 (experiment_id, version)，`content_json` 落库后无更新接口；登记即校验实验、校准均在本站存在 |
| 校准可先登记为待确认，确认通过后关联结果才有资格发布 | `calibrations` PENDING→CONFIRMED；结果可在待确认时先登记，运营端求值把待确认判为 `WAITING`，确认后原编号重试即 `DELIVERED` |
| 同一校准覆盖多个实验；值班员可撤回单版本，也可撤回整批校准，撤回永久 | `results.calibration_id` 索引；`withdraw_result` 单版本撤回；`withdraw_calibration_batch` 同事务联动撤回全部关联结果与校准，终态 WITHDRAWN 不可恢复 |
| 运营端断联时站端仍能办理校准与结果 | 站端校准/结果/审计全部只依赖本站 SQLite；测试与演示在运营端停机/重启下完成站端办理并经重启校验持久化 |
| 更正用新版本登记，已有版本内容不能被替换 | 重复登记同 (实验,版本) 返回 `409 RESULT_VERSION_EXISTS`，原内容原样保留；新版本独立登记 |
| 普通登记与预约核销产生的实验都可关联，历史实验可补录 | 结果只认 `experiments` 表中的实验编号；预约核销写入同一 `experiments` 表（见 4.4），故两类实验等价可关联，无时间先后限制 |
| 运营端以发布编号受理非空清单，第一次受理固定所列来源 | `result_packages.manifest_json/manifest_hash` 首次落库不可变；空/结构非法清单 400 |
| 清单可引用明确站点+实验+版本，也可引用已发布结果包 | `normalize_manifest` 支持 `type=result/package` 两类条目；引用未发布/不存在的包 422 明确报错 |
| 发布成功后凭编号获取各份结果内容及来源；同原始版本多路径只交付一份，仍可查包间引用 | 领取返回去重后的 `contents[]`（按 站/实验/版本 去重，每份含完整来源与校准号）；`/references` 给出闭包、包间边与去重来源 |
| 运营员按编号永久撤回某个包 | `withdraw` 置 WITHDRAWN 不删行，幂等；撤回后领取恒 UNAVAILABLE，清单仍可查 |
| 撤回包/原始版本/该版本校准都使依赖包停止交付，影响沿引用传递 | 求值展开引用闭包，撤回类问题（package/result/calibration withdrawn）任一出现即 UNAVAILABLE，三级链测试验证逐级传递 |
| 其它来源完整、仍有效的包照常交付 | 求值按包独立判定；演示与测试断言受影响包 UNAVAILABLE 的同时，独立有效包 DELIVERED |
| 发布和每次领取以本次办理期间确实同时有效的全套来源为依据 | 不缓存站端状态/内容；每次办理实时闭包求值，站端 `resolve_refs` 单一只读事务给同批快照；每次领取都重算 |
| 校准待确认或断联无法确认状态返回等待；有依赖撤回返回不可用；引用不存在明确报错 | 结论优先级 ERROR(422) > UNAVAILABLE > WAITING > DELIVERED；TransportError 统一归为 WAITING，绝不含糊为撤回/不存在 |
| 响应只给状态和原因 | 等待/不可用信封仅 `package_id/status/reason/problems/contents=[]`，失效期间不泄露内容 |
| 发布重试沿用原编号和清单；已发布/已撤回包仍可查原清单 | 同号同清单幂等重试；同号异清单 409；GET 包信息对 WITHDRAWN 同样返回固定清单 |
| 重试历史发布不能恢复已撤回结果或绕过领取校验 | 撤回为永久终态；发布重试对已撤回包直接 UNAVAILABLE，领取仍实时校验，无任何复活路径 |
| 仅依赖包涉及的站点 | 求值按引用闭包收集 station_id 分组，每站一次批量调用；测试停掉未涉及的 S3 不影响交付 |
| 各服务独立重启后仍按同一规则处理 | 状态全部落 SQLite/WAL；线程内重启夹具与真实子进程重启演示均验证撤回持久、清单固定、规则不变 |
| HTTP 接口、可复跑测试及运行说明 | 第 4.5 节接口与 curl/CLI、`tests/test_packages.py` 25 项、`demo/demo_packages.py` 19 项断言、本 README |

## 8. 实现假设与边界

- 服务仅记账与排时段，不直接控制电镜设备；预约/核销是联盟内小规模部署的业务台账，
  分钟为整数、时间为带时区整分钟；确认凭据以随机不透明令牌形式保存在各站 SQLite
  （与实验编号/订单号同库），生产部署应在反向代理/防火墙层限制 `/__fault/*` 与管理端口。
- 同一运营员进程内对同一订单串行推进（进程内锁）；本系统部署形态为**单运营员 + 多站服务**，
  站端与运营员均用 SQLite/WAL，适合演示与小规模联盟；状态转换全部先落库再发 HTTP，
  因此进程崩溃后用 `advance`/`advance-all` 即可收敛。
- 故障注入 `/__fault/*` 仅用于测试与演示，生产部署不应暴露（可在反向代理/防火墙层屏蔽）。
- 对账不跨库加锁、不做分布式事务：各参与方只读地报告本地 append-only 流水与因果安全位置，
  运营员据此形成快照。因此对账单是“某一时刻的一致切面”，而不是对全联盟写入的阻塞；
  覆盖之后继续发生的记录由下一张单连续纳入（`since_seq` = 上一张单的 `covered_seq`）。
- 对账启用前已有的账目通过首次打开新库时补录流水纳入（`seed`/历史实验/在途阶段/既有订单），
  首张单从 0 覆盖；不会生成“启用前对账单”，也不会因补录而改变任何账户余额。
- 链路“断联”在演示中用两种方式真实模拟：故障开关丢响应（连接被掐断）与进程停止/重启。
