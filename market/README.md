# 市集现金教学终端与会计台模拟

纯 Python 标准库实现，无外部依赖、无真实硬件。每台终端和会计台都是**独立进程、
独立 SQLite 文件**，进程间只用本机 HTTP + JSON 通信。

## 文件

| 文件 | 角色 |
|---|---|
| `common.py` | 面额定义、SQLite 连接、带储备约束的找零 DFS、HTTP 客户端、HMAC 令牌 |
| `terminal.py` | 现金教学终端（独立进程 + 独立 SQLite） |
| `accounting.py` | 会计台（独立进程 + 独立 SQLite） |
| `stall.py` | 市集摊位（独立进程 + 独立 SQLite）：商品/单价/库存、预留、凭据提货、停领、寄售批次、交换留件与凭据交付 |
| `counter.py` | 合单柜台（独立进程 + 独立 SQLite + 现金币匣）：跨摊下单、收款出票、停领退款 |
| `exchange.py` | 寄售物品交换撮合服务（独立进程 + 独立 SQLite）：报名、封盘撮合、确认、凭据签发与交付回报 |
| `demo.py` | 两台终端 + 一台会计台的完整场景编排，含 45 项断言 |
| `demo_orders.py` | 合单柜台 + 三摊位完整场景编排，含 74 项断言 |
| `demo_consignment.py` | 寄售批次/结款 + 多摊多终端场景编排，含 67 项断言 |
| `demo_exchange.py` | 寄售物品交换：多摊位报名/撮合/确认/交付场景编排，含 72 项断言 |
| `run/` | 运行时生成的 SQLite 与日志（每次演示自动清空重建） |

## 运行

```bash
python3 -I demo.py            # 终端 + 会计台原场景
python3 -I demo_orders.py     # 合单柜台 + 多摊位新业务
python3 -I demo_consignment.py # 寄售结款：多摊、多终端、断网与取消
python3 -I demo_exchange.py   # 寄售物品交换：报名、撮合、确认、断网领取
```

单独启动进程：

```bash
python3 -I accounting.py --port 8090 --db run/accounting.db
python3 -I terminal.py   --port 8091 --db run/t1.db
python3 -I terminal.py   --port 8092 --db run/t2.db
python3 -I counter.py    --port 8100 --db run/counter.db
python3 -I stall.py      --port 8101 --db run/s1.db
python3 -I stall.py      --port 8102 --db run/s2.db
python3 -I stall.py      --port 8103 --db run/s3.db
python3 -I exchange.py   --port 8110 --db run/exchange.db
```

## 关键规则的落地方式

### 1. 找零与退款：真实扣面额 + 最低储备，凑不出就不成交
- 每只币匣登记各整数面额（100/50/20/10/5/1）张数与每面额最低储备张数。
- `find_change` 只允许动用 `可用张数 - 储备张数`，DFS 精确凑额；无解返回 `None`，
  交易在写库前判定失败，**余额完全回滚**。
- 退款必须引用本台已存在收据；收据累计退款不得超过其实收金额；
  退款同样走找零求解器，必须真实扣减面额且不破储备。

### 2. 每日离线退款上限
- 会计台 `POST /caps/issue` 给每台终端签发当日上限，终端 `POST /caps/refresh` 拉取后
  存在本地 SQLite；断线期间仅凭本地已签上限受理退款，超额即拒。
- 所有报告先写本地 `outbox` 表再尝试发送；会计不可达时保留，进程重启后仍在，
  恢复后 `POST /sync/flush` 补报。重启后余额、回执、退款记录均可查（WAL 持久化）。

### 3. 币匣交接：封存 -> 在途 -> 确认，绝不双算
- 源台 `POST /handoffs/seal`：实物封存，活动位立即清空（之后收款一律拒绝），
  生成含交接编号、源/目标台、总金额、面额明细的 **HMAC-SHA256 令牌**。
- 目标台 `POST /handoffs/receive`：先验签，再本地签收；会计未确认前本地交接状态为
  `unknown`，会计账上不计入任何一台。
- 会计 `declare` 后把币匣置为 `in_transit` 并从源台余额移除；目标 `confirm` 后才置
  `active` 归属目标台。确认先于申报到达时返回 503，outbox 自动重试。
- 重复交割幂等；伪造令牌 403；源台再次封存已交出的匣被拒。
- 会计按封存明细维护 **content_hash**：同一实物换一个新编号登记直接 409 拦截。

### 4. 日结：上下界 + 锁定条件
`GET /settlements?terminal_id=T1&day=...` 返回：
- 已核对的实际交易（收据数、净销售、退款数与金额）；
- 在途实物清单（`in_transit_drawers`）与活动币匣；
- 尚未回报离线退款金额区间：下界 `0`，
  上界 `已发上限 - 已确认退款`；
- 只有终端 `POST /day/end` 且其本地当日**全部已受理回执都已回报**（集合与会计
  完全一致）才锁定；锁定失败自动回退为可受理状态。

### 5. 迟报归原班次
- 锁定后的重复回报按主键幂等忽略；真实新单会计标记 `is_late=1`，
  仍记入原终端原班次，不修改任何新台余额或交易数。
- 演示中 `POST /admin/recover-late` 从旧匣本地记录重放全部报告；
  `POST /admin/hold` 是故障注入开关，可滞留所有待发与新产生事件模拟持续断线。

## 演示覆盖的场景（节选断言）

- 找零 4 元在 1 元全额储备下无合法组合，付款与退款均不成交且余额回滚；
- 会计停机期间离线付款/退款、终端进程重启、恢复后补报，账实核对一致；
- 两台进程双向换匣（D101→T2、D202→T1），离线时交接状态 unknown、恢复后在途再确认；
- 迟到/重复交割不能让原台复用旧匣，同实物换号登记被哈希拦截；
- 回执未报齐拒绝锁定，报齐后锁定；晚到新单标记 late 归原班次，新台余额不变。

## 主要 HTTP 接口

终端：`/payments` `/refunds` `/handoffs/seal` `/handoffs/deliver`
`/handoffs/receive` `/day/open` `/day/end` `/sync/flush` `/caps/refresh`
`/state` `/receipts` `/receipts/{id}` `/handoffs` `/drawers`
`/admin/init` `/admin/hold` `/admin/recover-late`

会计台：`/caps/issue` `/caps/query` `/drawers/register`
`/reports/receipts` `/reports/refunds` `/handoffs/declare` `/handoffs/confirm`
`/settlements/lock` `GET /settlements` `GET /state`

## 合单柜台与摊位（合单提货业务）

每个摊位、合单柜台都是**独立进程、独立 SQLite**；柜台在会计台处按普通终端登记，
复用同一套币匣、找零、每日离线退款上限与对账机制。

### 下单：先拿齐所有摊位的库存保证，款收妥才出提货凭据
- 柜台 `POST /orders` 按订单号逐摊调用摊位 `POST /reservations`：先整单校验、
  全部满足才一次性冻结，缺货/摊位不可达即整单失败，已预留者同步释放；
  释放时若摊位断线则入柜台 outbox，恢复后 `POST /reservations/{oid}/release` 补送。
- 全部摊预留成功后才动现金：投入面额真实入匣，沿用 `find_change` 的最低找零储备
  DFS；凑不出则不成交并释放全部预留。扣款、写收据、出 HMAC 凭据、置 `paid`
  在同一 SQLite 事务内，**收款与出票各只生效一次**。
- 订单内容（商品、数量、投入面额）做 SHA-256 指纹：同号同内容重试继续原订单；
  同号改商品/数量/面额一律 409。超时或重启后凭订单号 `GET /orders/{id}` 查进度，
  已收款的续跑不会二次扣款。
- 摊位预留行快照**下单时单价**，事后改价不影响老订单；有在途预留时摊位拒绝改价。

### 提货与停领：以摊位实际先发生者为准
- 柜台为每摊签发含订单号、摊号、明细、金额的 **HMAC-SHA256 凭据**；摊位
  `POST /collect` 本地验签即可出货，柜台/会计断网也能现场提货，回报先进摊位
  outbox，恢复后 `POST /reports/collections` 补报。每摊一次交齐，重复提货幂等，
  重试/重启不重复出货，伪造令牌 403。
- 预留与现场散客出货共用同一份实物库存：可售量 = 实物 - 有效预留，
  `POST /walkin/sales` 不得侵占已留出的商品。
- 顾客在原收款柜台 `POST /orders/{id}/stop` 申请停领；某摊断线时柜台显示
  `stop_pending`（待确认）。摊位按**实际先发生的提货或停领**裁决：已提货则迟到的
  停领不覆盖，已停领则不能再提货。确认停领且未领的商品释放回摊位库存，并按原订单
  单价累计该单可退款金额。

### 退款：只在原柜台、按现有现金约束、可退多少先退多少
- 可退款 = 各摊已确认停领且未领行按原价之和；各摊独立确认，**已确认摊位可先退，
  不必等其他摊位**。
- `POST /orders/{id}/refunds` 与原 `POST /refunds` 收据入口都受该单可退余额约束；
  退款必须有活动币匣、在每日离线退款上限内、且 `find_change` 能在不破储备下凑出。
  本次付不出则一分不扣，可退未退金额保留，之后可再办。
- 柜台与摊位各有 outbox（`POST /sync/flush`），恢复通信后继续处理未结订单、
  补送释放/停领/提货/会计报告；进程重启后订单、凭据、挂账退款均持久可查。

合单柜台：`/orders` `GET /orders` `GET /orders/{id}` `/orders/{id}/stop`
`/orders/{id}/refunds` `/refunds` `/reports/collections` `/admin/init`
`/admin/stalls` `/admin/hold` `/day/open` `/caps/refresh` `/sync/flush` `/state`

摊位：`/reservations` `/reservations/{id}/release` `/collect`
`/orders/{id}/stop` `/walkin/sales` `/admin/init` `/admin/products`
`/admin/hold` `/sync/flush` `/state` `/products` `/orders` `GET /orders/{id}`

## 寄售结款（摊位批次台账 + 会计台 + 普通现金终端）

每摊仍是独立进程 + 独立 SQLite；会计台见到的寄售应收，只来自摊位**实际出货**的
事件回报；结款授权由会计占用寄售人可付余额，实际现金仍由普通终端的币匣支付。

### 1. 批次台账：寄售货与摊位自有货共用一份实物库存
- 摊位 `POST /admin/consign` 登记批次：`product_id` `consignor_id` `qty`
  `settle_unit`（每实际卖出一件应付给寄售人的整数元）。同一商品可有多批、多寄售人。
- 批次表不变量：`Σ(qty_in - qty_sold - qty_reclaimed - qty_exchanged) == products.stock`；
  商品初始库存自动登记为摊位自有批次 `consignor_id=STALL`（不产生货款）。
  `qty_exchanged` 记录经物品交换交付离摊的件数（不收货款、不计寄售应付）。
- 旧商品配置入口 `POST /admin/products` 在商品已有寄售批次时**只改名称与零售价**，
  不改实物与归属；无寄售批次时才按自有批次增减。
- 实际出货（`/walkin/sales` 与 `/collect`）按入库先后（同序按批次号）逐批消耗，
  返回 `batch_usage`；批次结款单价是登记时的快照，后续零售价变化不影响它。
- 预留只冻结可售量，不扣实物、不消耗批次、不产生寄售款；停领只释放预留，同样不产生。
- 寄售人携 `request_id` 领回本人指定批次尚未交货部分（`POST /admin/reclaim`），
  取别人批次 403，数量超未交货部分 409；领回后商品实物必须仍 ≥ 全部有效预留，否则 409；
  同号重试幂等、同号改内容 409。
- `GET /consignments[?consignor_id=]` 按寄售人给出各批入库/已售/领回/尚存/应付；
  `GET /reports/consign_sales/pending` 列出尚未报到会计的寄售出货事件。

### 2. 会计台计应付：事件幂等，重复/乱序/断线补报/重启都不多计不漏计
- 摊位每笔出货先写本地 `outbox`（`consign_sale_report`），再尝试
  `POST /reports/consign_sales`；会计以 `event_id+批次号` 为主键，重复补报 `applied=0`。
- 会计 `POST /consign/stalls/sync`（另有后台循环）拉取各摊 `GET /consignments`，
  存进快照；同时主动索取各摊 `pending` 的寄售出货事件补记，避免摊位回报丢失。
- `GET /consignments` 返回 `stalls[].sync_status`（`synced` / `unreachable` / `unknown`）
  与滞后说明，并给出 `finance`：`known_payable`（已知应付）、`paid`（已付）、
  `occupied`（已批准或取消待生效占用）、`available = known - paid - occupied`。

### 3. 结款：申请 -> 会计批准占用 -> 指定终端付款 / 取消
- 任意普通现金终端 `POST /consign/payouts/apply`（`request_id` `consignor_id`
  `amount`）：会计批准并把 `request_id` 绑定到申请终端，同时占用该人可付余额；
  同号同内容重试返回同一批准，同号改内容 409；余额不足 409，已占用部分不能被另一台再批。
- 终端把批准落到本地 SQLite，因此**批准后会计断线仍可** `POST /consign/payouts/{id}/pay`：
  沿用该台活动币匣、`find_change` 最低找零储备；凑不出则一分不付、授权与占用保留，
  可稍后再付或由会计取消。付款生成独立凭据 `PC{terminal}-{seq}`，记录实际付款日期与币匣，
  不占顾客每日退款额度、不计入顾客退款。
- 会计 `POST /consign/payouts/cancel`：把申请置 `cancel_pending`（**继续占用**）并请在
  指定终端作废；终端未生效前余额仍被占用，另一台不能领走。终端生效后授权永久失效，
  余额释放，可另台申请。
- 以实际先发生者为准：付款已完成则即使取消/回报迟到也算已付（`paid_first`）；
  取消先在指定终端生效则迟到的付款回报被拒（409）。会计停机期间终端的付款/取消结果
  留在 outbox，恢复后补报；后台循环也会重试未生效的取消。
- `GET /payouts?request_id=` 或 `GET /payouts?consignor_id=` 查申请、结果与当前金额视图；
  终端 `GET /consign/payouts[?consignor_id=]`、`GET /consign/payouts/{id}` 查本地授权与凭据。

摊位新增：`/admin/consign`（登记批次，另可给零售价）、`/admin/reclaim`、
`GET /consignments[?consignor_id=]`、`GET /reports/consign_sales/pending`；
会计新增：`/stalls/register` `/terminals/url` `/reports/consign_sales`
`/consign/stalls/sync` `/consign/payouts` `/consign/payouts/cancel`
`/consign/payouts/report` `/consign/payouts/cancel_result` `GET /consignments` `GET /payouts`；
终端新增：`/consign/payouts/apply` `POST /consign/payouts/{id}/pay`
`POST /consign/payouts/{id}/cancel` `GET /consign/payouts[/{id}]`。

## 寄售物品交换（撮合服务 + 摊位留件 + 凭据交付）

`exchange.py` 是独立进程、独立 SQLite 的**撮合服务**；实物始终留在原摊位保管和
发放，摊位只认撮合服务签发的 HMAC 领取凭据。一轮交换：报名 → 封盘撮合 → 确认 →
交付。交换全程不收款，不产生寄售应付或消费者退款。

### 1. 报名：先留住实物，结果不明可查回
- `POST /rounds` 开一轮（`round_id`、`max_residents`，默认最多 12 位居民；同号同
  内容重试幂等，同号改内容 409）。
- `POST /rounds/{rid}/entries` 报名：`entry_id`（报名号）、`resident_id`、
  `stall_id`、`batch_id`、`wishlist`（愿收的其他报名号）。每个报名号指向本人
  寄售批次中的**一件**实物；每人至多两件备选；同号重试返回原结果。
- 报名成功的前提：摊位 `POST /exchange/holds` 当场留住该件——批次须为本人寄售、
  批次可留件数 ≥1，且留住后 `实物 - 在留交换件 ≥ 有效预留`（普通库存仍足以兑现
  已有预留）。摊位当场拒绝（403 别人批次 / 409 件数不足）则报名不成立，但落库
  为 `invalid` 可查回原因。
- 摊位不可达时报名处于 `hold_status=unknown`：`GET /entries/{id}` 可查回，
  `POST /entries/{id}/sync` 立即重试，后台循环也会重试；**封盘前必须全部查清**，
  否则 `POST /rounds/{rid}/close` 返回 409 并列出未查清的报名号。
- 封盘前可 `POST /entries/{id}/wishlist` 修改愿收清单、`POST /entries/{id}/withdraw`
  撤回（撤回即释放留件）。愿收清单不能含本人报名号；指向尚未存在的报名号先放行，
  撮合时只认有效报名。
- 已留作交换的件数**不可**用于散客购买（`/walkin/sales` 409）、合单预留
  （`/reservations` 409）与提货，也不可经原领回入口取出（`/admin/reclaim` 按
  `未交货 - 在留交换` 计可领回量）；其他货照常出货，批次消耗仍按入库先后，
  只消耗各批次可用于普通销售的部分（自动跳过在留件）。

### 2. 撮合：最多人数优先，人数相同取字典序最小
- 封盘后用有效报名（`active` 且已留住）组成互不重叠的两人互换或三人首尾相接；
  每位居民至多参与一组、只交出一件备选；每人收到的报名号必须在其交出物品的
  愿收清单内。
- 目标：参加的居民人数最多。人数相同时，把方案列为按居民编号排序的
  `（居民编号、交出报名号、收到报名号）` 列表，取字典序最小者（演示中 R07/R08
  竞争茶具、R10/R11 竞争果酱，均按此裁定）。
- 撮合结果写入 `groups`（待确认），重复封盘幂等返回原结果。

### 3. 确认：全员确认才成交；拒绝则作废重配
- 居民 `GET /rounds/{rid}/residents/{me}` 查询自己拟交/拟收的物品（含商品、批次、
  摊位、对方居民），然后 `POST /groups/{gid}/decide`（`decision: confirm/reject`）。
  决定一旦作出即锁定，同决定重试幂等。
- 一组**全员确认**才成交：固定每件物品的领取人与原摊位，签发 HMAC 领取凭据
  （`vouchers`，居民视图可见）；成员未用的备选立即释放回普通寄售库存。
- 有人拒绝：该组作废，拒绝者退出本轮（其全部报名释放），其他成员的交出报名与
  原来没匹配上的居民重新参与撮合；其他仍待确认的组及已成交的组保持原样，
  **作废安排上的确认不转入新安排**（须对新组重新确认）。
- 一轮没有待确认的组、余下也配不出新组时结束（`finished`）：落选物品的留件
  全部释放回原批次普通寄售库存。

### 4. 交付：凭据断网可领，每件只发一次
- 居民持凭据到**原摊位** `POST /exchange/deliver`（字段即凭据内容 + `token`）：
  摊位本地 HMAC 验签即可交付，**撮合服务断网也能领**；摊位尚未收到成交通知时
  凭据同样有效（交付后通知补送到达按同内容幂等收下）。
- 每件物品只发给凭据指定的居民一次：重复领取幂等返回原结果不重复出货；伪造
  凭据 403；实物已释放（旧安排/落选）409；实物已另行配给其他领取人/安排 409。
- 交付只记 `qty_exchanged` 与 `exchange_deliveries` 事件，**不产生寄售应付**；
  交付回报先入摊位 outbox，恢复后 `POST /reports/exchange_delivery` 补报，
  事件号幂等（`applied=0` 表示重复）。部分成员晚来、摊位重启、回报迟到都不
  影响其他人已成交的领取权。
- 查询四状态区分：摊位 `GET /exchange/holds`（`held` 仍在保管 / `won` 已成交
  待领 / `delivered` 已交付 / `released` 已释放），撮合服务条目镜像同一状态。

### 调用顺序速查（演示同款）

```bash
# 启动（另起会计台/柜台/三摊位，略）后：
python3 -I exchange.py --port 8110 --db run/exchange.db
curl -XPOST :8110/admin/init -d '{"service_id":"X1","stalls":[
  {"stall_id":"S1","base_url":"http://127.0.0.1:8101"}, ...]}'
# 各摊位 /admin/init 带上 "exchange_url":"http://127.0.0.1:8110"

curl -XPOST :8110/rounds -d '{"round_id":"RD1","max_residents":12}'
curl -XPOST :8110/rounds/RD1/entries -d '{"entry_id":"E01","resident_id":"R01",
  "stall_id":"S1","batch_id":"BS1-0002","wishlist":["E03"]}'   # 报名（留住实物）
curl -XPOST :8110/entries/E03/wishlist -d '{"wishlist":["E01"]}' # 封盘前改愿收
curl -XPOST :8110/entries/E24/withdraw                          # 封盘前撤回
curl -XPOST :8110/entries/E05/sync                              # 查清在办报名
curl -XPOST :8110/rounds/RD1/close                              # 封盘并撮合
curl :8110/rounds/RD1/residents/R03                             # 居民查拟交/拟收
curl -XPOST :8110/groups/RD1-G02/decide -d '{"resident_id":"R03","decision":"confirm"}'
# 成交后居民视图里取 vouchers[].token，到原摊位：
curl -XPOST :8102/exchange/deliver -d '{"round_id":"RD1","group_id":"RD1-G02",
  "entry_id":"E07","recipient_id":"R05","stall_id":"S2",
  "batch_id":"BS2-0002","product_id":"bread","token":"<凭据token>"}'
```

撮合服务：`/admin/init` `/admin/stalls` `/admin/hold` `/rounds`
`GET /rounds` `GET /rounds/{id}` `/rounds/{id}/entries` `/rounds/{id}/close`
`GET /rounds/{id}/entries[?resident_id=]` `GET /rounds/{id}/residents/{who}`
`/entries/{id}/wishlist` `/entries/{id}/withdraw` `/entries/{id}/sync`
`GET /entries/{id}` `/groups/{id}/decide` `GET /groups/{id}` `GET /vouchers/{id}`
`/reports/exchange_delivery` `/sync/flush` `GET /state`

摊位新增：`/exchange/holds`（报名留件）、`GET /exchange/holds[/{id}]`、
`/exchange/holds/{id}/release`、`/exchange/holds/{id}/won`、`/exchange/deliver`、
`GET /exchange/deliveries`；`/admin/init` 增收 `exchange_url`。
