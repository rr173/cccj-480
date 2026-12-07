# 市集现金教学终端与会计台模拟

纯 Python 标准库实现，无外部依赖、无真实硬件。每台终端和会计台都是**独立进程、
独立 SQLite 文件**，进程间只用本机 HTTP + JSON 通信。

## 文件

| 文件 | 角色 |
|---|---|
| `common.py` | 面额定义、SQLite 连接、带储备约束的找零 DFS、HTTP 客户端、HMAC 令牌 |
| `terminal.py` | 现金教学终端（独立进程 + 独立 SQLite） |
| `accounting.py` | 会计台（独立进程 + 独立 SQLite） |
| `stall.py` | 市集摊位（独立进程 + 独立 SQLite）：商品/单价/库存、预留、凭据提货、停领 |
| `counter.py` | 合单柜台（独立进程 + 独立 SQLite + 现金币匣）：跨摊下单、收款出票、停领退款 |
| `demo.py` | 两台终端 + 一台会计台的完整场景编排，含 45 项断言 |
| `demo_orders.py` | 合单柜台 + 三摊位完整场景编排，含 74 项断言 |
| `run/` | 运行时生成的 SQLite 与日志（每次演示自动清空重建） |

## 运行

```bash
python3 -I demo.py            # 终端 + 会计台原场景
python3 -I demo_orders.py     # 合单柜台 + 多摊位新业务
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
