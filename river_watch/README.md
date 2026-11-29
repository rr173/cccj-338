# 巡河采样检验服务（river_watch）

Python + FastAPI + SQLite 服务，记录**现场采样、实验室混样/复验**，按河段在
每个采样轮次输出独立的**超标 / 达标 / 待定**结论；并在同一服务内提供
**应急取水额度分配**：值班员按供水优先顺序把本期安全水量分给多个取水申请、
按实际领水核销，实验室改判时重新分配尚未领取的部分；以及**输水费用结算**：
把已有领取回执按实际水路导入为费用（每条经过边一条），支持费用争议处理、
合开汇款指令与单位结算资金管理。不连接任何检测设备与支付通道，
所有结果与资金变动均由人工登记。

## 业务规则与实现位置

| 规则 | 实现 |
| --- | --- |
| 河段 → 轮次 → 多个指定采样点，各点都须出最终结论 | `points` 表；结论重算 `app/engine.py` |
| 每点一瓶**当前原样**，含有限份等量分装 | `samples`（部分唯一索引保证同点仅一份当前原样） |
| 一批混样最多 4 份、同一点只占 1 份；个测=单份检验 | `POST /rounds/{id}/test-batches`，校验在 `main.py`/`schemas.py` |
| 检验开始即**冻结**样本并扣 1 份分装；无效结果也不退 | 创建批时事务内 `used_aliquots + 1`，条件 UPDATE 防超用 |
| 只有合格的当前样本可发起新检验 | 建批时校验 `is_current=1 AND qualified=1` |
| 合格阴性混测证明各份原样阴性 | 引擎把阴性批的每个成员记入 `negative_support_batches` |
| 阳性混测只证明组内至少一份阳性，不落到具体点 | 阳性混测不产生点结论，仅参与扣除推导 |
| 无效结果无证据 | 引擎只接受 `negative/positive` 的完成批 |
| 扣除有有效阴性支持的点，剩唯一点 → 推导阳性（随依赖复核） | `engine.compute_round_state` 不动点迭代，支持多批级联 |
| 阴性支持只来自有效个测/阴性混测，不从推导阳性反推 | 推导只读 `neg_support`，方向单向 |
| 同份样本直接阳性 + 有效阴性 → 待复核，其阴性不参与推导 | 结论 `conflict`；`_clean_negatives()` 排除冲突点 |
| 撤回误判 / 保管链失效 → 无其他证据的结论撤回 | 结论全部由当前证据重算，不持久化，失效即消失 |
| 原样失效使使用它的整批结果无效 | 引擎按有效样本集合过滤批次，`void_batches` 可见 |
| 补采是新原样，旧推导不延续 | 新样本 id 不同，旧批证据不会匹配到新当前原样 |
| 补采区分已申请（applied）/ 已接收（received） | `resample_requests` 两态 |
| 耗尽且不可判定才须补采 | 申请接口校验 `exhausted`/`unavailable` |
| 任一有效阳性 → 超标；全部有效阴性 → 达标；否则待定 | 引擎汇总 `reach_verdict` |
| 发布保存证据版本快照；后来失效的公告被标明 | `publications` + 每次证据变更自动置 `superseded` |

### 点结论枚举

- `negative` 有效阴性（有效个测或阴性混测支持）
- `positive` 有效直接阳性（阳性个测/复验）
- `derived_positive` 扣除推导阳性，`needs_review=true`，证据依赖随响应返回
- `conflict` 同份样本直接阳性与有效阴性并存，待复核
- `unknown` 证据不足；分装耗尽时 `exhausted=true`，须补采
- `unavailable` 无合格当前原样（保管链失效/尚未采样），须补采

## 运行

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt

uvicorn app.main:app --reload          # 默认库 data/river_watch.db
# 自定义库路径：
RIVER_WATCH_DB=/path/to.db uvicorn app.main:app
```

- 交互文档：http://127.0.0.1:8000/docs
- 健康检查：`GET /health`

## 测试

```bash
pytest -q                          # 69 个场景，覆盖采样检验、应急取水、输水费用结算与装桶召回全链路
python scripts/smoke.py            # 对运行中的服务做采样检验端到端冒烟
python scripts/smoke_water.py      # 对运行中的服务做应急取水端到端冒烟
python scripts/smoke_settlement.py # 对运行中的服务做输水费用结算端到端冒烟
python scripts/smoke_packing.py    # 对运行中的服务做装桶批次召回端到端冒烟
```

## API 一览

| 方法 & 路径 | 说明 |
| --- | --- |
| `POST /reaches` | 建河段 |
| `GET /reaches` | 河段列表 |
| `POST /reaches/{reach_id}/rounds` | 建采样轮次 |
| `POST /rounds/{round_id}/points` | 指定采样点 |
| `POST /points/{point_id}/samples` | 交来一瓶原样（带分装份数） |
| `POST /rounds/{round_id}/test-batches` | 发起检验并冻结扣分装（individual/composite/recheck） |
| `POST /test-batches/{id}/result` | 登记 negative/positive/invalid |
| `POST /test-batches/{id}/withdraw` | 撤回误判 |
| `POST /samples/{id}/chain-invalid` | 宣布保管链失效（整批连带无效） |
| `POST /points/{id}/resample-requests` | 发起补采（applied） |
| `POST /resample-requests/{id}/receive` | 接收补采，生成新当前原样（received） |
| `GET /rounds/{id}/verdict` | 轮次/河段结论与各点证据明细 |
| `GET /points/{id}/verdict` | 单点结论 |
| `POST /rounds/{id}/publications` | 发布公告（快照 + 证据版本） |
| `GET /rounds/{id}/publications` | 公告列表（含 `superseded` 失效标注） |
| `GET /rounds/{id}/evidence-log` | 证据版本流水 |

## 应急取水额度分配

### 业务规则与实现位置

| 规则 | 实现 |
| --- | --- |
| 供水期 = 已有河段组成的有向无环输水网（DAG）+ 各边本期整数水量上限 + 供水点本期整数水量 + 取水申请（目的河段/需求/优先级） | `period_*`、`supply_points`、`withdrawal_requests` 表；建边即 Kahn 校验 DAG |
| 水量统一单位、全部非负整数；优先级小值优先，同级按申请创建顺序 | Pydantic `ge=0/gt=0`；分配按 `priority, id` 排序 |
| 参与输水的河段绑定一个已有采样轮次，**仅达标（compliant）**允许新增用水经过或从该河段供水；待定/超标均不允许 | `water.compliance_snapshot` 复用 `engine.compute_round_state`；非达标边/供水点不进网络 |
| 首次分配后网、边容量、供水点、轮次绑定**冻结**；供水总量与申请需求/优先级仍可调整，但总量不得低于已实际消耗 | `assert_editable`；调整接口比对回执累计消耗 |
| 一次分配给出各申请本期**可领总额度**，已领取是不可撤回的下限；按申请顺序依次使额度尽可能大，后者不能靠削减前者换更多 | `allocation.allocate`：逐申请最大流 + 锁死汇边反向残量（字典序最大） |
| 允许跨供水点、跨路径拆水；已领水按原实际来源/路径扣除，重分配不改写来源、不退回、不重复使用 | 回执不可变；剩余容量 = 本期量 − 全部回执累计 |
| 领取可多次部分进行；回执记录本次实际供水点、路径、整数水量且合计等于领取量 | `draw_flow_paths`/`draw_flow_path_edges` + DAG 流量分解 |
| 已发放且未暂停的各申请剩余额度须**同时可兑现**，不能只看本次有路就占用别人的供水/通道 | `allocation.plan_receipt`：本次领取 + 全部剩余额度同网最大流校验 |
| 同一分配下先领哪个申请，都不减少其他申请尚可兑现的额度 | 全局可兑现性 + 回执按实累计扣减 |
| 供水/需求调整或检验操作改变绑定河段达标资格 → 未领取部分**立即暂停**；恢复达标也须重新分配后才能继续领 | 调整接口与检验接口（结果登记/撤回/保管链失效/补采接收/加点）调用暂停钩子 |
| 重新分配替换旧版未领承诺（superseded），保留全部已领事实；旧版本的新领取拒绝 | `allocations.status`；领取只认当前 active 版本 |
| 领取幂等：同键重试返回原成功回执（即使其后已重新分配），同键不同内容报 409 | `draw_receipts` 唯一幂等键 + 内容比对 |
| 并发的领取、改判、调整、重新分配不得超用、重复核销或混用版本 | 进程内写锁 + `BEGIN IMMEDIATE` 串行化；额度/容量条件在事务内重算 |
| 查询区分需求、已领取、尚可领取、缺额，并给出供水与边容量核对依据 | `GET .../utilization`、`GET .../allocations/{id}` |
| 不要求唯一的最优输水路线 | 最大流给出可行整数流，分解出的路径仅为本次实际采用方案 |

### 应急取水 API 一览

| 方法 & 路径 | 说明 |
| --- | --- |
| `POST /supply-periods` | 建供水期 |
| `GET /supply-periods` / `GET /supply-periods/{id}` | 列表 / 详情（含网、供水点、申请、各版本状态） |
| `POST /supply-periods/{id}/reach-bindings` | 绑定参与输水的河段与采样轮次（首次分配前） |
| `POST /supply-periods/{id}/edges` | 加有向输水边及本期容量（DAG 校验，首次分配前） |
| `POST /supply-periods/{id}/supply-points` | 建供水点（本期水量，首次分配前） |
| `POST /supply-periods/{id}/requests` | 建取水申请（开始分配后仍可新增，下次分配生效） |
| `PATCH /supply-periods/{id}/supply-points/{point_id}` | 调整供水总量（不得低于已消耗，触发暂停） |
| `PATCH /supply-periods/{id}/requests/{request_id}` | 调整申请需求/优先级（需求不得低于已领，触发暂停） |
| `POST /supply-periods/{id}/allocations` | 分配/重新分配，产生新版本并替换旧版未领承诺 |
| `POST /supply-periods/{id}/draws` | 领取（请求头 `Idempotency-Key` 必填；可带 `allocation_id`） |
| `GET /supply-periods/{id}/allocations/current` | 最新版本（含 active/suspended/superseded 状态） |
| `GET /supply-periods/{id}/allocations/{alloc_id}` | 指定版本的额度、已领、尚可领、缺额与容量核对 |
| `GET /supply-periods/{id}/utilization` | 按申请的需求/已领/尚可领/缺额 + 供水点与边的用量/剩余 |
| `GET /supply-periods/{id}/safety` | 各绑定河段当前达标资格快照 |
| `GET /supply-periods/{id}/receipts` | 领取回执（实际供水点、路径、水量，可按申请过滤） |

### 典型时序

```bash
# 1. 用既有接口准备若干"达标"河段（建河段→轮次→点→采样→个测阴性）
# 2. 建供水期、绑定河段轮次、加边、供水点、取水申请
curl -X POST $B/supply-periods/1/allocations          # 首次分配（此后网络冻结）
curl -X POST $B/supply-periods/1/draws \
     -H 'Idempotency-Key: draw-001' -H 'Content-Type: application/json' \
     -d '{"request_id": 10, "amount": 3}'             # 部分领取，回执含实际路径
# 3. 实验室改判 / 调整供水或需求 → 当前版本自动 suspended
curl -X POST $B/supply-periods/1/allocations          # 重新分配：已领保留，未领重算
```

## 输水费用结算

应急供水的输水边由不同单位运营。本模块把**已有领取回执**按实际水路导入为
费用，支持费用争议处理、按单位对合开**汇款指令**，并管理各单位的**结算资金**
（入金、在途占用、到账确认）。所有金额按同一最小货币单位记账（非负整数），
实际汇款在外部完成，服务只记账与核对。

### 业务规则与实现位置

| 规则 | 实现 |
| --- | --- |
| 值班员选定已有领取回执，为取水申请指定付款单位，为经过的每条边指定收款单位与每单位水量非负整数费率；收、付款单位须不同 | `POST /settlement/charge-imports`；校验在 `app/settlement.py: import_charges` |
| 每条实际水路上每条经过的边各产生一条费用，金额 = 该路实领量 × 费率 | 费用由 `draw_flow_paths` × `draw_flow_path_edges` 展开生成 |
| 一条费用只入账一次；重复导入同内容核对原费用，改费率等异内容拒绝覆盖 | `charge_imports.receipt_id` 唯一 + 导入内容指纹比对；`water_charges UNIQUE(path_id, edge_id)` |
| 费用的原费率/原金额/原单位不可变；争议处理只改"现认定"字段 | `water_charges` 原值列与 `cur_*` 认定列分离 |
| 提出争议即暂停该费用的新汇款；在途指令不受影响 | `water_charges.status='disputed'`；指令登记时校验 |
| 处理争议：确认原费用 / 改金额（含归零）/ 改为另一组收付款单位，并记录处理原因 | `charge_disputes`（open→resolved，同费用同时最多一个未决，部分唯一索引保证） |
| 每条费用按两单位之间的方向核对：现认定应付、实际到账净额、在途、待结 | `settlement._pair_balance` 实时推导，不落地冗余余额 |
| 多付部分由原收款单位退回（反向指令）；欠付部分由认定的付款单位补足 | 待结 = 认定应付 − 到账净额：正可付、负可退，方向由符号决定 |
| 责任改给另一单位时，原单位之间的退款与新单位之间的应付分别结算；一条费用的余额不抵销另一条费用 | 认定应付只属于当前认定对；旧对到账净额全部转为应退；每条费用独立核算 |
| 单位登记追加已缴存结算资金；外部入金与到账确认的流水号全局唯一 | `settlement_deposits` + `settlement_external_refs` 统一登记表 |
| 同一付款方/收款方选取若干费用及各自部分金额合开一张汇款指令；登记即在途、固定双方与各项金额、占用付款方可用资金 | `remittance_orders` + `remittance_order_lines`；可用资金 = 入金 + 已确认流入 − 已确认流出 − 在途流出 |
| 新指令须同时满足：付款方可用资金充足；每条费用金额不超过扣除同方向在途后的待结缺额 | 指令登记事务内逐项校验（`register_order`） |
| 同一费用在同一对单位间只能有一个方向的在途汇款 | 登记时校验反向在途为 0 |
| 凭外部流水号确认整张到账 → 所占金额成为收款方可用资金；确认未付款 → 释放回付款方；两种确认均为终态 | `remittance_orders.status: in_flight→received/unpaid`，终态不可再变 |
| 争议和责任更正可以在指令在途时发生，后到确认仍按原指令结算 | 指令行固定费用与金额、指令固定双方；确认只改指令状态 |
| 按费用和单位对查询应付/到账/在途/待结，可核对到原水路、争议及汇款记录；按单位查可用资金与在途占用 | `GET /settlement/charges/{id}`、`GET /settlement/pairs/{ux}/{uy}`、`GET /settlement/units/{id}` |
| 变动请求可用请求键安全重试，异内容同键冲突 | 请求头 `Idempotency-Key` 必填；`settlement_requests` 全局唯一键 + 内容指纹 |
| 并发的更正、登记和确认按一致次序生效；费用与资金占用随整张指令一起生效或一起失败 | 进程内写锁 + `BEGIN IMMEDIATE` 串行化；整单校验与写入同事务 |

### 输水费用结算 API 一览

| 方法 & 路径 | 说明 |
| --- | --- |
| `POST /settlement/units` | 登记结算单位（须带 `Idempotency-Key`，下同） |
| `GET /settlement/units` / `GET /settlement/units/{id}` | 单位列表 / 单位资金（可用、在途占用、入金/已收/已付累计） |
| `POST /settlement/deposits` | 登记追加已缴存资金（`external_ref` 全局唯一） |
| `GET /settlement/deposits` | 入金记录（可按 `unit_id` 过滤） |
| `POST /settlement/charge-imports` | 把已有回执导入为费用（回执只入账一次） |
| `GET /settlement/charge-imports/{id}` | 导入批详情（含全部费用） |
| `GET /settlement/charges` | 费用列表（按回执/供水期/现认定单位/状态过滤，含认定方向核对数） |
| `GET /settlement/charges/{id}` | 费用详情：原水路、现认定、各单位对方向核对、争议与汇款记录 |
| `GET /settlement/pairs/{ux}/{uy}` | 按单位对汇总每条费用的应付/到账/在途/待结与合计 |
| `POST /settlement/charges/{id}/disputes` | 提出争议（暂停该费用新汇款） |
| `POST /settlement/disputes/{id}/resolve` | 处理争议：确认 / 改金额（含归零）/ 改单位组 + 处理原因 |
| `POST /settlement/orders` | 合开汇款指令（同付款方收款方、若干费用部分金额；登记即在途并占用资金） |
| `GET /settlement/orders` / `GET /settlement/orders/{id}` | 指令列表（按单位/状态过滤）/ 详情 |
| `POST /settlement/orders/{id}/confirm-received` | 凭外部流水号确认整张到账（终态） |
| `POST /settlement/orders/{id}/confirm-unpaid` | 确认未付款（终态，释放占用） |

### 典型时序

```bash
# 前提：已有领取回执（POST /supply-periods/{id}/draws 产生）
curl -X POST $B/settlement/units -H "$K" -d '{"code":"PAYER","name":"取水付款单位"}'
curl -X POST $B/settlement/units -H "$K" -d '{"code":"EDGE-1","name":"边一运营单位"}'
curl -X POST $B/settlement/deposits -H "$K" \
     -d '{"unit_id":1,"amount":1000,"external_ref":"BANK-DEP-1"}'   # 付款方入金
# 导入回执：每条经过边指定收款单位与费率 → 每条水路×每条边各一条费用
curl -X POST $B/settlement/charge-imports -H "$K" \
     -d '{"receipt_id":1,"payer_unit_id":1,
          "edge_rates":[{"edge_id":5,"payee_unit_id":2,"rate":2}]}'
# 合开汇款指令（在途占用）→ 外部汇款 → 凭流水号确认到账
curl -X POST $B/settlement/orders -H "$K" \
     -d '{"payer_unit_id":1,"payee_unit_id":2,"lines":[{"charge_id":1,"amount":12}]}'
curl -X POST $B/settlement/orders/1/confirm-received -H "$K" \
     -d '{"external_ref":"BANK-TX-1"}'
# 争议与处理：暂停新汇款 → 改金额/改单位 → 多退少补分别结算
curl -X POST $B/settlement/charges/1/disputes -H "$K" -d '{"reason":"费率复核"}'
curl -X POST $B/settlement/disputes/1/resolve -H "$K" \
     -d '{"reason":"复核后改额","new_amount":5}'
# 核对：费用方向明细 / 单位对汇总 / 单位资金
curl $B/settlement/charges/1
curl $B/settlement/pairs/1/2
curl $B/settlement/units/1
```

（`$K` 代表请求头 `-H 'Idempotency-Key: <唯一键>'`，所有结算变动接口必填。）

## 装桶批次与召回

应急供水领取后装桶，经多个中转仓送达安置点。仓库平时只记调拨桶数，同仓
同规格密封桶不按批次分垛，也没有逐桶出库记录，但盘点时可以读取桶上的
批次标签。本模块记录装桶入库、仓间调拨与安置点签收，**以装桶批次为单位
召回**：给出每个仓、每张已签收单"可能含有该批桶数"的最小/最大值，据此
封存仓库、生成待通知清单，并支持补登盘点后立即重判。

### 业务规则与实现位置

| 规则 | 实现 |
| --- | --- |
| 每个仓配计划统一每桶水量；入库装桶批次关联一张已有实领回执，登记入库仓与桶数 | `packing_plans`、`bucket_batches`；`packing.create_intake` |
| 同一回执可分次装桶；同一计划内全部装桶批次的累计用水量不得超过该回执实领量 | `create_intake` 按 `桶数 × 每桶水量` 累计校验 |
| 仓间调拨登记起讫仓与桶数；安置点签收登记发出仓、安置点与桶数 | `warehouse_transfers`、`shelter_deliveries`（先 `pending`） |
| 服务只受理双方已确认的调拨、已签收的交付；受理时一起记扣库与入仓/签收 | `accept_transfer`、`sign_delivery` |
| 仓内实存不足时拒绝受理 | 受理事务内按已受理记账累计实存校验 |
| 同一单据重送返回原记录，内容不同则拒绝 | `packing_requests` 幂等键 + 规范化内容比对 |
| 以服务记账顺序为准，旧记录保留 | 受理事实追加 `plan_events`（自增 id 即顺序）；事实表只追加不改写 |
| 本流程只涉及整桶移动，无开桶、损耗或退库 | 每个批次计划内守恒：入库 = 各仓库存 + 已签收 |
| 召回以装桶批次为单位；给出每仓当前可能含该批桶数的最小/最大值 | `bucket_flow` 时间展开库存网络，目标弧二分求界 |
| 范围涵盖所有符合截至当前所知事实的实际分桶方式；同一桶分流只去一处，汇合只计一次 | 整数单位流：一条前向路径，逐仓库存受总账上界约束 |
| 任一已召回批次在某仓的上限大于零，该仓即停止一切出库 | `packing._sealed_ids`；受理出库时事务内重算，不复用过期放行 |
| 上限大于零的签收单进入待通知清单；可登记安置点已确认收到通知 | `recall_notices`（`confirmed_at`） |
| 清单区分仍待通知、已确认、后来证实无需通知；确认记录在无需通知时也保留 | `notice.status` 由 `confirmed_at`/`not_required_at` 推导，二者可并存 |
| 值班员可补登某次入库/调拨/签收记账后当时相关仓的完整盘点（各批桶数） | `inventory_counts` 锚定 `after_event_id`，逐仓逐批 |
| 盘点可晚于后续调拨/签收录入，但必须与全部已有记录相容 | 按锚定层参与推演，而不是按录入时刻重排 |
| 不能给出任何相容分桶方式时拒收盘点，处置清单和库存不变 | 采纳前在事务内校验；不符即回滚 |
| 采纳盘点后立即重新判断封存和通知；历史签收事实保持原样 | `_refresh` 重算，`shelter_deliveries` 不改写 |
| 并发的召回、盘点、出库有一致的生效次序 | 进程内写锁 + `BEGIN IMMEDIATE` 串行化，写后统一重算 |

### 装桶召回 API 一览

| 方法 & 路径 | 说明 |
| --- | --- |
| `POST /packing-plans` | 建仓配计划（统一每桶水量） |
| `GET /packing-plans` / `GET /packing-plans/{id}` | 列表 / 详情（仓库、安置点、批次、调拨、签收、记账、库存、召回） |
| `POST /packing-plans/{id}/warehouses` | 建仓库 |
| `POST /packing-plans/{id}/shelters` | 建安置点 |
| `POST /packing-plans/{id}/intakes` | 装桶入库（关联实领回执，累计用水不得超领） |
| `GET /packing-plans/{id}/batches` | 装桶批次列表 |
| `POST /packing-plans/{id}/transfers` | 登记仓间调拨（草稿） |
| `POST /packing-plans/{id}/transfers/{tid}/accept` | 双方确认受理（扣库入仓；封存仓或库存不足拒绝） |
| `POST /packing-plans/{id}/deliveries` | 登记安置点交付（草稿） |
| `POST /packing-plans/{id}/deliveries/{did}/sign` | 安置点签收受理（扣库；封存仓或库存不足拒绝） |
| `POST /packing-plans/{id}/recalls` | 召回某装桶批次，立即重算封存仓与待通知 |
| `GET /packing-plans/{id}/recalls` | 召回列表（含各仓可能桶数区间） |
| `POST /packing-plans/{id}/inventory-counts` | 补登盘点（锚定某笔记账之后；不相容拒收） |
| `GET /packing-plans/{id}/inventory-counts` | 盘点记录 |
| `GET /packing-plans/{id}/recall-disposal` | 召回处置：封存仓、签收单通知状态（待通知/已确认/无需通知） |
| `POST /packing-plans/{id}/recall-notices/{nid}/confirm` | 登记安置点已确认收到通知 |

### 典型时序

```bash
# 前提：已有领取回执（POST /supply-periods/{id}/draws 产生，实领 100）
curl -X POST $B/packing-plans -H "$K" \
     -d '{"code":"PK1","name":"中转","litres_per_bucket":10}'
curl -X POST $B/packing-plans/1/warehouses -H "$K" -d '{"code":"W1","name":"仓一"}'
curl -X POST $B/packing-plans/1/warehouses -H "$K" -d '{"code":"W2","name":"仓二"}'
curl -X POST $B/packing-plans/1/shelters   -H "$K" -d '{"code":"SH","name":"安置点"}'
# 装桶入库：同一回执分两批，共 10 桶 × 10 = 100，恰好用满实领
curl -X POST $B/packing-plans/1/intakes -H "$K" \
     -d '{"code":"B1","receipt_id":1,"warehouse_id":1,"buckets":5}'
curl -X POST $B/packing-plans/1/intakes -H "$K" \
     -d '{"code":"B2","receipt_id":1,"warehouse_id":1,"buckets":5}'
# 调拨登记后受理（扣库入仓）；交付签收（扣库）
curl -X POST $B/packing-plans/1/transfers -H "$K" \
     -d '{"code":"T1","from_warehouse_id":1,"to_warehouse_id":2,"buckets":4}'
curl -X POST $B/packing-plans/1/transfers/1/accept -H "$K"
curl -X POST $B/packing-plans/1/deliveries -H "$K" \
     -d '{"code":"D1","warehouse_id":1,"shelter_id":1,"buckets":2}'
curl -X POST $B/packing-plans/1/deliveries/1/sign -H "$K"
# 召回 B1 → 每仓可能桶数区间；上限>0 的仓封存、签收单待通知
curl -X POST $B/packing-plans/1/recalls -H "$K" \
     -d '{"batch_id":1,"reason":"质量复核"}'
curl $B/packing-plans/1/recall-disposal
# 补登盘点（锚定签收那笔记账，ev 为 plan_events.id）→ 立即重判封存与通知
curl -X POST $B/packing-plans/1/inventory-counts -H "$K" \
     -d '{"after_event_id":4,"counted_at":"2026-11-29T13:00:00Z",
          "lines":[{"warehouse_id":1,"batch_id":1,"buckets":4},
                   {"warehouse_id":1,"batch_id":2,"buckets":0},
                   {"warehouse_id":2,"batch_id":1,"buckets":1},
                   {"warehouse_id":2,"batch_id":2,"buckets":3}]}'
curl -X POST $B/packing-plans/1/recall-notices/1/confirm -H "$K"
```

（`$K` 代表请求头 `-H 'Idempotency-Key: <唯一键>'`，装桶域所有变动接口必填。）

### 召回范围的计算口径

- 已受理的入库、调拨、签收按 `plan_events` 自增顺序组成时间线；盘点锚定在
  某笔记账之后，因此"晚录入"的盘点表达的是当时的事实，不必重排历史。
- 对每个装桶批次建立时间展开的整数流网络：库存弧受该仓该层**总账库存**
  上界约束，调拨/签收拆出本批份额弧。目标弧（某仓当前库存、或某张签收单
  的份额）的最小/最大可行流量即召回区间。整数流保证"同一桶分流只去一处、
  汇合只计一次"；区间是安全的上界范围（可能略宽，但绝不漏掉可能的仓或
  签收单）。
- 盘点给出精确的逐仓逐批桶数，把批次钉死；若与全部记账/盘点不存在任何
  相容分桶方式，则拒收且不改动处置清单与库存。

## 设计要点

1. **结论不持久化、随时重算**：库中只存原始事实（样本、批次、结果、撤回、
   失效）。任何读取都由 `engine.compute_round_state` 基于当前有效证据重算，
   因此撤回/失效天然级联，不会留下"孤儿结论"。
2. **事务原子性**：冻结样本、扣减分装、写入检项、追加证据版本在同一个
   `BEGIN IMMEDIATE` 事务内完成；分装扣减用带 `WHERE used < initial` 的
   条件更新兜底，杜绝超用。
3. **证据版本与公告**：每次改变证据的动作在 `evidence_log` 追加轮次内单调
   递增的版本号，并自动把该轮次未失效公告标记 `superseded` 及原因；公告
   快照保持发布时原样不被改写。
4. **无设备依赖**：检验结果仅通过 API 登记，invalid 与有效结果走同一套
   冻结/扣量流程。
5. **取水额度用最大流建模**：输水网即流网络，边容量/供水点水量为整数容量，
   取水申请为汇。分配用"逐申请最大流 + 汇边反向残量锁定"实现顺序字典序
   最大；领取把"本次 + 全部剩余额度"放进同一多源多汇网络做最大流，保证
   全局同时可兑现，再对净流量做 DAG 分解得到回执路径（`app/allocation.py`，
   纯函数、无第三方依赖、整数流保证整数水量）。
6. **回执是唯一事实源**：供水点已发、边已过水量、申请已领量都从不可变
   回执实时累计；重新分配只替换 `allocation_entries` 中的未领承诺，绝不
   改写或删除回执，因此已领水的来源与路径不可变更、不会被重复使用。
7. **费用与资金全部实时推导**：费用原值不可变，争议只改 `cur_*` 认定列；
   每条费用在单位对方向上的应付/到账/在途/待结、单位的可用资金与在途
   占用，都从费用表、指令表、入金表现在算（`app/settlement.py`），不落地
   冗余余额，因此更正、登记、确认按事务顺序天然一致，重启后无状态漂移。
8. **并发与重启**：所有写事务经进程内写锁 + `BEGIN IMMEDIATE` 串行化，
   幂等键有唯一约束兜底；数据全部落在 SQLite，服务重启后用同一库文件即可
   继续本期业务，旧库与原采样检验接口完全保留（结算表均为
   `CREATE TABLE IF NOT EXISTS`，旧库打开即自动补齐，不影响既有数据）。
9. **装桶召回按批次流动实时推导**：仓库只记总账桶数，批次归属由盘点约束
   与时间展开库存网络共同确定（`app/bucket_flow.py`，纯标准库整数流）。
   召回区间、封存仓与通知清单都在读时现算；盘点锚定记账序号而非录入时刻，
   所以"晚补录"的盘点仍能正确重判历史，而历史签收事实保持原样。
