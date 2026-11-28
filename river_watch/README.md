# 巡河采样检验服务（river_watch）

Python + FastAPI + SQLite 服务，记录**现场采样、实验室混样/复验**，按河段在
每个采样轮次输出独立的**超标 / 达标 / 待定**结论。不连接任何检测设备，所有
结果均由人工登记。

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
pytest -q                      # 12 个场景，覆盖全部规则
python scripts/smoke.py        # 对运行中的服务做端到端冒烟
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
