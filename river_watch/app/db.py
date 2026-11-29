"""SQLite 连接管理与建表脚本。

设计说明
--------
- 不使用 ORM，直接用标准库 ``sqlite3``，所有写操作在单个连接事务内完成，
  保证"扣分装 + 冻结检验 + 写证据"的原子性。
- 打开 WAL 与外键约束，启用 ``Row`` 工厂方便按列名取值。
- 分装的可用份数 = 初始份数 - 已冻结/耗用份数；扣减用带条件的 UPDATE
  实现乐观并发控制，避免超用（同一批混样中同一点也只能出现一次）。
"""
from __future__ import annotations

import os
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

DEFAULT_DB_PATH = Path(__file__).resolve().parent.parent / "data" / "river_watch.db"

# 进程内写锁：服务以单连接 + 多线程方式运行，sqlite3 连接对象不应被多个
# 线程交替使用。所有写事务在同一线程内"取锁 → BEGIN IMMEDIATE → 提交/回滚
# → 放锁"完整执行，既串行化并发写入，也避免连接状态跨线程串扰。
_WRITE_LOCK = threading.RLock()


def utcnow_iso() -> str:
    """统一的 UTC 时间戳（秒级 ISO-8601 带 Z 后缀）。"""
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def get_db_path() -> Path:
    return Path(os.environ.get("RIVER_WATCH_DB", str(DEFAULT_DB_PATH)))


SCHEMA = """
PRAGMA foreign_keys = ON;

-- 河段 ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS reaches (
    id          INTEGER PRIMARY KEY,
    code        TEXT NOT NULL UNIQUE,
    name        TEXT NOT NULL,
    created_at  TEXT NOT NULL
);

-- 采样轮次（挂在河段下；每个河段-轮次中各指定点都必须出最终结论） --
CREATE TABLE IF NOT EXISTS rounds (
    id          INTEGER PRIMARY KEY,
    reach_id    INTEGER NOT NULL REFERENCES reaches(id),
    seq         INTEGER NOT NULL,
    opened_at   TEXT NOT NULL,
    closed_at   TEXT,
    UNIQUE(reach_id, seq)
);

-- 指定采样点（一轮内的指定点） --------------------------------------
CREATE TABLE IF NOT EXISTS points (
    id          INTEGER PRIMARY KEY,
    round_id    INTEGER NOT NULL REFERENCES rounds(id),
    code        TEXT NOT NULL,
    name        TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    UNIQUE(round_id, code)
);

-- 原样（每个点同时只能有一份"当前原样"，由部分唯一索引保证） -------
CREATE TABLE IF NOT EXISTS samples (
    id              INTEGER PRIMARY KEY,
    point_id        INTEGER NOT NULL REFERENCES points(id),
    seq             INTEGER NOT NULL,               -- 该点第几份原样（补采递增）
    initial_aliquots INTEGER NOT NULL,              -- 有限份等量分装
    used_aliquots   INTEGER NOT NULL DEFAULT 0,     -- 已冻结/耗用量（无效也不退）
    qualified       INTEGER NOT NULL DEFAULT 1,     -- 保管链是否有效
    chain_invalid_at TEXT,                          -- 宣布保管链失效的时间
    is_current      INTEGER NOT NULL DEFAULT 1,     -- 是否为该点当前原样
    collected_at    TEXT NOT NULL,
    UNIQUE(point_id, seq)
);
-- 同一点最多一份当前原样
CREATE UNIQUE INDEX IF NOT EXISTS ux_samples_current
    ON samples(point_id) WHERE is_current = 1;

-- 补采申请（申请 → 接收两态；接收后才产生新原样） --------------------
CREATE TABLE IF NOT EXISTS resample_requests (
    id           INTEGER PRIMARY KEY,
    point_id     INTEGER NOT NULL REFERENCES points(id),
    status       TEXT NOT NULL CHECK (status IN ('applied', 'received')),
    reason       TEXT NOT NULL,
    applied_at   TEXT NOT NULL,
    received_at  TEXT,
    new_sample_id INTEGER REFERENCES samples(id)
);

-- 检验批：个测=1 份，混样 2~4 份；复验仅 kind 不同 -------------------
CREATE TABLE IF NOT EXISTS test_batches (
    id           INTEGER PRIMARY KEY,
    round_id     INTEGER NOT NULL REFERENCES rounds(id),
    kind         TEXT NOT NULL CHECK (kind IN ('individual', 'composite', 'recheck')),
    status       TEXT NOT NULL DEFAULT 'running'
                 CHECK (status IN ('running', 'completed', 'withdrawn')),
    result       TEXT CHECK (result IS NULL OR result IN ('negative', 'positive', 'invalid')),
    note         TEXT,
    created_at   TEXT NOT NULL,
    completed_at TEXT,
    withdrawn_at TEXT
);

-- 批内检项：每份被冻结的样本各一行（同一批同点只允许一份） ----------
CREATE TABLE IF NOT EXISTS test_items (
    id         INTEGER PRIMARY KEY,
    batch_id   INTEGER NOT NULL REFERENCES test_batches(id),
    sample_id  INTEGER NOT NULL REFERENCES samples(id),
    point_id   INTEGER NOT NULL REFERENCES points(id),
    created_at TEXT NOT NULL,
    UNIQUE(batch_id, point_id),
    UNIQUE(batch_id, sample_id)
);

-- 证据版本日志：任何改变证据的动作追加一行，版本号在轮次内单调递增 --
CREATE TABLE IF NOT EXISTS evidence_log (
    id         INTEGER PRIMARY KEY,
    round_id   INTEGER NOT NULL REFERENCES rounds(id),
    version    INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    detail     TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(round_id, version)
);

-- 发布公告：保存发布时刻的证据版本与完整结论快照 ---------------------
CREATE TABLE IF NOT EXISTS publications (
    id             INTEGER PRIMARY KEY,
    round_id       INTEGER NOT NULL REFERENCES rounds(id),
    evidence_version INTEGER NOT NULL,
    reach_verdict  TEXT NOT NULL,
    snapshot       TEXT NOT NULL,                   -- JSON 快照
    superseded     INTEGER NOT NULL DEFAULT 0,      -- 后来证据失效则置 1
    superseded_reason TEXT,
    published_at   TEXT NOT NULL
);

-- ===================================================================
-- 应急取水额度分配（供水期 / 输水网 / 供水点 / 取水申请 / 分配 / 领取）
-- 全部水量为统一单位的非负整数；回执为不可变事实，重分配只替换未领承诺。
-- ===================================================================

-- 供水期 --------------------------------------------------------------
CREATE TABLE IF NOT EXISTS supply_periods (
    id          INTEGER PRIMARY KEY,
    code        TEXT NOT NULL UNIQUE,
    name        TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'open'
                CHECK (status IN ('open', 'closed')),
    started_at  TEXT,                               -- 首次分配时刻：此后网/边/供水点/绑定冻结
    created_at  TEXT NOT NULL
);

-- 参与输水的河段与已有采样轮次绑定（达标才允许过水/供水） --------------
CREATE TABLE IF NOT EXISTS period_reaches (
    period_id   INTEGER NOT NULL REFERENCES supply_periods(id),
    reach_id    INTEGER NOT NULL REFERENCES reaches(id),
    round_id    INTEGER NOT NULL REFERENCES rounds(id),
    created_at  TEXT NOT NULL,
    PRIMARY KEY (period_id, reach_id)
);

-- 输水网有向边（DAG；本期整数水量上限，首次分配后冻结） ---------------
CREATE TABLE IF NOT EXISTS period_edges (
    id            INTEGER PRIMARY KEY,
    period_id     INTEGER NOT NULL REFERENCES supply_periods(id),
    from_reach_id INTEGER NOT NULL REFERENCES reaches(id),
    to_reach_id   INTEGER NOT NULL REFERENCES reaches(id),
    capacity      INTEGER NOT NULL CHECK (capacity >= 0),
    created_at    TEXT NOT NULL,
    UNIQUE(period_id, from_reach_id, to_reach_id)
);

-- 供水点（位于某河段；本期整数总量，开始后不得低于已实际消耗） ---------
CREATE TABLE IF NOT EXISTS supply_points (
    id          INTEGER PRIMARY KEY,
    period_id   INTEGER NOT NULL REFERENCES supply_periods(id),
    code        TEXT NOT NULL,
    reach_id    INTEGER NOT NULL REFERENCES reaches(id),
    amount      INTEGER NOT NULL CHECK (amount >= 0),
    created_at  TEXT NOT NULL,
    UNIQUE(period_id, code)
);

-- 取水申请（目的河段、需求总量、优先级；小值优先，同级按创建顺序） -----
CREATE TABLE IF NOT EXISTS withdrawal_requests (
    id              INTEGER PRIMARY KEY,
    period_id       INTEGER NOT NULL REFERENCES supply_periods(id),
    code            TEXT NOT NULL,
    target_reach_id INTEGER NOT NULL REFERENCES reaches(id),
    demand          INTEGER NOT NULL CHECK (demand >= 0),
    priority        INTEGER NOT NULL,
    created_at      TEXT NOT NULL,
    UNIQUE(period_id, code)
);

-- 分配版本（active 可领取；suspended 未领部分暂停；superseded 已被替换）
CREATE TABLE IF NOT EXISTS allocations (
    id              INTEGER PRIMARY KEY,
    period_id       INTEGER NOT NULL REFERENCES supply_periods(id),
    version         INTEGER NOT NULL,               -- 供水期内单调递增
    status          TEXT NOT NULL
                    CHECK (status IN ('active', 'suspended', 'superseded')),
    suspend_reason  TEXT,
    safety_snapshot TEXT NOT NULL,                  -- 分配时刻各绑定河段结论 JSON
    created_at      TEXT NOT NULL,
    UNIQUE(period_id, version)
);

-- 各申请在某分配版本下的可领总额度（含已领下限） -----------------------
CREATE TABLE IF NOT EXISTS allocation_entries (
    allocation_id INTEGER NOT NULL REFERENCES allocations(id),
    request_id    INTEGER NOT NULL REFERENCES withdrawal_requests(id),
    quota         INTEGER NOT NULL CHECK (quota >= 0),
    PRIMARY KEY (allocation_id, request_id)
);

-- 领取回执（幂等键唯一；同键同内容重放返回原回执，同键异内容冲突） -----
CREATE TABLE IF NOT EXISTS draw_receipts (
    id              INTEGER PRIMARY KEY,
    period_id       INTEGER NOT NULL REFERENCES supply_periods(id),
    request_id      INTEGER NOT NULL REFERENCES withdrawal_requests(id),
    allocation_id   INTEGER NOT NULL REFERENCES allocations(id),
    idempotency_key TEXT NOT NULL,
    amount          INTEGER NOT NULL CHECK (amount > 0),
    detail          TEXT NOT NULL,                  -- JSON：实际供水点/路径/水量与核对依据
    created_at      TEXT NOT NULL,
    UNIQUE(period_id, idempotency_key)
);

-- 回执中的一条实际水流：某供水点经一条路径交付的整数水量 --------------
CREATE TABLE IF NOT EXISTS draw_flow_paths (
    id              INTEGER PRIMARY KEY,
    period_id       INTEGER NOT NULL REFERENCES supply_periods(id),
    receipt_id      INTEGER NOT NULL REFERENCES draw_receipts(id),
    supply_point_id INTEGER NOT NULL REFERENCES supply_points(id),
    volume          INTEGER NOT NULL CHECK (volume > 0)
);

-- 水流路径上的边（按 position 排序；空表表示供水点与目的同河段） -------
CREATE TABLE IF NOT EXISTS draw_flow_path_edges (
    path_id   INTEGER NOT NULL REFERENCES draw_flow_paths(id),
    edge_id   INTEGER NOT NULL REFERENCES period_edges(id),
    position  INTEGER NOT NULL,
    PRIMARY KEY (path_id, position)
);

-- ===================================================================
-- 输水费用结算（费用导入 / 争议处理 / 汇款指令 / 结算资金）
-- 金额一律为同一最小货币单位的非负整数；费用的原费率/原金额/原单位
-- 不可变，争议处理只改"现认定"字段；汇款指令登记即在途并占用付款方
-- 可用资金，到账/未付款两种确认均为终态。
-- ===================================================================

-- 结算单位（输水边运营单位、取水付款单位等） ---------------------------
CREATE TABLE IF NOT EXISTS settlement_units (
    id          INTEGER PRIMARY KEY,
    code        TEXT NOT NULL UNIQUE,
    name        TEXT NOT NULL,
    created_at  TEXT NOT NULL
);

-- 结算域变动请求的幂等键（全局唯一；同键同内容重放原响应，异内容冲突） --
CREATE TABLE IF NOT EXISTS settlement_requests (
    request_key   TEXT PRIMARY KEY,
    endpoint      TEXT NOT NULL,                -- 接口标识（含路径参数）
    request_json  TEXT NOT NULL,                -- 规范化请求内容（排序后的 JSON）
    response_json TEXT NOT NULL,                -- 首次成功的响应（重放原样返回）
    created_at    TEXT NOT NULL
);

-- 外部流水号全局唯一登记（入金与到账确认共用同一命名空间） --------------
CREATE TABLE IF NOT EXISTS settlement_external_refs (
    ref         TEXT PRIMARY KEY,
    kind        TEXT NOT NULL CHECK (kind IN ('deposit', 'order_received')),
    created_at  TEXT NOT NULL
);

-- 费用导入批：一张领取回执的费用只入账一次（receipt_id 唯一） ----------
CREATE TABLE IF NOT EXISTS charge_imports (
    id            INTEGER PRIMARY KEY,
    period_id     INTEGER NOT NULL REFERENCES supply_periods(id),
    receipt_id    INTEGER NOT NULL REFERENCES draw_receipts(id) UNIQUE,
    payer_unit_id INTEGER NOT NULL REFERENCES settlement_units(id),
    payload       TEXT NOT NULL,                -- 规范化导入内容（重复导入核对用）
    created_at    TEXT NOT NULL
);

-- 输水费用：一条实际水路 × 一条经过的边 = 一条费用 ----------------------
-- 原 volume/rate/amount/收付款单位不可变；cur_* 为争议处理后的现认定值。
CREATE TABLE IF NOT EXISTS water_charges (
    id                 INTEGER PRIMARY KEY,
    import_id          INTEGER NOT NULL REFERENCES charge_imports(id),
    period_id          INTEGER NOT NULL REFERENCES supply_periods(id),
    receipt_id         INTEGER NOT NULL REFERENCES draw_receipts(id),
    request_id         INTEGER NOT NULL REFERENCES withdrawal_requests(id),
    path_id            INTEGER NOT NULL REFERENCES draw_flow_paths(id),
    edge_id            INTEGER NOT NULL REFERENCES period_edges(id),
    volume             INTEGER NOT NULL CHECK (volume > 0),   -- 该路实领量
    rate               INTEGER NOT NULL CHECK (rate >= 0),    -- 每单位水量费率
    amount             INTEGER NOT NULL CHECK (amount >= 0),  -- 原金额 = volume × rate
    payer_unit_id      INTEGER NOT NULL REFERENCES settlement_units(id),
    payee_unit_id      INTEGER NOT NULL REFERENCES settlement_units(id),
    status             TEXT NOT NULL DEFAULT 'active'
                       CHECK (status IN ('active', 'disputed')),
    cur_amount         INTEGER NOT NULL CHECK (cur_amount >= 0),
    cur_payer_unit_id  INTEGER NOT NULL REFERENCES settlement_units(id),
    cur_payee_unit_id  INTEGER NOT NULL REFERENCES settlement_units(id),
    created_at         TEXT NOT NULL,
    UNIQUE(path_id, edge_id)                -- 一条费用只入账一次
);

-- 费用争议：提出即暂停该费用新汇款；处理时确认/改额/改单位并记录原因 ----
CREATE TABLE IF NOT EXISTS charge_disputes (
    id                 INTEGER PRIMARY KEY,
    charge_id          INTEGER NOT NULL REFERENCES water_charges(id),
    reason             TEXT NOT NULL,
    status             TEXT NOT NULL CHECK (status IN ('open', 'resolved')),
    created_at         TEXT NOT NULL,
    resolved_at        TEXT,
    resolution         TEXT CHECK (resolution IS NULL OR resolution IN
                       ('confirm', 'adjust', 'reassign', 'adjust_reassign')),
    resolution_reason  TEXT,
    new_amount         INTEGER CHECK (new_amount IS NULL OR new_amount >= 0),
    new_payer_unit_id  INTEGER REFERENCES settlement_units(id),
    new_payee_unit_id  INTEGER REFERENCES settlement_units(id)
);
-- 同一费用同时最多一个未决争议
CREATE UNIQUE INDEX IF NOT EXISTS ux_charge_disputes_open
    ON charge_disputes(charge_id) WHERE status = 'open';

-- 结算资金入金（单位登记追加已缴存资金；外部流水号全局唯一） ------------
CREATE TABLE IF NOT EXISTS settlement_deposits (
    id           INTEGER PRIMARY KEY,
    unit_id      INTEGER NOT NULL REFERENCES settlement_units(id),
    amount       INTEGER NOT NULL CHECK (amount > 0),
    external_ref TEXT NOT NULL,
    note         TEXT,
    created_at   TEXT NOT NULL
);

-- 汇款指令：同一付款方/收款方若干费用的部分金额合开一张 ----------------
CREATE TABLE IF NOT EXISTS remittance_orders (
    id             INTEGER PRIMARY KEY,
    payer_unit_id  INTEGER NOT NULL REFERENCES settlement_units(id),
    payee_unit_id  INTEGER NOT NULL REFERENCES settlement_units(id),
    total_amount   INTEGER NOT NULL CHECK (total_amount > 0),
    status         TEXT NOT NULL DEFAULT 'in_flight'
                   CHECK (status IN ('in_flight', 'received', 'unpaid')),
    external_ref   TEXT,                        -- 到账确认的外部流水号
    note           TEXT,
    created_at     TEXT NOT NULL,
    confirmed_at   TEXT
);

-- 指令行：某费用在本指令中承担的金额（允许部分金额） --------------------
CREATE TABLE IF NOT EXISTS remittance_order_lines (
    id        INTEGER PRIMARY KEY,
    order_id  INTEGER NOT NULL REFERENCES remittance_orders(id),
    charge_id INTEGER NOT NULL REFERENCES water_charges(id),
    amount    INTEGER NOT NULL CHECK (amount > 0),
    UNIQUE(order_id, charge_id)
);

-- ===================================================================
-- 装桶批次与召回（领水后装桶 → 多仓中转 → 安置点签收）
-- 桶数一律为非负整数；同仓同规格密封桶不按批次分垛，账上只记桶数，
-- 盘点的批次标签是唯一能确定"某仓含某批多少桶"的事实。
-- 本流程只涉及整桶移动，无开桶、损耗或退库。
-- ===================================================================

-- 仓配计划：每个计划统一每桶水量，入库装桶批次关联已有的实际领水回执 ---
CREATE TABLE IF NOT EXISTS packing_plans (
    id          INTEGER PRIMARY KEY,
    code        TEXT NOT NULL UNIQUE,
    name        TEXT NOT NULL,
    litres_per_bucket INTEGER NOT NULL CHECK (litres_per_bucket > 0),
    created_at  TEXT NOT NULL
);

-- 仓库 ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS warehouses (
    id          INTEGER PRIMARY KEY,
    plan_id     INTEGER NOT NULL REFERENCES packing_plans(id),
    code        TEXT NOT NULL,
    name        TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    UNIQUE(plan_id, code)
);

-- 安置点 --------------------------------------------------------------
CREATE TABLE IF NOT EXISTS shelters (
    id          INTEGER PRIMARY KEY,
    plan_id     INTEGER NOT NULL REFERENCES packing_plans(id),
    code        TEXT NOT NULL,
    name        TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    UNIQUE(plan_id, code)
);

-- 装桶入库批次：关联一张已有实领回执；同一回执可分次装桶 ----------------
-- 同一计划内全部装桶批次的累计用水量不得超过该回执实领量。
CREATE TABLE IF NOT EXISTS bucket_batches (
    id            INTEGER PRIMARY KEY,
    plan_id       INTEGER NOT NULL REFERENCES packing_plans(id),
    code          TEXT NOT NULL,
    receipt_id    INTEGER NOT NULL REFERENCES draw_receipts(id),
    warehouse_id  INTEGER NOT NULL REFERENCES warehouses(id),
    buckets       INTEGER NOT NULL CHECK (buckets > 0),
    created_at    TEXT NOT NULL,
    UNIQUE(plan_id, code)
);

-- 仓间调拨：登记时仅登记，双方确认（accept）后才受理并记扣库/入仓 ------
CREATE TABLE IF NOT EXISTS warehouse_transfers (
    id                INTEGER PRIMARY KEY,
    plan_id           INTEGER NOT NULL REFERENCES packing_plans(id),
    code              TEXT NOT NULL,
    from_warehouse_id INTEGER NOT NULL REFERENCES warehouses(id),
    to_warehouse_id   INTEGER NOT NULL REFERENCES warehouses(id),
    buckets           INTEGER NOT NULL CHECK (buckets > 0),
    status            TEXT NOT NULL DEFAULT 'pending'
                      CHECK (status IN ('pending', 'accepted')),
    accepted_at       TEXT,
    created_at        TEXT NOT NULL,
    UNIQUE(plan_id, code)
);

-- 安置点交付：登记时仅登记，签收（sign）后才受理并记扣库/签收 ----------
CREATE TABLE IF NOT EXISTS shelter_deliveries (
    id              INTEGER PRIMARY KEY,
    plan_id         INTEGER NOT NULL REFERENCES packing_plans(id),
    code            TEXT NOT NULL,
    warehouse_id    INTEGER NOT NULL REFERENCES warehouses(id),
    shelter_id      INTEGER NOT NULL REFERENCES shelters(id),
    buckets         INTEGER NOT NULL CHECK (buckets > 0),
    status          TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'signed')),
    signed_at       TEXT,
    created_at      TEXT NOT NULL,
    UNIQUE(plan_id, code)
);

-- 受理记账序号：入库 / 调拨受理 / 签收各追加一行，按 id 单调递增。
-- 盘点锚定在某一记账之后，因此"记账顺序"就是本表 id 顺序。
CREATE TABLE IF NOT EXISTS plan_events (
    id          INTEGER PRIMARY KEY,
    plan_id     INTEGER NOT NULL REFERENCES packing_plans(id),
    kind        TEXT NOT NULL
                CHECK (kind IN ('intake', 'transfer_accepted', 'delivery_signed')),
    ref_id      INTEGER NOT NULL,
    created_at  TEXT NOT NULL
);

-- 盘点：锚定在某笔记账之后，给出当时涉及各仓、各批次的完整桶数快照。
-- 可晚于后续调拨/签收才录入；须与全部已有记录相容才采纳。
CREATE TABLE IF NOT EXISTS inventory_counts (
    id              INTEGER PRIMARY KEY,
    plan_id         INTEGER NOT NULL REFERENCES packing_plans(id),
    after_event_id  INTEGER NOT NULL REFERENCES plan_events(id),
    counted_at      TEXT NOT NULL,
    created_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS inventory_count_lines (
    count_id     INTEGER NOT NULL REFERENCES inventory_counts(id),
    warehouse_id INTEGER NOT NULL REFERENCES warehouses(id),
    batch_id     INTEGER NOT NULL REFERENCES bucket_batches(id),
    buckets      INTEGER NOT NULL CHECK (buckets >= 0),
    PRIMARY KEY (count_id, warehouse_id, batch_id)
);

-- 召回：以装桶批次为单位（同一批次只登记一次） -------------------------
CREATE TABLE IF NOT EXISTS recalls (
    id              INTEGER PRIMARY KEY,
    plan_id         INTEGER NOT NULL REFERENCES packing_plans(id),
    batch_id        INTEGER NOT NULL REFERENCES bucket_batches(id),
    reason          TEXT NOT NULL,
    created_at      TEXT NOT NULL,
    UNIQUE(plan_id, batch_id)
);

-- 通知处置：已召回批次在某签收单上"可能桶数"大于零即须通知 ------------
-- confirmed_at 记录安置点已确认收到；not_required_at 记录后来证实无需通知。
-- 两者可同时存在：已确认的签收单后来被盘点证实无需通知时，确认记录保留。
CREATE TABLE IF NOT EXISTS recall_notices (
    id              INTEGER PRIMARY KEY,
    plan_id         INTEGER NOT NULL REFERENCES packing_plans(id),
    batch_id        INTEGER NOT NULL REFERENCES bucket_batches(id),
    delivery_id     INTEGER NOT NULL REFERENCES shelter_deliveries(id),
    confirmed_at    TEXT,
    not_required_at TEXT,
    created_at      TEXT NOT NULL,
    UNIQUE(batch_id, delivery_id)
);

-- 计划域变动请求的幂等键（文档重送返回原记录；内容不同 409） -----------
CREATE TABLE IF NOT EXISTS packing_requests (
    request_key   TEXT PRIMARY KEY,
    endpoint      TEXT NOT NULL,
    request_json  TEXT NOT NULL,
    response_json TEXT NOT NULL,
    created_at    TEXT NOT NULL
);
"""


def connect(db_path: Path | str | None = None) -> sqlite3.Connection:
    path = Path(db_path) if db_path is not None else get_db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    # check_same_thread=False：服务以单进程多线程方式运行，写事务由
    # BEGIN IMMEDIATE + busy_timeout 串行化，连接可被请求线程共享。
    conn = sqlite3.connect(
        str(path), timeout=30, isolation_level=None, check_same_thread=False
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 30000")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)


@contextmanager
def transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """显式 BEGIN IMMEDIATE 的写事务上下文（进程内写锁串行化）。"""
    with _WRITE_LOCK:
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
