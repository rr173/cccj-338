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
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

DEFAULT_DB_PATH = Path(__file__).resolve().parent.parent / "data" / "river_watch.db"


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
    """显式 BEGIN IMMEDIATE 的写事务上下文。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
