"""FastAPI 服务：现场采样、实验室混样/复验、结论与发布。

运行：
    uvicorn app.main:app --reload
数据库路径可用环境变量 ``RIVER_WATCH_DB`` 覆盖（测试用内存/临时库）。
"""
from __future__ import annotations

import json
import sqlite3
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse

from . import engine
from .db import connect, init_db, transaction, utcnow_iso
from .errors import Conflict, DomainError, NotFound, Unprocessable
from .schemas import (
    BatchIn,
    ChainInvalidIn,
    PointIn,
    PublishIn,
    ReachIn,
    ReceiveResampleIn,
    ResampleIn,
    ResultIn,
    RoundIn,
    SampleIn,
    WithdrawIn,
)


@asynccontextmanager
async def lifespan(_: FastAPI):
    conn = connect()
    init_db(conn)
    app.state.conn = conn
    yield
    conn.close()


app = FastAPI(
    title="巡河采样检验服务",
    version="1.0.0",
    description="记录现场采样、实验室混样与复验，按河段输出独立的超标/达标/待定结论。",
    lifespan=lifespan,
)


# --------------------------------------------------------------------- 基础设施
@app.exception_handler(DomainError)
async def domain_error_handler(_: Request, exc: DomainError) -> JSONResponse:
    return JSONResponse(status_code=exc.status_code, content={"detail": exc.message})


def get_conn(request: Request) -> sqlite3.Connection:
    return request.app.state.conn


# --------------------------------------------------------------------- 小工具
def _get(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> sqlite3.Row:
    row = conn.execute(sql, params).fetchone()
    if row is None:
        raise NotFound("资源不存在")
    return row


def _next_version(conn: sqlite3.Connection, round_id: int) -> int:
    row = conn.execute(
        "SELECT COALESCE(MAX(version), 0) + 1 AS v FROM evidence_log WHERE round_id = ?",
        (round_id,),
    ).fetchone()
    return int(row["v"])


def _log_evidence(conn: sqlite3.Connection, round_id: int, event_type: str, detail: dict[str, Any]) -> int:
    """追加证据事件并使该轮次既有发布公告失效，返回新版本号。"""
    version = _next_version(conn, round_id)
    conn.execute(
        "INSERT INTO evidence_log(round_id, version, event_type, detail, created_at) "
        "VALUES (?, ?, ?, ?, ?)",
        (round_id, version, event_type, json.dumps(detail, ensure_ascii=False), utcnow_iso()),
    )
    conn.execute(
        "UPDATE publications SET superseded = 1, "
        "superseded_reason = COALESCE(superseded_reason, '') || ? "
        "WHERE round_id = ? AND superseded = 0",
        (f"v{version}:{event_type}; ", round_id),
    )
    return version


def _load_round_rows(conn: sqlite3.Connection, round_id: int) -> dict[str, Any]:
    _get(conn, "SELECT id FROM rounds WHERE id = ?", (round_id,))
    points = conn.execute(
        "SELECT * FROM points WHERE round_id = ? ORDER BY id", (round_id,)
    ).fetchall()
    point_ids = [p["id"] for p in points]
    if point_ids:
        placeholders = ",".join("?" for _ in point_ids)
        samples = conn.execute(
            f"SELECT * FROM samples WHERE point_id IN ({placeholders}) ORDER BY id",
            point_ids,
        ).fetchall()
        resamples = conn.execute(
            f"SELECT * FROM resample_requests WHERE point_id IN ({placeholders}) ORDER BY id",
            point_ids,
        ).fetchall()
        batches = conn.execute(
            "SELECT * FROM test_batches WHERE round_id = ? ORDER BY id", (round_id,)
        ).fetchall()
        batch_ids = [b["id"] for b in batches]
        if batch_ids:
            ph = ",".join("?" for _ in batch_ids)
            items = conn.execute(
                f"SELECT * FROM test_items WHERE batch_id IN ({ph}) ORDER BY id", batch_ids
            ).fetchall()
        else:
            items = []
    else:
        samples, resamples, batches, items = [], [], [], []
    return {
        "points": points,
        "samples": samples,
        "resamples": resamples,
        "batches": batches,
        "items": items,
    }


def _round_state(conn: sqlite3.Connection, round_id: int) -> dict[str, Any]:
    rows = _load_round_rows(conn, round_id)
    state = engine.compute_round_state(rows)
    state["round_id"] = round_id
    version = conn.execute(
        "SELECT COALESCE(MAX(version), 0) AS v FROM evidence_log WHERE round_id = ?",
        (round_id,),
    ).fetchone()["v"]
    state["evidence_version"] = version
    return state


# --------------------------------------------------------------------- 基础档案
@app.post("/reaches", status_code=201)
def create_reach(body: ReachIn, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    with transaction(conn):
        try:
            cur = conn.execute(
                "INSERT INTO reaches(code, name, created_at) VALUES (?, ?, ?)",
                (body.code, body.name, utcnow_iso()),
            )
        except sqlite3.IntegrityError as exc:
            raise Conflict(f"河段编码已存在: {body.code}") from exc
        return {"id": cur.lastrowid, "code": body.code, "name": body.name}


@app.get("/reaches")
def list_reaches(conn: sqlite3.Connection = Depends(get_conn)) -> list[dict[str, Any]]:
    return [dict(r) for r in conn.execute("SELECT * FROM reaches ORDER BY id")]


@app.post("/reaches/{reach_id}/rounds", status_code=201)
def create_round(reach_id: int, body: RoundIn, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    _get(conn, "SELECT id FROM reaches WHERE id = ?", (reach_id,))
    with transaction(conn):
        try:
            cur = conn.execute(
                "INSERT INTO rounds(reach_id, seq, opened_at) VALUES (?, ?, ?)",
                (reach_id, body.seq, utcnow_iso()),
            )
        except sqlite3.IntegrityError as exc:
            raise Conflict(f"该河段轮次序号已存在: {body.seq}") from exc
        return {"id": cur.lastrowid, "reach_id": reach_id, "seq": body.seq}


@app.post("/rounds/{round_id}/points", status_code=201)
def add_point(round_id: int, body: PointIn, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    _get(conn, "SELECT id FROM rounds WHERE id = ?", (round_id,))
    with transaction(conn):
        try:
            cur = conn.execute(
                "INSERT INTO points(round_id, code, name, created_at) VALUES (?, ?, ?, ?)",
                (round_id, body.code, body.name, utcnow_iso()),
            )
        except sqlite3.IntegrityError as exc:
            raise Conflict(f"该轮次采样点编码已存在: {body.code}") from exc
        return {"id": cur.lastrowid, "round_id": round_id, "code": body.code, "name": body.name}


# --------------------------------------------------------------------- 采样与补采
@app.post("/points/{point_id}/samples", status_code=201)
def collect_sample(point_id: int, body: SampleIn, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """现场交来一瓶样本（含有限份等量分装）。同一点只能有一份当前原样。"""
    point = _get(conn, "SELECT * FROM points WHERE id = ?", (point_id,))
    with transaction(conn):
        existing = conn.execute(
            "SELECT id FROM samples WHERE point_id = ? AND is_current = 1", (point_id,)
        ).fetchone()
        if existing is not None:
            raise Conflict("该点已有当前原样；如需更换请先宣布保管链失效并走补采接收")
        seq_row = conn.execute(
            "SELECT COALESCE(MAX(seq), 0) + 1 AS s FROM samples WHERE point_id = ?", (point_id,)
        ).fetchone()
        cur = conn.execute(
            "INSERT INTO samples(point_id, seq, initial_aliquots, used_aliquots, "
            "qualified, is_current, collected_at) VALUES (?, ?, ?, 0, 1, 1, ?)",
            (point_id, seq_row["s"], body.aliquots, utcnow_iso()),
        )
        sample_id = cur.lastrowid
        _log_evidence(conn, point["round_id"], "sample_collected",
                      {"point_id": point_id, "sample_id": sample_id, "aliquots": body.aliquots})
        return {
            "id": sample_id, "point_id": point_id, "seq": seq_row["s"],
            "initial_aliquots": body.aliquots, "used_aliquots": 0,
            "available_aliquots": body.aliquots, "qualified": True, "is_current": True,
        }


@app.post("/points/{point_id}/resample-requests", status_code=201)
def request_resample(point_id: int, body: ResampleIn, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """对耗尽且不可判定（或原样失效）的点发起补采；状态先为 applied。"""
    point = _get(conn, "SELECT * FROM points WHERE id = ?", (point_id,))
    with transaction(conn):
        state = _round_state(conn, point["round_id"])
        ps = next((p for p in state["points"] if p["point_id"] == point_id), None)
        if ps is None:  # 理论不会发生
            raise NotFound("采样点不存在")
        if ps["verdict"] not in engine.RESAMPLE_VERDICTS:
            raise Unprocessable(f"点结论为 {ps['verdict']}，尚不属于可补采情形（耗尽不可判定/原样失效）")
        if ps["verdict"] == engine.UNKNOWN and not ps["exhausted"]:
            raise Unprocessable("该点仍有可用分装，应继续检验而非补采")
        open_req = conn.execute(
            "SELECT id FROM resample_requests WHERE point_id = ? AND status = 'applied'",
            (point_id,),
        ).fetchone()
        if open_req is not None:
            raise Conflict("该点已有进行中的补采申请（applied），请先接收或关闭")
        cur = conn.execute(
            "INSERT INTO resample_requests(point_id, status, reason, applied_at) "
            "VALUES (?, 'applied', ?, ?)",
            (point_id, body.reason, utcnow_iso()),
        )
        _log_evidence(conn, point["round_id"], "resample_requested",
                      {"point_id": point_id, "request_id": cur.lastrowid, "reason": body.reason})
        return {"id": cur.lastrowid, "point_id": point_id, "status": "applied", "reason": body.reason}


@app.post("/resample-requests/{request_id}/receive", status_code=201)
def receive_resample(request_id: int, body: ReceiveResampleIn, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """接收补采：旧原样置为非当前，登记一份新的当前原样（旧推导不延续）。"""
    req = _get(conn, "SELECT * FROM resample_requests WHERE id = ?", (request_id,))
    if req["status"] != "applied":
        raise Conflict("该补采申请已接收，不能重复接收")
    point = _get(conn, "SELECT * FROM points WHERE id = ?", (req["point_id"],))
    with transaction(conn):
        conn.execute(
            "UPDATE samples SET is_current = 0 WHERE point_id = ? AND is_current = 1",
            (req["point_id"],),
        )
        seq_row = conn.execute(
            "SELECT COALESCE(MAX(seq), 0) + 1 AS s FROM samples WHERE point_id = ?",
            (req["point_id"],),
        ).fetchone()
        cur = conn.execute(
            "INSERT INTO samples(point_id, seq, initial_aliquots, used_aliquots, "
            "qualified, is_current, collected_at) VALUES (?, ?, ?, 0, 1, 1, ?)",
            (req["point_id"], seq_row["s"], body.aliquots, utcnow_iso()),
        )
        new_sample_id = cur.lastrowid
        conn.execute(
            "UPDATE resample_requests SET status = 'received', received_at = ?, new_sample_id = ? WHERE id = ?",
            (utcnow_iso(), new_sample_id, request_id),
        )
        _log_evidence(conn, point["round_id"], "resample_received",
                      {"point_id": req["point_id"], "request_id": request_id,
                       "new_sample_id": new_sample_id, "aliquots": body.aliquots})
        return {
            "id": request_id, "point_id": req["point_id"], "status": "received",
            "new_sample_id": new_sample_id, "available_aliquots": body.aliquots,
        }


# --------------------------------------------------------------------- 检验批
@app.post("/rounds/{round_id}/test-batches", status_code=201)
def create_batch(round_id: int, body: BatchIn, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """发起检验：开始时冻结样本并立即扣减分装（无效结果也不退）。

    规则：个测 1 份；混样 2~4 份且同一采样点只占一份；只有合格的当前
    样本可发起新检验；分装不足整批拒绝。
    """
    _get(conn, "SELECT id FROM rounds WHERE id = ?", (round_id,))
    if len(body.sample_ids) == 1 and body.kind == "composite":
        raise Unprocessable("单份检验应使用 individual/recheck（个测等同单份检验）")
    with transaction(conn):
        # 先锁定并校验全部样本
        locked: list[sqlite3.Row] = []
        seen_points: set[int] = set()
        for sid in body.sample_ids:
            row = conn.execute(
                "SELECT * FROM samples WHERE id = ?", (sid,)
            ).fetchone()
            if row is None:
                raise NotFound(f"样本不存在: {sid}")
            point = conn.execute("SELECT * FROM points WHERE id = ?", (row["point_id"],)).fetchone()
            if point["round_id"] != round_id:
                raise Unprocessable(f"样本 {sid} 不属于本轮次")
            if row["is_current"] != 1 or row["qualified"] != 1:
                raise Unprocessable(f"样本 {sid} 不是合格的当前样本，不能发起新检验")
            if row["point_id"] in seen_points:
                raise Unprocessable("同一采样点在同一批混样中只占一份")
            seen_points.add(row["point_id"])
            available = row["initial_aliquots"] - row["used_aliquots"]
            if available <= 0:
                raise Unprocessable(f"样本 {sid} 分装已耗尽，无法冻结")
            locked.append(row)

        kind = body.kind
        if kind in ("individual", "recheck") and len(locked) != 1:
            raise Unprocessable("个测/复验批只能包含一份样本")

        cur = conn.execute(
            "INSERT INTO test_batches(round_id, kind, status, note, created_at) "
            "VALUES (?, ?, 'running', ?, ?)",
            (round_id, kind, body.note, utcnow_iso()),
        )
        batch_id = cur.lastrowid
        for row in locked:
            # 条件更新兜底超用
            upd = conn.execute(
                "UPDATE samples SET used_aliquots = used_aliquots + 1 "
                "WHERE id = ? AND used_aliquots < initial_aliquots",
                (row["id"],),
            )
            if upd.rowcount != 1:
                raise Unprocessable(f"样本 {row['id']} 分装不足，冻结失败")
            conn.execute(
                "INSERT INTO test_items(batch_id, sample_id, point_id, created_at) "
                "VALUES (?, ?, ?, ?)",
                (batch_id, row["id"], row["point_id"], utcnow_iso()),
            )
        _log_evidence(conn, round_id, "test_started",
                      {"batch_id": batch_id, "kind": kind, "sample_ids": body.sample_ids})
        return {
            "id": batch_id, "round_id": round_id, "kind": kind, "status": "running",
            "sample_ids": body.sample_ids, "frozen": len(locked),
        }


@app.post("/test-batches/{batch_id}/result")
def record_result(batch_id: int, body: ResultIn, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """登记实验室判定：negative / positive / invalid。

    无效结果没有证据；已实际消耗的分装不退。
    """
    batch = _get(conn, "SELECT * FROM test_batches WHERE id = ?", (batch_id,))
    if batch["status"] != "running":
        raise Conflict(f"检验批当前状态为 {batch['status']}，不能登记结果")
    with transaction(conn):
        conn.execute(
            "UPDATE test_batches SET status = 'completed', result = ?, note = ?, completed_at = ? WHERE id = ?",
            (body.result, body.note, utcnow_iso(), batch_id),
        )
        _log_evidence(conn, batch["round_id"], "test_completed",
                      {"batch_id": batch_id, "result": body.result})
        return {"id": batch_id, "status": "completed", "result": body.result}


@app.post("/test-batches/{batch_id}/withdraw")
def withdraw_batch(batch_id: int, body: WithdrawIn, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """实验室撤回误判：该批不再是证据，依赖它的点结论重算后无其他证据则撤回。"""
    batch = _get(conn, "SELECT * FROM test_batches WHERE id = ?", (batch_id,))
    if batch["status"] == "withdrawn":
        raise Conflict("该检验批已撤回")
    with transaction(conn):
        conn.execute(
            "UPDATE test_batches SET status = 'withdrawn', withdrawn_at = ? WHERE id = ?",
            (utcnow_iso(), batch_id),
        )
        _log_evidence(conn, batch["round_id"], "test_withdrawn",
                      {"batch_id": batch_id, "reason": body.reason})
        return {"id": batch_id, "status": "withdrawn", "reason": body.reason}


# --------------------------------------------------------------------- 保管链
@app.post("/samples/{sample_id}/chain-invalid")
def invalidate_chain(sample_id: int, body: ChainInvalidIn, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """宣布原样保管链失效：使用它的整批结果无效；该点结论随之重算。"""
    sample = _get(conn, "SELECT * FROM samples WHERE id = ?", (sample_id,))
    if sample["qualified"] == 0:
        raise Conflict("该样本保管链已处于失效状态")
    point = _get(conn, "SELECT * FROM points WHERE id = ?", (sample["point_id"],))
    with transaction(conn):
        conn.execute(
            "UPDATE samples SET qualified = 0, chain_invalid_at = ?, is_current = 0 WHERE id = ?",
            (utcnow_iso(), sample_id),
        )
        affected = [
            r["batch_id"]
            for r in conn.execute(
                "SELECT DISTINCT batch_id FROM test_items WHERE sample_id = ?", (sample_id,)
            ).fetchall()
        ]
        _log_evidence(conn, point["round_id"], "chain_invalidated",
                      {"sample_id": sample_id, "point_id": sample["point_id"],
                       "reason": body.reason, "voided_batches": affected})
        return {
            "sample_id": sample_id, "qualified": False,
            "voided_batches": affected, "reason": body.reason,
        }


# --------------------------------------------------------------------- 结论与发布
@app.get("/rounds/{round_id}/verdict")
def round_verdict(round_id: int, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    return _round_state(conn, round_id)


@app.get("/points/{point_id}/verdict")
def point_verdict(point_id: int, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    point = _get(conn, "SELECT * FROM points WHERE id = ?", (point_id,))
    state = _round_state(conn, point["round_id"])
    ps = next(p for p in state["points"] if p["point_id"] == point_id)
    return {
        "point_id": point_id,
        "round_id": point["round_id"],
        "verdict": ps["verdict"],
        "needs_review": ps["needs_review"],
        "exhausted": ps["exhausted"],
        "current_sample_id": ps["current_sample_id"],
        "sample_qualified": ps["sample_qualified"],
        "aliquots": ps["aliquots"],
        "resample": ps["resample"],
        "evidence": ps["evidence"],
    }


@app.post("/rounds/{round_id}/publications", status_code=201)
def publish(round_id: int, body: PublishIn, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """保存发布时刻的证据版本与完整结论快照。"""
    with transaction(conn):
        state = _round_state(conn, round_id)
        snapshot = {
            "round_id": round_id,
            "reach_verdict": state["reach_verdict"],
            "evidence_version": state["evidence_version"],
            "points": state["points"],
            "note": body.note,
        }
        cur = conn.execute(
            "INSERT INTO publications(round_id, evidence_version, reach_verdict, snapshot, published_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (round_id, state["evidence_version"], state["reach_verdict"],
             json.dumps(snapshot, ensure_ascii=False), utcnow_iso()),
        )
        return {
            "id": cur.lastrowid, "round_id": round_id,
            "evidence_version": state["evidence_version"],
            "reach_verdict": state["reach_verdict"],
            "superseded": False, "snapshot": snapshot,
        }


@app.get("/rounds/{round_id}/publications")
def list_publications(round_id: int, conn: sqlite3.Connection = Depends(get_conn)) -> list[dict[str, Any]]:
    _get(conn, "SELECT id FROM rounds WHERE id = ?", (round_id,))
    out = []
    for r in conn.execute(
        "SELECT * FROM publications WHERE round_id = ? ORDER BY id", (round_id,)
    ).fetchall():
        item = dict(r)
        item["superseded"] = bool(r["superseded"])
        item["snapshot"] = json.loads(r["snapshot"])
        out.append(item)
    return out


@app.get("/rounds/{round_id}/evidence-log")
def evidence_log(round_id: int, conn: sqlite3.Connection = Depends(get_conn)) -> list[dict[str, Any]]:
    _get(conn, "SELECT id FROM rounds WHERE id = ?", (round_id,))
    return [
        {**dict(r), "detail": json.loads(r["detail"])}
        for r in conn.execute(
            "SELECT * FROM evidence_log WHERE round_id = ? ORDER BY version", (round_id,)
        ).fetchall()
    ]


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}
