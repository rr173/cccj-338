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

from fastapi import Depends, FastAPI, Header, Request
from fastapi.responses import JSONResponse

from . import engine, packing, settlement, water
from .db import connect, init_db, transaction, utcnow_iso
from .errors import Conflict, DomainError, NotFound, Unprocessable
from .schemas import (
    BatchIn,
    ChainInvalidIn,
    ChargeImportIn,
    ConfirmReceivedIn,
    ConfirmUnpaidIn,
    CountLineIn,
    DeliveryRegisterIn,
    DepositIn,
    DisputeIn,
    DrawIn,
    EdgeIn,
    IntakeIn,
    InventoryCountIn,
    NoticeConfirmIn,
    PackingPlanIn,
    PointIn,
    PublishIn,
    ReachBindingIn,
    ReachIn,
    RecallIn,
    ReceiveResampleIn,
    RemittanceOrderIn,
    RequestAdjustIn,
    ResampleIn,
    ResolveDisputeIn,
    ResultIn,
    RoundIn,
    SampleIn,
    SettlementUnitIn,
    ShelterIn,
    SupplyAdjustIn,
    SupplyPointIn,
    TransferRegisterIn,
    WarehouseIn,
    WithdrawIn,
    WithdrawalRequestIn,
    PeriodIn,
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


def _suspend_on_verdict_change(conn: sqlite3.Connection, round_id: int, reason: str) -> list[int]:
    """证据变化后：若绑定轮次结论与 active 分配快照不同，暂停其未领取部分。"""
    return water.suspend_periods_on_round_change(conn, round_id, reason)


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
        suspended = _suspend_on_verdict_change(
            conn, round_id, f"point_added point={cur.lastrowid}"
        )
        return {"id": cur.lastrowid, "round_id": round_id, "code": body.code,
                "name": body.name, "suspended_period_ids": suspended}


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
        suspended = _suspend_on_verdict_change(
            conn, point["round_id"], f"resample_received request={request_id}"
        )
        return {
            "id": request_id, "point_id": req["point_id"], "status": "received",
            "new_sample_id": new_sample_id, "available_aliquots": body.aliquots,
            "suspended_period_ids": suspended,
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
        suspended = _suspend_on_verdict_change(
            conn, batch["round_id"], f"test_completed batch={batch_id} result={body.result}"
        )
        return {"id": batch_id, "status": "completed", "result": body.result,
                "suspended_period_ids": suspended}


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
        suspended = _suspend_on_verdict_change(
            conn, batch["round_id"], f"test_withdrawn batch={batch_id}"
        )
        return {"id": batch_id, "status": "withdrawn", "reason": body.reason,
                "suspended_period_ids": suspended}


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
        suspended = _suspend_on_verdict_change(
            conn, point["round_id"], f"chain_invalidated sample={sample_id}"
        )
        return {
            "sample_id": sample_id, "qualified": False,
            "voided_batches": affected, "reason": body.reason,
            "suspended_period_ids": suspended,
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


# =====================================================================
# 应急取水额度分配
# =====================================================================
# ----------------------------- 供水期建档 -----------------------------
@app.post("/supply-periods", status_code=201)
def create_period(body: PeriodIn, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    with transaction(conn):
        try:
            cur = conn.execute(
                "INSERT INTO supply_periods(code, name, created_at) VALUES (?, ?, ?)",
                (body.code, body.name, utcnow_iso()),
            )
        except sqlite3.IntegrityError as exc:
            raise Conflict(f"供水期编码已存在: {body.code}") from exc
        return {"id": cur.lastrowid, "code": body.code, "name": body.name, "status": "open"}


@app.get("/supply-periods")
def list_periods(conn: sqlite3.Connection = Depends(get_conn)) -> list[dict[str, Any]]:
    return [dict(r) for r in conn.execute(
        "SELECT * FROM supply_periods ORDER BY id"
    ).fetchall()]


@app.get("/supply-periods/{period_id}")
def get_period_detail(period_id: int, conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    return water.period_detail(conn, period_id)


@app.post("/supply-periods/{period_id}/reach-bindings", status_code=201)
def bind_reach(period_id: int, body: ReachBindingIn,
               conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    water.get_period(conn, period_id)
    with transaction(conn):
        water.assert_editable(conn, period_id)
        water.validate_reach_binding(conn, period_id, body.reach_id, body.round_id)
        conn.execute(
            "INSERT INTO period_reaches(period_id, reach_id, round_id, created_at) "
            "VALUES (?, ?, ?, ?)",
            (period_id, body.reach_id, body.round_id, utcnow_iso()),
        )
        return {"period_id": period_id, "reach_id": body.reach_id, "round_id": body.round_id}


@app.post("/supply-periods/{period_id}/edges", status_code=201)
def add_edge(period_id: int, body: EdgeIn,
             conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    water.get_period(conn, period_id)
    with transaction(conn):
        water.assert_editable(conn, period_id)
        water.validate_edge(conn, period_id, body.from_reach_id, body.to_reach_id)
        try:
            cur = conn.execute(
                "INSERT INTO period_edges(period_id, from_reach_id, to_reach_id, capacity, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (period_id, body.from_reach_id, body.to_reach_id, body.capacity, utcnow_iso()),
            )
        except sqlite3.IntegrityError as exc:
            raise Conflict("该输水边已存在") from exc
        return {"id": cur.lastrowid, "period_id": period_id,
                "from_reach_id": body.from_reach_id, "to_reach_id": body.to_reach_id,
                "capacity": body.capacity}


@app.post("/supply-periods/{period_id}/supply-points", status_code=201)
def add_supply_point(period_id: int, body: SupplyPointIn,
                     conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    water.get_period(conn, period_id)
    with transaction(conn):
        water.assert_editable(conn, period_id)
        if body.reach_id not in water._bound_reaches(conn, period_id):
            raise Unprocessable("供水点所在河段必须先绑定采样轮次")
        try:
            cur = conn.execute(
                "INSERT INTO supply_points(period_id, code, reach_id, amount, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (period_id, body.code, body.reach_id, body.amount, utcnow_iso()),
            )
        except sqlite3.IntegrityError as exc:
            raise Conflict(f"供水点编码已存在: {body.code}") from exc
        return {"id": cur.lastrowid, "period_id": period_id, "code": body.code,
                "reach_id": body.reach_id, "amount": body.amount}


@app.post("/supply-periods/{period_id}/requests", status_code=201)
def add_request(period_id: int, body: WithdrawalRequestIn,
                conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    # 申请不在冻结范围内：开始分配后仍可新增（同级按创建顺序），下次分配生效
    water.get_period(conn, period_id)
    with transaction(conn):
        if body.target_reach_id not in water._bound_reaches(conn, period_id):
            raise Unprocessable("取水目的河段必须先绑定采样轮次")
        try:
            cur = conn.execute(
                "INSERT INTO withdrawal_requests(period_id, code, target_reach_id, demand, "
                "priority, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                (period_id, body.code, body.target_reach_id, body.demand,
                 body.priority, utcnow_iso()),
            )
        except sqlite3.IntegrityError as exc:
            raise Conflict(f"取水申请编码已存在: {body.code}") from exc
        return {"id": cur.lastrowid, "period_id": period_id, "code": body.code,
                "target_reach_id": body.target_reach_id, "demand": body.demand,
                "priority": body.priority}


# ----------------------------- 运行期调整 -----------------------------
@app.patch("/supply-periods/{period_id}/supply-points/{point_id}")
def adjust_supply(period_id: int, point_id: int, body: SupplyAdjustIn,
                  conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    sp = _get(conn, "SELECT * FROM supply_points WHERE id = ? AND period_id = ?",
              (point_id, period_id))
    with transaction(conn):
        used = water._consumption(conn, period_id)[0].get(point_id, 0)
        if body.amount < used:
            raise Unprocessable(
                f"供水总量 {body.amount} 不能降到已实际消耗 {used} 以下"
            )
        conn.execute("UPDATE supply_points SET amount = ? WHERE id = ?",
                     (body.amount, point_id))
        suspended = water.suspend_active_allocations(
            conn, period_id, f"supply_adjusted point={point_id}"
        )
        return {"id": point_id, "amount": body.amount, "used": used,
                "suspended_allocation_ids": suspended}


@app.patch("/supply-periods/{period_id}/requests/{request_id}")
def adjust_request(period_id: int, request_id: int, body: RequestAdjustIn,
                   conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    req = _get(conn, "SELECT * FROM withdrawal_requests WHERE id = ? AND period_id = ?",
               (request_id, period_id))
    with transaction(conn):
        new_demand = body.demand if body.demand is not None else req["demand"]
        new_priority = body.priority if body.priority is not None else req["priority"]
        drawn = water._consumption(conn, period_id)[2].get(request_id, 0)
        if new_demand < drawn:
            raise Unprocessable(
                f"申请需求 {new_demand} 不能降到已实际领取 {drawn} 以下"
            )
        conn.execute(
            "UPDATE withdrawal_requests SET demand = ?, priority = ? WHERE id = ?",
            (new_demand, new_priority, request_id),
        )
        suspended = water.suspend_active_allocations(
            conn, period_id, f"request_adjusted request={request_id}"
        )
        return {"id": request_id, "demand": new_demand, "priority": new_priority,
                "drawn": drawn, "suspended_allocation_ids": suspended}


# ----------------------------- 分配与领取 -----------------------------
@app.post("/supply-periods/{period_id}/allocations", status_code=201)
def create_allocation(period_id: int,
                      conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    with transaction(conn):
        result = water.run_allocation(conn, period_id)
        out = water.allocation_detail(conn, result["allocation_id"])
        out["quotas"] = result["quotas"]
        return out


@app.post("/supply-periods/{period_id}/draws", status_code=201)
def draw_water(period_id: int, body: DrawIn,
               idempotency_key: str = Header(..., alias="Idempotency-Key",
                                             description="领取幂等键；同键重放返回原回执"),
               conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    with transaction(conn):
        detail, replayed = water.draw(
            conn, period_id, body.request_id, body.amount,
            idempotency_key, body.allocation_id,
        )
        detail["replayed"] = replayed
        return detail


# ----------------------------- 查询 -----------------------------
@app.get("/supply-periods/{period_id}/allocations/current")
def current_allocation(period_id: int,
                       conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    row = conn.execute(
        "SELECT id FROM allocations WHERE period_id = ? ORDER BY version DESC LIMIT 1",
        (period_id,),
    ).fetchone()
    if row is None:
        raise NotFound("供水期尚未产生任何分配版本")
    return water.allocation_detail(conn, row["id"])


@app.get("/supply-periods/{period_id}/allocations/{allocation_id}")
def get_allocation(period_id: int, allocation_id: int,
                   conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    detail = water.allocation_detail(conn, allocation_id)
    if detail["period_id"] != period_id:
        raise NotFound("分配版本不属于该供水期")
    return detail


@app.get("/supply-periods/{period_id}/utilization")
def get_utilization(period_id: int,
                    conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    return water.utilization_detail(conn, period_id)


@app.get("/supply-periods/{period_id}/safety")
def get_safety(period_id: int,
               conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    water.get_period(conn, period_id)
    return {"period_id": period_id, "compliance": water.compliance_snapshot(conn, period_id)}


@app.get("/supply-periods/{period_id}/receipts")
def get_receipts(period_id: int, request_id: int | None = None,
                 conn: sqlite3.Connection = Depends(get_conn)) -> list[dict[str, Any]]:
    return water.list_receipts(conn, period_id, request_id)


# =====================================================================
# 输水费用结算（费用导入 / 争议处理 / 汇款指令 / 结算资金）
#
# 所有变动请求均须带请求头 Idempotency-Key：同键同内容重放原响应，
# 同键异内容报 409；所有写操作在同一事务内串行生效。
# =====================================================================
IdemKey = Header(..., alias="Idempotency-Key", description="变动请求幂等键；同键重放返回原响应")


# ----------------------------- 结算单位与资金 -----------------------------
@app.post("/settlement/units", status_code=201)
def create_settlement_unit(body: SettlementUnitIn,
                           idempotency_key: str = IdemKey,
                           conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    with transaction(conn):
        return settlement.idempotent(
            conn, idempotency_key, "POST /settlement/units", body.model_dump(),
            lambda: settlement.create_unit(conn, body.code, body.name),
        )


@app.get("/settlement/units")
def list_settlement_units(conn: sqlite3.Connection = Depends(get_conn)) -> list[dict[str, Any]]:
    return settlement.list_units(conn)


@app.get("/settlement/units/{unit_id}")
def get_unit_funds(unit_id: int,
                   conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """按单位查可用资金与在途占用（含入金/已收/已付累计）。"""
    return settlement.unit_funds(conn, unit_id)


@app.post("/settlement/deposits", status_code=201)
def create_deposit(body: DepositIn,
                   idempotency_key: str = IdemKey,
                   conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """单位登记追加已缴存的结算资金；外部流水号全局唯一。"""
    with transaction(conn):
        return settlement.idempotent(
            conn, idempotency_key, "POST /settlement/deposits", body.model_dump(),
            lambda: settlement.register_deposit(
                conn, body.unit_id, body.amount, body.external_ref, body.note),
        )


@app.get("/settlement/deposits")
def list_deposits(unit_id: int | None = None,
                  conn: sqlite3.Connection = Depends(get_conn)) -> list[dict[str, Any]]:
    return settlement.list_deposits(conn, unit_id)


# ----------------------------- 费用导入 -----------------------------
@app.post("/settlement/charge-imports", status_code=201)
def import_charges(body: ChargeImportIn,
                   idempotency_key: str = IdemKey,
                   conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """把一张已有领取回执导入为费用：每条实际水路上每条经过的边各一条。

    一张回执只入账一次；重复导入内容一致返回原费用（核对），不一致报 409。
    """
    payload = body.model_dump()
    with transaction(conn):
        return settlement.idempotent(
            conn, idempotency_key, "POST /settlement/charge-imports", payload,
            lambda: settlement.import_charges(
                conn, body.receipt_id, body.payer_unit_id,
                [e.model_dump() for e in body.edge_rates]),
        )


@app.get("/settlement/charge-imports/{import_id}")
def get_charge_import(import_id: int,
                      conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    return settlement.get_import(conn, import_id)


# ----------------------------- 费用查询 -----------------------------
@app.get("/settlement/charges")
def list_charges(receipt_id: int | None = None,
                 period_id: int | None = None,
                 payer_unit_id: int | None = None,
                 payee_unit_id: int | None = None,
                 status: str | None = None,
                 conn: sqlite3.Connection = Depends(get_conn)) -> list[dict[str, Any]]:
    """费用列表（按回执/供水期/现认定收付款单位/状态过滤），含认定方向核对数。"""
    return settlement.list_charges(conn, receipt_id, period_id,
                                   payer_unit_id, payee_unit_id, status)


@app.get("/settlement/charges/{charge_id}")
def get_charge(charge_id: int,
               conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """费用详情：原水路、现认定、各单位对的应付/到账/在途/待结、争议与汇款记录。"""
    return settlement.charge_detail(conn, charge_id)


@app.get("/settlement/pairs/{ux}/{uy}")
def get_pair_summary(ux: int, uy: int,
                     conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """按单位对汇总：该对之间每条费用的应付/实际到账/在途/待结与合计。"""
    return settlement.pair_summary(conn, ux, uy)


# ----------------------------- 争议 -----------------------------
@app.post("/settlement/charges/{charge_id}/disputes", status_code=201)
def open_dispute(charge_id: int, body: DisputeIn,
                 idempotency_key: str = IdemKey,
                 conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """对费用提出争议：立即暂停该费用的新汇款（在途指令不受影响）。"""
    with transaction(conn):
        return settlement.idempotent(
            conn, idempotency_key, f"POST /settlement/charges/{charge_id}/disputes",
            {"charge_id": charge_id, **body.model_dump()},
            lambda: settlement.open_dispute(conn, charge_id, body.reason),
        )


@app.post("/settlement/disputes/{dispute_id}/resolve")
def resolve_dispute(dispute_id: int, body: ResolveDisputeIn,
                    idempotency_key: str = IdemKey,
                    conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """处理争议：确认原费用 / 改金额（含归零）/ 改为另一组收付款单位，并记录原因。"""
    with transaction(conn):
        return settlement.idempotent(
            conn, idempotency_key, f"POST /settlement/disputes/{dispute_id}/resolve",
            {"dispute_id": dispute_id, **body.model_dump()},
            lambda: settlement.resolve_dispute(
                conn, dispute_id, body.reason, body.new_amount,
                body.new_payer_unit_id, body.new_payee_unit_id),
        )


# ----------------------------- 汇款指令 -----------------------------
@app.post("/settlement/orders", status_code=201)
def register_order(body: RemittanceOrderIn,
                   idempotency_key: str = IdemKey,
                   conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """合开汇款指令：同一付款方/收款方、若干费用各自部分金额。

    登记成功即在途并占用付款方可用资金；费用与资金占用随整张指令一起
    生效或一起失败。
    """
    with transaction(conn):
        return settlement.idempotent(
            conn, idempotency_key, "POST /settlement/orders", body.model_dump(),
            lambda: settlement.register_order(
                conn, body.payer_unit_id, body.payee_unit_id,
                [line.model_dump() for line in body.lines], body.note),
        )


@app.get("/settlement/orders")
def list_orders(unit_id: int | None = None, status: str | None = None,
                conn: sqlite3.Connection = Depends(get_conn)) -> list[dict[str, Any]]:
    return settlement.list_orders(conn, unit_id, status)


@app.get("/settlement/orders/{order_id}")
def get_order(order_id: int,
              conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    return settlement.order_detail(conn, order_id)


@app.post("/settlement/orders/{order_id}/confirm-received")
def confirm_order_received(order_id: int, body: ConfirmReceivedIn,
                           idempotency_key: str = IdemKey,
                           conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """凭外部流水号确认整张到账（终态）：所占金额成为收款方可用资金。"""
    with transaction(conn):
        return settlement.idempotent(
            conn, idempotency_key,
            f"POST /settlement/orders/{order_id}/confirm-received",
            {"order_id": order_id, **body.model_dump()},
            lambda: settlement.confirm_received(conn, order_id, body.external_ref),
        )


@app.post("/settlement/orders/{order_id}/confirm-unpaid")
def confirm_order_unpaid(order_id: int, body: ConfirmUnpaidIn,
                         idempotency_key: str = IdemKey,
                         conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """确认未付款（终态）：占用释放回付款方。"""
    with transaction(conn):
        return settlement.idempotent(
            conn, idempotency_key,
            f"POST /settlement/orders/{order_id}/confirm-unpaid",
            {"order_id": order_id, **body.model_dump()},
            lambda: settlement.confirm_unpaid(conn, order_id, body.note),
        )


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


# =====================================================================
# 装桶批次与召回（领水后装桶 → 多仓中转 → 安置点签收）
#
# 变动请求均须带请求头 Idempotency-Key：同一文档重送返回原记录，
# 同键不同内容报 409；所有写操作在同一事务内串行生效。
# =====================================================================
PackKey = Header(..., alias="Idempotency-Key", description="变动请求幂等键；重送返回原记录")


@app.post("/packing-plans", status_code=201)
def create_packing_plan(body: PackingPlanIn,
                        idempotency_key: str = PackKey,
                        conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """建仓配计划：统一每桶水量。"""
    with transaction(conn):
        return packing.idempotent(
            conn, idempotency_key, "POST /packing-plans", body.model_dump(),
            lambda: packing.create_plan(conn, body.code, body.name,
                                       body.litres_per_bucket),
        )


@app.get("/packing-plans")
def list_packing_plans(conn: sqlite3.Connection = Depends(get_conn)) -> list[dict[str, Any]]:
    return packing.list_plans(conn)


@app.get("/packing-plans/{plan_id}")
def get_packing_plan(plan_id: int,
                     conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    return packing.plan_detail(conn, plan_id)


@app.post("/packing-plans/{plan_id}/warehouses", status_code=201)
def create_warehouse(plan_id: int, body: WarehouseIn,
                     idempotency_key: str = PackKey,
                     conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    with transaction(conn):
        return packing.idempotent(
            conn, idempotency_key, f"POST /packing-plans/{plan_id}/warehouses",
            body.model_dump(),
            lambda: packing.add_warehouse(conn, plan_id, body.code, body.name),
        )


@app.post("/packing-plans/{plan_id}/shelters", status_code=201)
def create_shelter(plan_id: int, body: ShelterIn,
                   idempotency_key: str = PackKey,
                   conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    with transaction(conn):
        return packing.idempotent(
            conn, idempotency_key, f"POST /packing-plans/{plan_id}/shelters",
            body.model_dump(),
            lambda: packing.add_shelter(conn, plan_id, body.code, body.name),
        )


@app.post("/packing-plans/{plan_id}/intakes", status_code=201)
def create_intake(plan_id: int, body: IntakeIn,
                  idempotency_key: str = PackKey,
                  conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """装桶入库：关联已有实领回执，累计用水量不得超过回执实领量。"""
    with transaction(conn):
        return packing.idempotent(
            conn, idempotency_key, f"POST /packing-plans/{plan_id}/intakes",
            body.model_dump(),
            lambda: packing.create_intake(
                conn, plan_id, body.code, body.receipt_id,
                body.warehouse_id, body.buckets),
        )


@app.get("/packing-plans/{plan_id}/batches")
def list_batches(plan_id: int,
                 conn: sqlite3.Connection = Depends(get_conn)) -> list[dict[str, Any]]:
    return packing.list_batches(conn, plan_id)


@app.post("/packing-plans/{plan_id}/transfers", status_code=201)
def register_transfer(plan_id: int, body: TransferRegisterIn,
                      idempotency_key: str = PackKey,
                      conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """登记仓间调拨（草稿）；双方确认后受理。"""
    with transaction(conn):
        return packing.idempotent(
            conn, idempotency_key, f"POST /packing-plans/{plan_id}/transfers",
            body.model_dump(),
            lambda: packing.register_transfer(
                conn, plan_id, body.code, body.from_warehouse_id,
                body.to_warehouse_id, body.buckets),
        )


@app.post("/packing-plans/{plan_id}/transfers/{transfer_id}/accept")
def accept_transfer(plan_id: int, transfer_id: int,
                    idempotency_key: str = PackKey,
                    conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """双方确认受理：同时记扣库与入仓；库存不足拒绝。"""
    with transaction(conn):
        return packing.idempotent(
            conn, idempotency_key,
            f"POST /packing-plans/{plan_id}/transfers/{transfer_id}/accept",
            {"transfer_id": transfer_id},
            lambda: packing.accept_transfer(conn, plan_id, transfer_id),
        )


@app.post("/packing-plans/{plan_id}/deliveries", status_code=201)
def register_delivery(plan_id: int, body: DeliveryRegisterIn,
                      idempotency_key: str = PackKey,
                      conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """登记安置点交付（草稿）；签收后受理。"""
    with transaction(conn):
        return packing.idempotent(
            conn, idempotency_key, f"POST /packing-plans/{plan_id}/deliveries",
            body.model_dump(),
            lambda: packing.register_delivery(
                conn, plan_id, body.code, body.warehouse_id,
                body.shelter_id, body.buckets),
        )


@app.post("/packing-plans/{plan_id}/deliveries/{delivery_id}/sign")
def sign_delivery(plan_id: int, delivery_id: int,
                  idempotency_key: str = PackKey,
                  conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """安置点签收受理：同时记扣发出仓；库存不足拒绝。"""
    with transaction(conn):
        return packing.idempotent(
            conn, idempotency_key,
            f"POST /packing-plans/{plan_id}/deliveries/{delivery_id}/sign",
            {"delivery_id": delivery_id},
            lambda: packing.sign_delivery(conn, plan_id, delivery_id),
        )


@app.post("/packing-plans/{plan_id}/recalls", status_code=201)
def create_recall(plan_id: int, body: RecallIn,
                  idempotency_key: str = PackKey,
                  conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """通知召回某装桶批次：立即重算封存仓与待通知签收单。"""
    with transaction(conn):
        return packing.idempotent(
            conn, idempotency_key, f"POST /packing-plans/{plan_id}/recalls",
            body.model_dump(),
            lambda: packing.register_recall(conn, plan_id, body.batch_id, body.reason),
        )


@app.get("/packing-plans/{plan_id}/recalls")
def list_recalls(plan_id: int,
                 conn: sqlite3.Connection = Depends(get_conn)) -> list[dict[str, Any]]:
    return packing.list_recalls(conn, plan_id)


@app.post("/packing-plans/{plan_id}/inventory-counts", status_code=201)
def create_inventory_count(plan_id: int, body: InventoryCountIn,
                           idempotency_key: str = PackKey,
                           conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """补登盘点：锚定某笔记账之后，与全部已有记录相容才采纳。"""
    with transaction(conn):
        return packing.idempotent(
            conn, idempotency_key, f"POST /packing-plans/{plan_id}/inventory-counts",
            body.model_dump(),
            lambda: packing.register_count(
                conn, plan_id, body.after_event_id, body.counted_at,
                [ln.model_dump() for ln in body.lines]),
        )


@app.get("/packing-plans/{plan_id}/inventory-counts")
def list_inventory_counts(plan_id: int,
                          conn: sqlite3.Connection = Depends(get_conn)) -> list[dict[str, Any]]:
    return packing.list_counts(conn, plan_id)


@app.get("/packing-plans/{plan_id}/recall-disposal")
def recall_disposal(plan_id: int,
                    conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """召回处置查询：哪些仓必须暂停出库、哪些签收单待通知/已确认/无需通知。"""
    return packing.disposal(conn, plan_id)


@app.post("/packing-plans/{plan_id}/recall-notices/{notice_id}/confirm")
def confirm_recall_notice(plan_id: int, notice_id: int, body: NoticeConfirmIn,
                          idempotency_key: str = PackKey,
                          conn: sqlite3.Connection = Depends(get_conn)) -> dict[str, Any]:
    """登记安置点已确认收到召回通知。"""
    with transaction(conn):
        return packing.idempotent(
            conn, idempotency_key,
            f"POST /packing-plans/{plan_id}/recall-notices/{notice_id}/confirm",
            {"notice_id": notice_id, **body.model_dump()},
            lambda: packing.confirm_notice(conn, plan_id, notice_id, body.note),
        )
