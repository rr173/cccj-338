"""应急取水的服务层：装载供水期状态、达标快照、分配与领取事务逻辑。

本模块只负责"库 ↔ 纯函数引擎"之间的编排：

- 历史回执（``draw_receipts`` + ``draw_flow_paths`` +
  ``draw_flow_path_edges``）是不可变事实，供水点剩余量、边剩余容量、
  各申请已领量全部从回执实时累计；
- 达标资格通过既有采样引擎 :func:`app.engine.compute_round_state` 现算，
  不持久化结论；分配时保存安全快照，领取时再核对一次，资格变化即暂停；
- 所有写操作在调用方给出的 ``BEGIN IMMEDIATE`` 事务内执行，配合 SQLite
  单写者模型串行化并发的领取、改判、调整与重新分配。
"""
from __future__ import annotations

import json
import sqlite3
from typing import Any

from . import allocation as al
from . import engine
from .db import utcnow_iso
from .errors import Conflict, Infeasible, NotFound, Unprocessable

# --------------------------------------------------------------------- 基础读取
def _row(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> sqlite3.Row:
    row = conn.execute(sql, params).fetchone()
    if row is None:
        raise NotFound("资源不存在")
    return row


def get_period(conn: sqlite3.Connection, period_id: int) -> sqlite3.Row:
    return _row(conn, "SELECT * FROM supply_periods WHERE id = ?", (period_id,))


def _period_started(conn: sqlite3.Connection, period_id: int) -> bool:
    return get_period(conn, period_id)["started_at"] is not None


def assert_editable(conn: sqlite3.Connection, period_id: int) -> None:
    """首次分配后网、边容量、供水点与轮次绑定固定。"""
    if _period_started(conn, period_id):
        raise Conflict("供水期已开始分配，输水网/边容量/供水点/轮次绑定已固定，不可变更")


def _load_round_rows_lite(conn: sqlite3.Connection, round_id: int) -> dict[str, Any]:
    """只装载结论重算所需的轮次数据（复用既有引擎）。"""
    points = conn.execute(
        "SELECT * FROM points WHERE round_id = ? ORDER BY id", (round_id,)
    ).fetchall()
    point_ids = [p["id"] for p in points]
    if point_ids:
        ph = ",".join("?" for _ in point_ids)
        samples = conn.execute(
            f"SELECT * FROM samples WHERE point_id IN ({ph}) ORDER BY id", point_ids
        ).fetchall()
        resamples = conn.execute(
            f"SELECT * FROM resample_requests WHERE point_id IN ({ph}) ORDER BY id", point_ids
        ).fetchall()
        batches = conn.execute(
            "SELECT * FROM test_batches WHERE round_id = ? ORDER BY id", (round_id,)
        ).fetchall()
        batch_ids = [b["id"] for b in batches]
        if batch_ids:
            bph = ",".join("?" for _ in batch_ids)
            items = conn.execute(
                f"SELECT * FROM test_items WHERE batch_id IN ({bph}) ORDER BY id", batch_ids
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


def round_compliant(conn: sqlite3.Connection, round_id: int) -> bool:
    """绑定轮次当前结论是否为达标（compliant）。待定/超标均视为不达标。"""
    _row(conn, "SELECT id FROM rounds WHERE id = ?", (round_id,))
    state = engine.compute_round_state(_load_round_rows_lite(conn, round_id))
    return state["reach_verdict"] == engine.COMPLIANT


def compliance_snapshot(conn: sqlite3.Connection, period_id: int) -> dict[str, Any]:
    """当前各绑定河段的达标情况（同时作为分配快照与暂停判断依据）。"""
    bindings = conn.execute(
        "SELECT * FROM period_reaches WHERE period_id = ? ORDER BY reach_id", (period_id,)
    ).fetchall()
    snap: dict[str, Any] = {}
    for b in bindings:
        state = engine.compute_round_state(_load_round_rows_lite(conn, b["round_id"]))
        snap[str(b["reach_id"])] = {
            "round_id": b["round_id"],
            "verdict": state["reach_verdict"],
            "compliant": state["reach_verdict"] == engine.COMPLIANT,
        }
    return snap


def _consumption(conn: sqlite3.Connection, period_id: int) -> tuple[dict[int, int], dict[int, int], dict[int, int]]:
    """从不可变回执累计：供水点已发、边已过水量、申请已领量。"""
    supply_used: dict[int, int] = {}
    edge_used: dict[int, int] = {}
    drawn: dict[int, int] = {}
    receipts = conn.execute(
        "SELECT id, request_id, amount FROM draw_receipts WHERE period_id = ?", (period_id,)
    ).fetchall()
    for r in receipts:
        drawn[r["request_id"]] = drawn.get(r["request_id"], 0) + r["amount"]
    paths = conn.execute(
        "SELECT id, supply_point_id, volume FROM draw_flow_paths WHERE period_id = ?",
        (period_id,),
    ).fetchall()
    for p in paths:
        supply_used[p["supply_point_id"]] = supply_used.get(p["supply_point_id"], 0) + p["volume"]
        for pe in conn.execute(
            "SELECT edge_id FROM draw_flow_path_edges WHERE path_id = ? ORDER BY position", (p["id"],)
        ).fetchall():
            edge_used[pe["edge_id"]] = edge_used.get(pe["edge_id"], 0) + p["volume"]
    return supply_used, edge_used, drawn


def _build_network(
    conn: sqlite3.Connection, period_id: int
) -> tuple[list[al.Edge], list[al.Supply], list[al.Request], dict[int, int], dict[int, int], dict[int, int]]:
    supply_used, edge_used, drawn = _consumption(conn, period_id)
    edges: list[al.Edge] = []
    for e in conn.execute(
        "SELECT * FROM period_edges WHERE period_id = ? ORDER BY id", (period_id,)
    ).fetchall():
        edges.append(al.Edge(
            id=e["id"], fr=e["from_reach_id"], to=e["to_reach_id"],
            capacity=e["capacity"] - edge_used.get(e["id"], 0),
        ))
    supplies: list[al.Supply] = []
    for s in conn.execute(
        "SELECT * FROM supply_points WHERE period_id = ? ORDER BY id", (period_id,)
    ).fetchall():
        supplies.append(al.Supply(
            id=s["id"], reach_id=s["reach_id"],
            amount=s["amount"] - supply_used.get(s["id"], 0),
        ))
    requests: list[al.Request] = []
    for i, r in enumerate(conn.execute(
        "SELECT * FROM withdrawal_requests WHERE period_id = ? "
        "ORDER BY priority ASC, id ASC", (period_id,)
    ).fetchall()):
        requests.append(al.Request(
            id=r["id"], target_reach_id=r["target_reach_id"], demand=r["demand"],
            drawn=drawn.get(r["id"], 0), order=i,
        ))
    return edges, supplies, requests, supply_used, edge_used, drawn


def _bound_reaches(conn: sqlite3.Connection, period_id: int) -> set[int]:
    return {
        b["reach_id"] for b in conn.execute(
            "SELECT reach_id FROM period_reaches WHERE period_id = ?", (period_id,)
        ).fetchall()
    }


# --------------------------------------------------------------------- 暂停
def suspend_active_allocations(
    conn: sqlite3.Connection, period_id: int, reason: str
) -> list[int]:
    """把供水期下所有 active 分配置为 suspended（已暂停/已替换的不动）。"""
    rows = conn.execute(
        "SELECT id FROM allocations WHERE period_id = ? AND status = 'active' ORDER BY id",
        (period_id,),
    ).fetchall()
    ids = [r["id"] for r in rows]
    for aid in ids:
        conn.execute(
            "UPDATE allocations SET status = 'suspended', suspend_reason = ? WHERE id = ?",
            (reason, aid),
        )
    return ids


def suspend_periods_on_round_change(conn: sqlite3.Connection, round_id: int, reason: str) -> list[int]:
    """检验操作导致绑定轮次结论变化时，暂停相关供水期的未领取部分。

    只在结论确实变化时暂停（以分配快照中的 verdict 与当前 verdict 比较）。
    """
    state = engine.compute_round_state(_load_round_rows_lite(conn, round_id))
    current = state["reach_verdict"]
    affected: list[int] = []
    bindings = conn.execute(
        "SELECT period_id, reach_id FROM period_reaches WHERE round_id = ?", (round_id,)
    ).fetchall()
    for b in bindings:
        period_id = b["period_id"]
        for a in conn.execute(
            "SELECT id, safety_snapshot FROM allocations "
            "WHERE period_id = ? AND status = 'active'", (period_id,)
        ).fetchall():
            snap = json.loads(a["safety_snapshot"])
            # 快照以河段 id 为键，先定位该轮次绑定的河段
            old = snap.get(str(b["reach_id"]))
            old_verdict = old["verdict"] if old else None
            if old_verdict is not None and old_verdict != current:
                suspend_active_allocations(conn, period_id, reason)
                affected.append(period_id)
                break
    return affected


# --------------------------------------------------------------------- 分配
def run_allocation(conn: sqlite3.Connection, period_id: int) -> dict[str, Any]:
    """创建一个新分配版本：旧版未领取承诺被替换（superseded），已领事实保留。"""
    get_period(conn, period_id)
    snap = compliance_snapshot(conn, period_id)
    compliant_reaches = {int(k) for k, v in snap.items() if v["compliant"]}
    edges, supplies, requests, _su, _eu, drawn = _build_network(conn, period_id)
    al.assert_dag(edges)

    # 守恒兜底：剩余容量/水量不得为负（正常事务下不会发生）
    if any(e.capacity < 0 for e in edges) or any(s.amount < 0 for s in supplies):
        raise Infeasible("历史回执已超过供水点或边容量（数据异常），无法分配")

    quotas = al.allocate(edges, supplies, requests, compliant_reaches)

    version_row = conn.execute(
        "SELECT COALESCE(MAX(version), 0) + 1 AS v FROM allocations WHERE period_id = ?",
        (period_id,),
    ).fetchone()
    version = int(version_row["v"])
    cur = conn.execute(
        "INSERT INTO allocations(period_id, version, status, safety_snapshot, created_at) "
        "VALUES (?, ?, 'active', ?, ?)",
        (period_id, version, json.dumps(snap, ensure_ascii=False), utcnow_iso()),
    )
    allocation_id = cur.lastrowid
    for req in requests:
        conn.execute(
            "INSERT INTO allocation_entries(allocation_id, request_id, quota) VALUES (?, ?, ?)",
            (allocation_id, req.id, quotas[req.id]),
        )
    # 替换旧版尚未领取的承诺；已领回执不变
    conn.execute(
        "UPDATE allocations SET status = 'superseded', "
        "suspend_reason = COALESCE(suspend_reason, '') || ? "
        "WHERE period_id = ? AND id <> ? AND status IN ('active', 'suspended')",
        (f"superseded by v{version}; ", period_id, allocation_id),
    )
    # 首次分配即冻结网络配置
    conn.execute(
        "UPDATE supply_periods SET started_at = COALESCE(started_at, ?) WHERE id = ?",
        (utcnow_iso(), period_id),
    )
    return {"allocation_id": allocation_id, "version": version, "quotas": quotas,
            "snapshot": snap, "drawn": drawn}


# --------------------------------------------------------------------- 领取
def draw(
    conn: sqlite3.Connection,
    period_id: int,
    request_id: int,
    amount: int,
    idempotency_key: str,
    allocation_id: int | None,
) -> tuple[dict[str, Any], bool]:
    """执行一次领取，返回（回执, 是否为重放）。

    同幂等键重试：内容一致返回原回执（即使其后已重新分配）；同键异内容 409。
    """
    get_period(conn, period_id)
    # 幂等键优先：响应丢失后的重试必须先命中原回执
    existing = conn.execute(
        "SELECT * FROM draw_receipts WHERE period_id = ? AND idempotency_key = ?",
        (period_id, idempotency_key),
    ).fetchone()
    if existing is not None:
        if (existing["request_id"] != request_id or existing["amount"] != amount
                or (allocation_id is not None and existing["allocation_id"] != allocation_id)):
            raise Conflict("幂等键已存在但请求内容不同（冲突）")
        return _receipt_detail(conn, existing), True

    active = conn.execute(
        "SELECT * FROM allocations WHERE period_id = ? AND status = 'active' ORDER BY version DESC",
        (period_id,),
    ).fetchone()
    if active is None:
        raise Conflict("当前没有可领取的 active 分配（未分配或已暂停，请重新分配后再领取）")
    if allocation_id is not None and allocation_id != active["id"]:
        target = conn.execute(
            "SELECT * FROM allocations WHERE id = ? AND period_id = ?",
            (allocation_id, period_id),
        ).fetchone()
        if target is None:
            raise NotFound("指定的分配版本不存在")
        raise Conflict(
            f"分配版本 v{target['version']} 状态为 {target['status']}，旧版本的新领取拒绝；"
            f"请使用当前 active 版本 v{active['version']}"
        )

    # 领取前再核对一次达标资格：资格变化在检验接口已暂停，这里兜底
    snap = json.loads(active["safety_snapshot"])
    current_snap = compliance_snapshot(conn, period_id)
    if any(current_snap[k]["verdict"] != snap[k]["verdict"] for k in snap):
        suspend_active_allocations(conn, period_id, "领取时核对发现达标资格变化")
        raise Conflict("绑定河段达标资格已变化，未领取部分已暂停，请重新分配后再领取")

    compliant_reaches = {int(k) for k, v in current_snap.items() if v["compliant"]}
    edges, supplies, requests, _su, _eu, _drawn = _build_network(conn, period_id)
    req = next((r for r in requests if r.id == request_id), None)
    if req is None:
        raise NotFound("取水申请不存在或不属于本供水期")
    entries = {
        e["request_id"]: e["quota"]
        for e in conn.execute(
            "SELECT request_id, quota FROM allocation_entries WHERE allocation_id = ?",
            (active["id"],),
        ).fetchall()
    }
    if request_id not in entries:
        raise NotFound("当前分配版本中没有该申请的额度条目")

    try:
        paths, basis = al.plan_receipt(
            edges, supplies, requests, entries, request_id, amount, compliant_reaches
        )
    except al.InfeasibleError as exc:
        raise Infeasible(str(exc)) from exc

    now = utcnow_iso()
    try:
        rc = conn.execute(
            "INSERT INTO draw_receipts(period_id, request_id, allocation_id, idempotency_key, "
            "amount, detail, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (period_id, request_id, active["id"], idempotency_key, amount,
             json.dumps({}, ensure_ascii=False), now),
        )
    except sqlite3.IntegrityError as exc:
        # 兜底：同幂等键并发（正常已被进程内写锁串行化）
        raise Conflict("幂等键已存在（同键请求并发冲突）") from exc
    receipt_id = rc.lastrowid
    path_payload: list[dict[str, Any]] = []
    for p in paths:
        pc = conn.execute(
            "INSERT INTO draw_flow_paths(period_id, receipt_id, supply_point_id, volume) "
            "VALUES (?, ?, ?, ?)",
            (period_id, receipt_id, p.supply_point_id, p.volume),
        )
        path_id = pc.lastrowid
        for position, edge_id in enumerate(p.edge_ids):
            conn.execute(
                "INSERT INTO draw_flow_path_edges(path_id, edge_id, position) VALUES (?, ?, ?)",
                (path_id, edge_id, position),
            )
        path_payload.append({
            "supply_point_id": p.supply_point_id,
            "edge_ids": p.edge_ids,
            "volume": p.volume,
        })

    detail = {
        "receipt_id": receipt_id,
        "period_id": period_id,
        "request_id": request_id,
        "allocation_id": active["id"],
        "allocation_version": active["version"],
        "idempotency_key": idempotency_key,
        "amount": amount,
        "paths": path_payload,
        "feasibility_basis": basis,
        "created_at": now,
    }
    conn.execute("UPDATE draw_receipts SET detail = ? WHERE id = ?",
                 (json.dumps(detail, ensure_ascii=False), receipt_id))
    return detail, False


def _receipt_detail(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    detail = json.loads(row["detail"])
    if detail:
        return detail
    # 兜底：旧数据 detail 为空时从路径表重放
    paths = []
    for p in conn.execute(
        "SELECT * FROM draw_flow_paths WHERE receipt_id = ? ORDER BY id", (row["id"],)
    ).fetchall():
        edge_ids = [
            pe["edge_id"] for pe in conn.execute(
                "SELECT edge_id FROM draw_flow_path_edges WHERE path_id = ? ORDER BY position",
                (p["id"],),
            ).fetchall()
        ]
        paths.append({"supply_point_id": p["supply_point_id"], "edge_ids": edge_ids,
                      "volume": p["volume"]})
    return {
        "receipt_id": row["id"], "period_id": row["period_id"],
        "request_id": row["request_id"], "allocation_id": row["allocation_id"],
        "idempotency_key": row["idempotency_key"], "amount": row["amount"],
        "paths": paths, "created_at": row["created_at"],
    }


# --------------------------------------------------------------------- 查询
def period_detail(conn: sqlite3.Connection, period_id: int) -> dict[str, Any]:
    period = dict(get_period(conn, period_id))
    period["bindings"] = [dict(b) for b in conn.execute(
        "SELECT * FROM period_reaches WHERE period_id = ? ORDER BY reach_id", (period_id,)
    ).fetchall()]
    period["edges"] = [dict(e) for e in conn.execute(
        "SELECT * FROM period_edges WHERE period_id = ? ORDER BY id", (period_id,)
    ).fetchall()]
    period["supply_points"] = [dict(s) for s in conn.execute(
        "SELECT * FROM supply_points WHERE period_id = ? ORDER BY id", (period_id,)
    ).fetchall()]
    period["requests"] = [dict(r) for r in conn.execute(
        "SELECT * FROM withdrawal_requests WHERE period_id = ? ORDER BY priority, id",
        (period_id,),
    ).fetchall()]
    period["allocations"] = [
        {"id": a["id"], "version": a["version"], "status": a["status"],
         "suspend_reason": a["suspend_reason"], "created_at": a["created_at"]}
        for a in conn.execute(
            "SELECT * FROM allocations WHERE period_id = ? ORDER BY version", (period_id,)
        ).fetchall()
    ]
    return period


def allocation_detail(conn: sqlite3.Connection, allocation_id: int) -> dict[str, Any]:
    a = _row(conn, "SELECT * FROM allocations WHERE id = ?", (allocation_id,))
    period_id = a["period_id"]
    supply_used, edge_used, drawn = _consumption(conn, period_id)
    entries = []
    for e in conn.execute(
        "SELECT e.*, r.code AS request_code, r.target_reach_id, r.demand, r.priority "
        "FROM allocation_entries e JOIN withdrawal_requests r ON r.id = e.request_id "
        "WHERE e.allocation_id = ? ORDER BY r.priority, r.id", (allocation_id,)
    ).fetchall():
        got = drawn.get(e["request_id"], 0)
        entries.append({
            "request_id": e["request_id"],
            "request_code": e["request_code"],
            "target_reach_id": e["target_reach_id"],
            "priority": e["priority"],
            "demand": e["demand"],
            "quota": e["quota"],                       # 本期可领总额度
            "drawn": got,                              # 已领取（不可撤回下限）
            "claimable_remaining": e["quota"] - got,   # 尚可领取
            "shortfall": max(0, e["demand"] - e["quota"]),  # 缺额
        })
    # 核对依据：供水点与边的本期总量、已耗、剩余
    supplies = []
    for s in conn.execute(
        "SELECT * FROM supply_points WHERE period_id = ? ORDER BY id", (period_id,)
    ).fetchall():
        used = supply_used.get(s["id"], 0)
        supplies.append({"supply_point_id": s["id"], "code": s["code"],
                         "reach_id": s["reach_id"], "amount": s["amount"],
                         "used": used, "remaining": s["amount"] - used})
    edges = []
    for ed in conn.execute(
        "SELECT * FROM period_edges WHERE period_id = ? ORDER BY id", (period_id,)
    ).fetchall():
        used = edge_used.get(ed["id"], 0)
        edges.append({"edge_id": ed["id"], "from_reach_id": ed["from_reach_id"],
                      "to_reach_id": ed["to_reach_id"], "capacity": ed["capacity"],
                      "used": used, "remaining": ed["capacity"] - used})
    return {
        "allocation_id": allocation_id,
        "period_id": period_id,
        "version": a["version"],
        "status": a["status"],
        "suspend_reason": a["suspend_reason"],
        "safety_snapshot": json.loads(a["safety_snapshot"]),
        "entries": entries,
        "supplies": supplies,
        "edges": edges,
        "created_at": a["created_at"],
    }


def utilization_detail(conn: sqlite3.Connection, period_id: int) -> dict[str, Any]:
    """按申请区分需求/已领取/尚可领取/缺额，并给出供水与边容量核对依据。"""
    get_period(conn, period_id)
    active = conn.execute(
        "SELECT id FROM allocations WHERE period_id = ? AND status = 'active' "
        "ORDER BY version DESC LIMIT 1", (period_id,),
    ).fetchone()
    supply_used, edge_used, drawn = _consumption(conn, period_id)
    quotas: dict[int, int] = {}
    allocation_id = None
    if active is not None:
        allocation_id = active["id"]
        quotas = {
            e["request_id"]: e["quota"]
            for e in conn.execute(
                "SELECT request_id, quota FROM allocation_entries WHERE allocation_id = ?",
                (allocation_id,),
            ).fetchall()
        }
    requests_out = []
    for r in conn.execute(
        "SELECT * FROM withdrawal_requests WHERE period_id = ? ORDER BY priority, id",
        (period_id,),
    ).fetchall():
        got = drawn.get(r["id"], 0)
        quota = quotas.get(r["id"])
        requests_out.append({
            "request_id": r["id"], "code": r["code"],
            "target_reach_id": r["target_reach_id"], "priority": r["priority"],
            "demand": r["demand"],
            "quota": quota,
            "drawn": got,
            "claimable_remaining": None if quota is None else quota - got,
            "shortfall": None if quota is None else max(0, r["demand"] - quota),
        })
    supplies = []
    for s in conn.execute(
        "SELECT * FROM supply_points WHERE period_id = ? ORDER BY id", (period_id,)
    ).fetchall():
        used = supply_used.get(s["id"], 0)
        supplies.append({"supply_point_id": s["id"], "code": s["code"],
                         "reach_id": s["reach_id"], "amount": s["amount"],
                         "used": used, "remaining": s["amount"] - used})
    edges = []
    for ed in conn.execute(
        "SELECT * FROM period_edges WHERE period_id = ? ORDER BY id", (period_id,)
    ).fetchall():
        used = edge_used.get(ed["id"], 0)
        edges.append({"edge_id": ed["id"], "from_reach_id": ed["from_reach_id"],
                      "to_reach_id": ed["to_reach_id"], "capacity": ed["capacity"],
                      "used": used, "remaining": ed["capacity"] - used})
    return {
        "period_id": period_id,
        "active_allocation_id": allocation_id,
        "compliance": compliance_snapshot(conn, period_id),
        "requests": requests_out,
        "supplies": supplies,
        "edges": edges,
    }


def list_receipts(conn: sqlite3.Connection, period_id: int, request_id: int | None = None) -> list[dict[str, Any]]:
    get_period(conn, period_id)
    if request_id is not None:
        rows = conn.execute(
            "SELECT * FROM draw_receipts WHERE period_id = ? AND request_id = ? ORDER BY id",
            (period_id, request_id),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM draw_receipts WHERE period_id = ? ORDER BY id", (period_id,)
        ).fetchall()
    return [_receipt_detail(conn, r) for r in rows]


# --------------------------------------------------------------------- 校验小工具
def validate_reach_binding(conn: sqlite3.Connection, period_id: int, reach_id: int, round_id: int) -> None:
    _row(conn, "SELECT id FROM reaches WHERE id = ?", (reach_id,))
    rnd = _row(conn, "SELECT * FROM rounds WHERE id = ?", (round_id,))
    if rnd["reach_id"] != reach_id:
        raise Unprocessable("轮次不属于该河段，不能绑定")
    exists = conn.execute(
        "SELECT 1 FROM period_reaches WHERE period_id = ? AND reach_id = ?",
        (period_id, reach_id),
    ).fetchone()
    if exists is not None:
        raise Conflict("该河段已绑定采样轮次")


def validate_edge(conn: sqlite3.Connection, period_id: int, from_reach: int, to_reach: int) -> None:
    bound = _bound_reaches(conn, period_id)
    if from_reach not in bound or to_reach not in bound:
        raise Unprocessable("边的两端河段都必须先绑定采样轮次")
    dup = conn.execute(
        "SELECT 1 FROM period_edges WHERE period_id = ? AND from_reach_id = ? AND to_reach_id = ?",
        (period_id, from_reach, to_reach),
    ).fetchone()
    if dup is not None:
        raise Conflict("该输水边已存在")
    # 预演加入后的 DAG 校验
    existing = [
        al.Edge(id=e["id"], fr=e["from_reach_id"], to=e["to_reach_id"], capacity=e["capacity"])
        for e in conn.execute(
            "SELECT * FROM period_edges WHERE period_id = ?", (period_id,)
        ).fetchall()
    ]
    existing.append(al.Edge(id=-1, fr=from_reach, to=to_reach, capacity=1))
    try:
        al.assert_dag(existing)
    except ValueError as exc:
        raise Unprocessable(str(exc)) from exc
