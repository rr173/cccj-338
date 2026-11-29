"""输水费用结算的服务层：费用导入、争议处理、汇款指令与结算资金。

设计说明
--------
- **费用是不可变事实**：导入时由"一条实际水路 × 一条经过的边"生成一条费用，
  原费率/原金额/原收付款单位落库后不改写；争议处理只更新 ``cur_*`` 现认定字段。
- **结算全部实时推导**：每条费用在某对单位之间的"现认定应付 / 实际到账净额 /
  在途 / 待结"，以及单位的"可用资金 / 在途占用"，都从费用表、指令表、入金表
  实时累计，不落地冗余余额，因此更正、登记、确认按事务顺序天然一致。
- **方向语义**：对费用 c 与无序单位对 {X,Y}，认定方向取当前认定对（否则原费用
  方向）。``应付 = 认定金额（仅当前认定对）``，``到账净额 = 正向已确认 − 反向
  已确认``，``待结 = 应付 − 到账净额``：为正则付款方欠付可补足，为负则收款方
  多收应退回（反向指令）。责任改派后，原单位对认定应付归零，已到账净额全部
  转为应退，与新单位对的应付分别结算；一条费用的余额不抵销另一条费用。
- **指令即占用**：汇款指令登记成功即在途，付款方可用资金随之被占用（占用是
  推导值：可用 = 入金 + 已确认流入 − 已确认流出 − 在途流出）。到账确认后占用
  转为收款方可用资金；未付款确认则释放回付款方。两种确认均为终态。
- 所有写操作在调用方给出的 ``BEGIN IMMEDIATE`` 事务内执行（进程内写锁串行化），
  整张指令的费用与资金占用同事务生效或失败。
"""
from __future__ import annotations

import json
import sqlite3
from typing import Any, Callable

from .db import utcnow_iso
from .errors import Conflict, NotFound, Unprocessable

# --------------------------------------------------------------------- 小工具
def _row(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> sqlite3.Row:
    row = conn.execute(sql, params).fetchone()
    if row is None:
        raise NotFound("资源不存在")
    return row


def _canonical(payload: Any) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True)


def get_unit(conn: sqlite3.Connection, unit_id: int) -> sqlite3.Row:
    return _row(conn, "SELECT * FROM settlement_units WHERE id = ?", (unit_id,))


def get_charge(conn: sqlite3.Connection, charge_id: int) -> sqlite3.Row:
    return _row(conn, "SELECT * FROM water_charges WHERE id = ?", (charge_id,))


def get_order(conn: sqlite3.Connection, order_id: int) -> sqlite3.Row:
    return _row(conn, "SELECT * FROM remittance_orders WHERE id = ?", (order_id,))


# --------------------------------------------------------------------- 幂等
def idempotent(
    conn: sqlite3.Connection,
    request_key: str,
    endpoint: str,
    payload: Any,
    fn: Callable[[], dict[str, Any]],
) -> dict[str, Any]:
    """结算域变动请求的安全重试：同键同内容重放原响应，同键异内容 409。

    须在写事务内调用；``fn`` 抛错则整体回滚，不留下幂等记录，
    修正后可用同键重试。
    """
    canonical = _canonical(payload)
    row = conn.execute(
        "SELECT * FROM settlement_requests WHERE request_key = ?", (request_key,)
    ).fetchone()
    if row is not None:
        if row["endpoint"] != endpoint or row["request_json"] != canonical:
            raise Conflict("请求键已存在但请求内容不同（安全重试冲突）")
        out = json.loads(row["response_json"])
        out["replayed"] = True
        return out
    out = fn()
    out["replayed"] = False
    conn.execute(
        "INSERT INTO settlement_requests(request_key, endpoint, request_json, "
        "response_json, created_at) VALUES (?, ?, ?, ?, ?)",
        (request_key, endpoint, canonical, _canonical(out), utcnow_iso()),
    )
    return out


def _register_external_ref(conn: sqlite3.Connection, ref: str, kind: str) -> None:
    """外部流水号全局唯一（入金与到账确认同一命名空间）。"""
    try:
        conn.execute(
            "INSERT INTO settlement_external_refs(ref, kind, created_at) VALUES (?, ?, ?)",
            (ref, kind, utcnow_iso()),
        )
    except sqlite3.IntegrityError as exc:
        raise Conflict(f"外部流水号已存在（全局唯一）: {ref}") from exc


# --------------------------------------------------------------------- 单位与资金
def create_unit(conn: sqlite3.Connection, code: str, name: str) -> dict[str, Any]:
    try:
        cur = conn.execute(
            "INSERT INTO settlement_units(code, name, created_at) VALUES (?, ?, ?)",
            (code, name, utcnow_iso()),
        )
    except sqlite3.IntegrityError as exc:
        raise Conflict(f"结算单位编码已存在: {code}") from exc
    return {"id": cur.lastrowid, "code": code, "name": name}


def list_units(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    return [
        dict(r) for r in conn.execute("SELECT * FROM settlement_units ORDER BY id")
    ]


def unit_funds(conn: sqlite3.Connection, unit_id: int) -> dict[str, Any]:
    """单位资金：可用资金与在途占用（全部从事实表实时推导）。

    可用资金 = 入金累计 + 已确认到账流入 − 已确认到账流出 − 在途流出占用。
    """
    unit = get_unit(conn, unit_id)
    deposits = conn.execute(
        "SELECT COALESCE(SUM(amount), 0) AS s FROM settlement_deposits WHERE unit_id = ?",
        (unit_id,),
    ).fetchone()["s"]
    confirmed_in = conn.execute(
        "SELECT COALESCE(SUM(total_amount), 0) AS s FROM remittance_orders "
        "WHERE payee_unit_id = ? AND status = 'received'",
        (unit_id,),
    ).fetchone()["s"]
    confirmed_out = conn.execute(
        "SELECT COALESCE(SUM(total_amount), 0) AS s FROM remittance_orders "
        "WHERE payer_unit_id = ? AND status = 'received'",
        (unit_id,),
    ).fetchone()["s"]
    inflight_out = conn.execute(
        "SELECT COALESCE(SUM(total_amount), 0) AS s FROM remittance_orders "
        "WHERE payer_unit_id = ? AND status = 'in_flight'",
        (unit_id,),
    ).fetchone()["s"]
    inflight_in = conn.execute(
        "SELECT COALESCE(SUM(total_amount), 0) AS s FROM remittance_orders "
        "WHERE payee_unit_id = ? AND status = 'in_flight'",
        (unit_id,),
    ).fetchone()["s"]
    available = deposits + confirmed_in - confirmed_out - inflight_out
    return {
        "unit_id": unit_id,
        "code": unit["code"],
        "name": unit["name"],
        "deposits_total": deposits,
        "received_total": confirmed_in,      # 已确认到账（流入）
        "paid_total": confirmed_out,         # 已确认到账（流出）
        "in_flight_out": inflight_out,       # 在途占用（本单位付款）
        "in_flight_in": inflight_in,         # 在途待收（对方付款，信息项）
        "available": available,              # 可用资金
    }


def register_deposit(
    conn: sqlite3.Connection, unit_id: int, amount: int, external_ref: str, note: str | None
) -> dict[str, Any]:
    get_unit(conn, unit_id)
    _register_external_ref(conn, external_ref, "deposit")
    cur = conn.execute(
        "INSERT INTO settlement_deposits(unit_id, amount, external_ref, note, created_at) "
        "VALUES (?, ?, ?, ?, ?)",
        (unit_id, amount, external_ref, note, utcnow_iso()),
    )
    return {"id": cur.lastrowid, "unit_id": unit_id, "amount": amount,
            "external_ref": external_ref, "note": note}


def list_deposits(conn: sqlite3.Connection, unit_id: int | None) -> list[dict[str, Any]]:
    if unit_id is not None:
        get_unit(conn, unit_id)
        rows = conn.execute(
            "SELECT * FROM settlement_deposits WHERE unit_id = ? ORDER BY id", (unit_id,)
        ).fetchall()
    else:
        rows = conn.execute("SELECT * FROM settlement_deposits ORDER BY id").fetchall()
    return [dict(r) for r in rows]


# --------------------------------------------------------------------- 费用导入
def _receipt_paths(conn: sqlite3.Connection, receipt_id: int) -> list[dict[str, Any]]:
    """回执的实际水路：每条路径及其按序经过的边。"""
    paths = []
    for p in conn.execute(
        "SELECT * FROM draw_flow_paths WHERE receipt_id = ? ORDER BY id", (receipt_id,)
    ).fetchall():
        edge_ids = [
            pe["edge_id"] for pe in conn.execute(
                "SELECT edge_id FROM draw_flow_path_edges WHERE path_id = ? ORDER BY position",
                (p["id"],),
            ).fetchall()
        ]
        paths.append({"path_id": p["id"], "supply_point_id": p["supply_point_id"],
                      "volume": p["volume"], "edge_ids": edge_ids})
    return paths


def _import_payload(receipt_id: int, payer_unit_id: int, edge_rates: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "receipt_id": receipt_id,
        "payer_unit_id": payer_unit_id,
        "edge_rates": sorted(
            ({"edge_id": e["edge_id"], "payee_unit_id": e["payee_unit_id"], "rate": e["rate"]}
             for e in edge_rates),
            key=lambda e: e["edge_id"],
        ),
    }


def import_charges(
    conn: sqlite3.Connection,
    receipt_id: int,
    payer_unit_id: int,
    edge_rates: list[dict[str, Any]],
) -> dict[str, Any]:
    """把一张已有领取回执导入为费用：每条实际水路上每条经过的边各一条。

    一张回执只入账一次：重复导入内容一致则核对返回原费用，不一致（如改费率）
    报 409，绝不覆盖。
    """
    receipt = _row(conn, "SELECT * FROM draw_receipts WHERE id = ?", (receipt_id,))
    get_unit(conn, payer_unit_id)

    seen: set[int] = set()
    for e in edge_rates:
        if e["edge_id"] in seen:
            raise Unprocessable(f"边 {e['edge_id']} 的费率重复给出")
        seen.add(e["edge_id"])
        get_unit(conn, e["payee_unit_id"])
        if e["payee_unit_id"] == payer_unit_id:
            raise Unprocessable("收、付款单位须不同")

    paths = _receipt_paths(conn, receipt_id)
    traversed = {eid for p in paths for eid in p["edge_ids"]}
    provided = {e["edge_id"] for e in edge_rates}
    missing = sorted(traversed - provided)
    extra = sorted(provided - traversed)
    if missing or extra:
        raise Unprocessable(
            f"费率须恰好覆盖回执实际经过的边；缺少 {missing or '无'}，多余 {extra or '无'}"
        )
    rate_by_edge = {e["edge_id"]: e for e in edge_rates}
    payload = _canonical(_import_payload(receipt_id, payer_unit_id, edge_rates))

    # 一张回执的费用只入账一次
    existing = conn.execute(
        "SELECT * FROM charge_imports WHERE receipt_id = ?", (receipt_id,)
    ).fetchone()
    if existing is not None:
        if existing["payload"] != payload:
            raise Conflict(
                f"回执 {receipt_id} 已导入（导入批 {existing['id']}），费用只入账一次，"
                "不能以改费率等方式覆盖；可用相同内容重放核对，或按费用查询接口核对原费用"
            )
        detail = _import_detail(conn, existing["id"])
        detail["reconciled"] = True  # 重复导入同内容：核对到原导入批，不重复入账
        return detail

    period_id = receipt["period_id"]
    now = utcnow_iso()
    cur = conn.execute(
        "INSERT INTO charge_imports(period_id, receipt_id, payer_unit_id, payload, created_at) "
        "VALUES (?, ?, ?, ?, ?)",
        (period_id, receipt_id, payer_unit_id, payload, now),
    )
    import_id = cur.lastrowid
    for p in paths:
        for edge_id in p["edge_ids"]:
            rate = rate_by_edge[edge_id]["rate"]
            payee = rate_by_edge[edge_id]["payee_unit_id"]
            amount = p["volume"] * rate
            conn.execute(
                "INSERT INTO water_charges(import_id, period_id, receipt_id, request_id, "
                "path_id, edge_id, volume, rate, amount, payer_unit_id, payee_unit_id, "
                "status, cur_amount, cur_payer_unit_id, cur_payee_unit_id, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', ?, ?, ?, ?)",
                (import_id, period_id, receipt_id, receipt["request_id"], p["path_id"],
                 edge_id, p["volume"], rate, amount, payer_unit_id, payee,
                 amount, payer_unit_id, payee, now),
            )
    detail = _import_detail(conn, import_id)
    detail["reconciled"] = False
    return detail


def _import_detail(conn: sqlite3.Connection, import_id: int) -> dict[str, Any]:
    imp = _row(conn, "SELECT * FROM charge_imports WHERE id = ?", (import_id,))
    charges = [
        {
            "charge_id": c["id"],
            "path_id": c["path_id"],
            "edge_id": c["edge_id"],
            "volume": c["volume"],
            "rate": c["rate"],
            "amount": c["amount"],
            "payer_unit_id": c["payer_unit_id"],
            "payee_unit_id": c["payee_unit_id"],
        }
        for c in conn.execute(
            "SELECT * FROM water_charges WHERE import_id = ? ORDER BY id", (import_id,)
        ).fetchall()
    ]
    return {
        "import_id": import_id,
        "period_id": imp["period_id"],
        "receipt_id": imp["receipt_id"],
        "payer_unit_id": imp["payer_unit_id"],
        "charges": charges,
        "total_amount": sum(c["amount"] for c in charges),
        "created_at": imp["created_at"],
    }


def get_import(conn: sqlite3.Connection, import_id: int) -> dict[str, Any]:
    return _import_detail(conn, import_id)


# --------------------------------------------------------------------- 方向核对
def _pair_balance(
    conn: sqlite3.Connection, charge: sqlite3.Row, ox: int, oy: int
) -> dict[str, Any]:
    """费用在有序方向 (ox → oy) 上的核对：应付/实际到账净额/在途/待结。

    认定应付只在"当前认定对"方向上非零；其余方向应付为 0，已到账净额全部
    体现为应退（待结为负）。在途按方向分别累计，只统计 in_flight 指令。
    """
    cur_pair = (charge["cur_payer_unit_id"], charge["cur_payee_unit_id"])
    recognized = {ox, oy} == set(cur_pair)
    entitlement = charge["cur_amount"] if (ox, oy) == cur_pair else 0
    paid_fwd = paid_rev = fly_fwd = fly_rev = 0
    for r in conn.execute(
        "SELECT o.payer_unit_id AS p, o.payee_unit_id AS q, o.status AS st, l.amount AS a "
        "FROM remittance_order_lines l "
        "JOIN remittance_orders o ON o.id = l.order_id WHERE l.charge_id = ?",
        (charge["id"],),
    ).fetchall():
        if r["st"] == "received":
            if (r["p"], r["q"]) == (ox, oy):
                paid_fwd += r["a"]
            elif (r["p"], r["q"]) == (oy, ox):
                paid_rev += r["a"]
        elif r["st"] == "in_flight":
            if (r["p"], r["q"]) == (ox, oy):
                fly_fwd += r["a"]
            elif (r["p"], r["q"]) == (oy, ox):
                fly_rev += r["a"]
    net_received = paid_fwd - paid_rev
    outstanding = entitlement - net_received
    return {
        "payer_unit_id": ox,
        "payee_unit_id": oy,
        "recognized": recognized,
        "payable": entitlement,                 # 现认定应付（仅认定方向）
        "received": paid_fwd,                   # 已确认到账（正向）
        "returned": paid_rev,                   # 已确认退回（反向）
        "net_received": net_received,           # 实际到账净额
        "in_flight": fly_fwd,                   # 在途（正向）
        "in_flight_reverse": fly_rev,           # 在途（反向）
        "outstanding": outstanding,             # 待结：>0 ox 欠付 oy；<0 oy 应退 ox
    }


def _canonical_orientation(charge: sqlite3.Row, ux: int, uy: int) -> tuple[int, int]:
    """无序单位对的展示方向：当前认定对优先，其次原费用方向，否则按给定顺序。"""
    cur = (charge["cur_payer_unit_id"], charge["cur_payee_unit_id"])
    orig = (charge["payer_unit_id"], charge["payee_unit_id"])
    if {ux, uy} == set(cur):
        return cur
    if {ux, uy} == set(orig):
        return orig
    return ux, uy


def _owed_in_direction(balance: dict[str, Any], px: int, py: int) -> tuple[int, int, int]:
    """沿方向 (px → py) 的（欠付额, 同向在途, 反向在途）。"""
    if (px, py) == (balance["payer_unit_id"], balance["payee_unit_id"]):
        owed = max(0, balance["outstanding"])
        return owed, balance["in_flight"], balance["in_flight_reverse"]
    owed = max(0, -balance["outstanding"])
    return owed, balance["in_flight_reverse"], balance["in_flight"]


# --------------------------------------------------------------------- 争议
def open_dispute(conn: sqlite3.Connection, charge_id: int, reason: str) -> dict[str, Any]:
    """提出争议：该费用立即暂停新汇款（在途指令不受影响）。"""
    charge = get_charge(conn, charge_id)
    if charge["status"] == "disputed":
        raise Conflict("该费用已有未决争议，不能重复提出")
    cur = conn.execute(
        "INSERT INTO charge_disputes(charge_id, reason, status, created_at) "
        "VALUES (?, ?, 'open', ?)",
        (charge_id, reason, utcnow_iso()),
    )
    conn.execute("UPDATE water_charges SET status = 'disputed' WHERE id = ?", (charge_id,))
    return {"dispute_id": cur.lastrowid, "charge_id": charge_id,
            "status": "open", "reason": reason}


def resolve_dispute(
    conn: sqlite3.Connection,
    dispute_id: int,
    reason: str,
    new_amount: int | None,
    new_payer_unit_id: int | None,
    new_payee_unit_id: int | None,
) -> dict[str, Any]:
    """处理争议：确认原费用 / 改金额（含归零）/ 改为另一组收付款单位。

    只改"现认定"字段；已汇出或在途的指令仍属于原来那对单位，后到确认
    仍按原指令结算。责任改派后，原单位之间的退款与新单位之间的应付
    分别结算。
    """
    dispute = _row(conn, "SELECT * FROM charge_disputes WHERE id = ?", (dispute_id,))
    if dispute["status"] != "open":
        raise Conflict("该争议已处理（终态），不能重复处理")
    charge = get_charge(conn, dispute["charge_id"])

    if (new_payer_unit_id is None) != (new_payee_unit_id is None):
        raise Unprocessable("改为另一组单位时付款与收款单位须同时给出")
    pair_changed = new_payer_unit_id is not None
    if pair_changed:
        get_unit(conn, new_payer_unit_id)
        get_unit(conn, new_payee_unit_id)
        if new_payer_unit_id == new_payee_unit_id:
            raise Unprocessable("收、付款单位须不同")
        if (new_payer_unit_id == charge["cur_payer_unit_id"]
                and new_payee_unit_id == charge["cur_payee_unit_id"]):
            raise Unprocessable("新单位组与现认定相同，不属于改为另一组单位")

    amount_changed = new_amount is not None
    if amount_changed and pair_changed:
        resolution = "adjust_reassign"
    elif amount_changed:
        resolution = "adjust"
    elif pair_changed:
        resolution = "reassign"
    else:
        resolution = "confirm"

    cur_amount = new_amount if amount_changed else charge["cur_amount"]
    cur_payer = new_payer_unit_id if pair_changed else charge["cur_payer_unit_id"]
    cur_payee = new_payee_unit_id if pair_changed else charge["cur_payee_unit_id"]
    now = utcnow_iso()
    conn.execute(
        "UPDATE water_charges SET status = 'active', cur_amount = ?, "
        "cur_payer_unit_id = ?, cur_payee_unit_id = ? WHERE id = ?",
        (cur_amount, cur_payer, cur_payee, charge["id"]),
    )
    conn.execute(
        "UPDATE charge_disputes SET status = 'resolved', resolved_at = ?, resolution = ?, "
        "resolution_reason = ?, new_amount = ?, new_payer_unit_id = ?, new_payee_unit_id = ? "
        "WHERE id = ?",
        (now, resolution, reason, new_amount, new_payer_unit_id, new_payee_unit_id,
         dispute_id),
    )
    return {
        "dispute_id": dispute_id,
        "charge_id": charge["id"],
        "status": "resolved",
        "resolution": resolution,
        "resolution_reason": reason,
        "current": {"amount": cur_amount, "payer_unit_id": cur_payer,
                    "payee_unit_id": cur_payee},
    }


# --------------------------------------------------------------------- 汇款指令
def register_order(
    conn: sqlite3.Connection,
    payer_unit_id: int,
    payee_unit_id: int,
    lines: list[dict[str, Any]],
    note: str | None,
) -> dict[str, Any]:
    """合开一张汇款指令：登记即在途，固定双方与各项金额，占用付款方可用资金。

    校验（任一失败整单不生效）：
    - 收、付款单位须不同；每条费用金额为正且整单不重复；
    - 费用无未决争议（争议暂停新汇款）；
    - 每条费用沿指令方向：无反向在途（同一费用同一对单位间只许一个方向
      的在途汇款），且金额不超过"扣除同方向在途后的待结缺额"；
    - 付款方可用资金足以覆盖整单总额。
    """
    get_unit(conn, payer_unit_id)
    get_unit(conn, payee_unit_id)
    if payer_unit_id == payee_unit_id:
        raise Unprocessable("收、付款单位须不同")

    seen: set[int] = set()
    checked: list[tuple[sqlite3.Row, int]] = []
    for line in lines:
        cid, amount = line["charge_id"], line["amount"]
        if cid in seen:
            raise Unprocessable(f"费用 {cid} 在同一指令中重复出现")
        seen.add(cid)
        charge = get_charge(conn, cid)
        if charge["status"] == "disputed":
            raise Conflict(f"费用 {cid} 存在未决争议，已暂停新汇款")
        ux, uy = _canonical_orientation(charge, payer_unit_id, payee_unit_id)
        balance = _pair_balance(conn, charge, ux, uy)
        owed, same_fly, opp_fly = _owed_in_direction(balance, payer_unit_id, payee_unit_id)
        if opp_fly > 0:
            raise Conflict(
                f"费用 {cid} 在该对单位间已存在反方向在途汇款，"
                "同一费用同一对单位间只许一个方向的在途汇款"
            )
        if amount > owed - same_fly:
            raise Unprocessable(
                f"费用 {cid} 沿该方向扣除同方向在途后的待结缺额为 "
                f"{max(0, owed - same_fly)}，指令金额 {amount} 超出"
            )
        checked.append((charge, amount))

    total = sum(amount for _, amount in checked)
    funds = unit_funds(conn, payer_unit_id)
    if funds["available"] < total:
        raise Unprocessable(
            f"付款方可用资金不足：可用 {funds['available']}，本指令需 {total}"
        )

    now = utcnow_iso()
    cur = conn.execute(
        "INSERT INTO remittance_orders(payer_unit_id, payee_unit_id, total_amount, "
        "status, note, created_at) VALUES (?, ?, ?, 'in_flight', ?, ?)",
        (payer_unit_id, payee_unit_id, total, note, now),
    )
    order_id = cur.lastrowid
    for charge, amount in checked:
        conn.execute(
            "INSERT INTO remittance_order_lines(order_id, charge_id, amount) "
            "VALUES (?, ?, ?)",
            (order_id, charge["id"], amount),
        )
    return order_detail(conn, order_id)


def confirm_received(
    conn: sqlite3.Connection, order_id: int, external_ref: str
) -> dict[str, Any]:
    """凭外部流水号确认整张到账（终态）：所占金额成为收款方可用资金。"""
    order = get_order(conn, order_id)
    if order["status"] != "in_flight":
        raise Conflict(f"指令当前状态为 {order['status']}（终态），不能重复确认")
    _register_external_ref(conn, external_ref, "order_received")
    conn.execute(
        "UPDATE remittance_orders SET status = 'received', external_ref = ?, "
        "confirmed_at = ? WHERE id = ?",
        (external_ref, utcnow_iso(), order_id),
    )
    return order_detail(conn, order_id)


def confirm_unpaid(conn: sqlite3.Connection, order_id: int, note: str | None) -> dict[str, Any]:
    """确认未付款（终态）：占用释放回付款方。备注追加在原备注之后。"""
    order = get_order(conn, order_id)
    if order["status"] != "in_flight":
        raise Conflict(f"指令当前状态为 {order['status']}（终态），不能重复确认")
    conn.execute(
        "UPDATE remittance_orders SET status = 'unpaid', "
        "note = CASE WHEN ? IS NULL THEN note "
        "WHEN note IS NULL OR note = '' THEN ? "
        "ELSE note || '；' || ? END, confirmed_at = ? WHERE id = ?",
        (note, note, note, utcnow_iso(), order_id),
    )
    return order_detail(conn, order_id)


def order_detail(conn: sqlite3.Connection, order_id: int) -> dict[str, Any]:
    o = get_order(conn, order_id)
    lines = [
        {"charge_id": r["charge_id"], "amount": r["amount"]}
        for r in conn.execute(
            "SELECT * FROM remittance_order_lines WHERE order_id = ? ORDER BY id",
            (order_id,),
        ).fetchall()
    ]
    return {
        "order_id": o["id"],
        "payer_unit_id": o["payer_unit_id"],
        "payee_unit_id": o["payee_unit_id"],
        "total_amount": o["total_amount"],
        "status": o["status"],
        "external_ref": o["external_ref"],
        "note": o["note"],
        "lines": lines,
        "created_at": o["created_at"],
        "confirmed_at": o["confirmed_at"],
    }


def list_orders(
    conn: sqlite3.Connection, unit_id: int | None, status: str | None
) -> list[dict[str, Any]]:
    sql = "SELECT id FROM remittance_orders WHERE 1=1"
    params: list[Any] = []
    if unit_id is not None:
        get_unit(conn, unit_id)
        sql += " AND (payer_unit_id = ? OR payee_unit_id = ?)"
        params += [unit_id, unit_id]
    if status is not None:
        sql += " AND status = ?"
        params.append(status)
    sql += " ORDER BY id"
    return [order_detail(conn, r["id"]) for r in conn.execute(sql, params).fetchall()]


# --------------------------------------------------------------------- 费用查询
def _charge_base(conn: sqlite3.Connection, charge: sqlite3.Row) -> dict[str, Any]:
    edge = _row(conn, "SELECT * FROM period_edges WHERE id = ?", (charge["edge_id"],))
    return {
        "charge_id": charge["id"],
        "import_id": charge["import_id"],
        "period_id": charge["period_id"],
        "receipt_id": charge["receipt_id"],
        "request_id": charge["request_id"],
        "path_id": charge["path_id"],
        "edge_id": charge["edge_id"],
        "from_reach_id": edge["from_reach_id"],
        "to_reach_id": edge["to_reach_id"],
        "volume": charge["volume"],
        "rate": charge["rate"],
        "amount": charge["amount"],
        "payer_unit_id": charge["payer_unit_id"],
        "payee_unit_id": charge["payee_unit_id"],
        "cur_amount": charge["cur_amount"],
        "cur_payer_unit_id": charge["cur_payer_unit_id"],
        "cur_payee_unit_id": charge["cur_payee_unit_id"],
        "status": charge["status"],
        "created_at": charge["created_at"],
    }


def charge_detail(conn: sqlite3.Connection, charge_id: int) -> dict[str, Any]:
    """费用详情：原水路、认定值、各方向应付/到账/在途/待结、争议与汇款记录。"""
    charge = get_charge(conn, charge_id)
    out = _charge_base(conn, charge)

    # 原水路（可核对到回执、供水点与按序经过的边）
    path = _row(conn, "SELECT * FROM draw_flow_paths WHERE id = ?", (charge["path_id"],))
    sp = _row(conn, "SELECT * FROM supply_points WHERE id = ?", (path["supply_point_id"],))
    path_edges = []
    for pe in conn.execute(
        "SELECT pe.position, e.id AS edge_id, e.from_reach_id, e.to_reach_id "
        "FROM draw_flow_path_edges pe JOIN period_edges e ON e.id = pe.edge_id "
        "WHERE pe.path_id = ? ORDER BY pe.position",
        (charge["path_id"],),
    ).fetchall():
        path_edges.append({"position": pe["position"], "edge_id": pe["edge_id"],
                           "from_reach_id": pe["from_reach_id"],
                           "to_reach_id": pe["to_reach_id"]})
    out["water_path"] = {
        "path_id": path["id"],
        "supply_point_id": sp["id"],
        "supply_point_code": sp["code"],
        "volume": path["volume"],
        "edges": path_edges,
    }

    # 涉及该费用的所有单位对（当前认定对、原对、有汇款记录的对）
    pairs: set[frozenset[int]] = {
        frozenset((charge["cur_payer_unit_id"], charge["cur_payee_unit_id"])),
        frozenset((charge["payer_unit_id"], charge["payee_unit_id"])),
    }
    for r in conn.execute(
        "SELECT DISTINCT o.payer_unit_id AS p, o.payee_unit_id AS q "
        "FROM remittance_order_lines l JOIN remittance_orders o ON o.id = l.order_id "
        "WHERE l.charge_id = ?",
        (charge_id,),
    ).fetchall():
        pairs.add(frozenset((r["p"], r["q"])))
    settlements = []
    for pair in pairs:
        ux, uy = sorted(pair)
        ox, oy = _canonical_orientation(charge, ux, uy)
        settlements.append(_pair_balance(conn, charge, ox, oy))
    settlements.sort(key=lambda s: (not s["recognized"], s["payer_unit_id"], s["payee_unit_id"]))
    out["settlements"] = settlements

    out["disputes"] = [
        dict(d) for d in conn.execute(
            "SELECT * FROM charge_disputes WHERE charge_id = ? ORDER BY id", (charge_id,)
        ).fetchall()
    ]
    out["remittances"] = [
        {
            "order_id": r["order_id"],
            "order_status": r["status"],
            "payer_unit_id": r["payer_unit_id"],
            "payee_unit_id": r["payee_unit_id"],
            "amount": r["amount"],
            "external_ref": r["external_ref"],
            "created_at": r["created_at"],
            "confirmed_at": r["confirmed_at"],
        }
        for r in conn.execute(
            "SELECT l.order_id, l.amount, o.status, o.payer_unit_id, o.payee_unit_id, "
            "o.external_ref, o.created_at, o.confirmed_at "
            "FROM remittance_order_lines l JOIN remittance_orders o ON o.id = l.order_id "
            "WHERE l.charge_id = ? ORDER BY l.order_id",
            (charge_id,),
        ).fetchall()
    ]
    return out


def list_charges(
    conn: sqlite3.Connection,
    receipt_id: int | None,
    period_id: int | None,
    payer_unit_id: int | None,
    payee_unit_id: int | None,
    status: str | None,
) -> list[dict[str, Any]]:
    sql = "SELECT * FROM water_charges WHERE 1=1"
    params: list[Any] = []
    if receipt_id is not None:
        sql += " AND receipt_id = ?"
        params.append(receipt_id)
    if period_id is not None:
        sql += " AND period_id = ?"
        params.append(period_id)
    if payer_unit_id is not None:
        sql += " AND cur_payer_unit_id = ?"
        params.append(payer_unit_id)
    if payee_unit_id is not None:
        sql += " AND cur_payee_unit_id = ?"
        params.append(payee_unit_id)
    if status is not None:
        sql += " AND status = ?"
        params.append(status)
    sql += " ORDER BY id"
    out = []
    for charge in conn.execute(sql, params).fetchall():
        item = _charge_base(conn, charge)
        bal = _pair_balance(conn, charge, charge["cur_payer_unit_id"],
                            charge["cur_payee_unit_id"])
        item["settlement"] = {
            "payable": bal["payable"],
            "net_received": bal["net_received"],
            "in_flight": bal["in_flight"],
            "outstanding": bal["outstanding"],
        }
        out.append(item)
    return out


def pair_summary(conn: sqlite3.Connection, ux: int, uy: int) -> dict[str, Any]:
    """按单位对汇总：该对之间每条费用的应付/实际到账/在途/待结与合计。"""
    get_unit(conn, ux)
    get_unit(conn, uy)
    if ux == uy:
        raise Unprocessable("单位对须为两个不同单位")
    rows = []
    totals = {"payable": 0, "net_received": 0, "in_flight": 0, "outstanding": 0}
    for charge in conn.execute("SELECT * FROM water_charges ORDER BY id").fetchall():
        involved = (
            {charge["cur_payer_unit_id"], charge["cur_payee_unit_id"]} == {ux, uy}
            or {charge["payer_unit_id"], charge["payee_unit_id"]} == {ux, uy}
        )
        if not involved:
            hit = conn.execute(
                "SELECT 1 FROM remittance_order_lines l "
                "JOIN remittance_orders o ON o.id = l.order_id "
                "WHERE l.charge_id = ? AND "
                "((o.payer_unit_id = ? AND o.payee_unit_id = ?) OR "
                " (o.payer_unit_id = ? AND o.payee_unit_id = ?)) LIMIT 1",
                (charge["id"], ux, uy, uy, ux),
            ).fetchone()
            involved = hit is not None
        if not involved:
            continue
        ox, oy = _canonical_orientation(charge, ux, uy)
        bal = _pair_balance(conn, charge, ox, oy)
        rows.append({"charge_id": charge["id"], **bal})
        totals["payable"] += bal["payable"]
        totals["net_received"] += bal["net_received"]
        totals["in_flight"] += bal["in_flight"]
        totals["outstanding"] += bal["outstanding"]
    return {
        "unit_pair": [ux, uy],
        "charges": rows,
        "totals": totals,
        "note": "每行按该费用的认定方向展示；outstanding>0 为付款方欠付，<0 为收款方应退",
    }
