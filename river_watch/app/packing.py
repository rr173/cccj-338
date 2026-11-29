"""装桶批次与召回的服务层：入库、调拨受理、签收、盘点、召回处置。

设计说明
--------
- **受理才记账**：调拨须双方确认后 ``accept``、安置点须 ``sign`` 后才成为
  事实，并同时记"扣库存 + 入仓 / 签收"。受理前仅登记草稿。
- **记账顺序**：每条受理事实（入库、调拨受理、交付签收）追加一行
  ``plan_events``，其自增 id 就是"服务记账顺序"。旧记录永不删除或改写。
- **回执累计**：同一计划内所有装桶批次按回执累计用水量，不得超过该回执
  实领量（每桶水量 × 计划统一口径）。
- **召回判定**：以 :mod:`app.bucket_flow` 的流动可行性模型实时计算"某仓
  当前可能含某批桶数"与"某签收单可能含某批桶数"的最小/最大值；上限大于
  零的仓封存、签收单进入待通知清单。
- **盘点**：锚定某笔记账之后，给出各仓各批精确桶数；只有与全部既有记录
  相容才采纳，采纳后立即重算封存与通知，历史签收事实保持原样。
- **并发**：所有写操作在调用方的 ``BEGIN IMMEDIATE`` 事务内执行，并统一
  追加 ``plan_events``/重算，因此并发的召回、盘点、出库有一致的生效次序；
  出库受理时在事务内重算封存，绝不复用已过期的放行结论。
"""
from __future__ import annotations

import json
import sqlite3
from typing import Any, Callable

from . import bucket_flow as flow
from .db import utcnow_iso
from .errors import Conflict, Infeasible, NotFound, Unprocessable


# --------------------------------------------------------------------- 小工具
def _row(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> sqlite3.Row:
    row = conn.execute(sql, params).fetchone()
    if row is None:
        raise NotFound("资源不存在")
    return row


def _canonical(payload: Any) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True)


def idempotent(
    conn: sqlite3.Connection,
    request_key: str,
    endpoint: str,
    payload: Any,
    fn: Callable[[], dict[str, Any]],
) -> dict[str, Any]:
    """同一文档重送返回原记录；同键不同内容 409。

    须在写事务内调用；``fn`` 抛错则整体回滚，不留下幂等记录。
    """
    canonical = _canonical(payload)
    row = conn.execute(
        "SELECT * FROM packing_requests WHERE request_key = ?", (request_key,)
    ).fetchone()
    if row is not None:
        if row["endpoint"] != endpoint or row["request_json"] != canonical:
            raise Conflict("请求键已存在但请求内容不同（重送冲突）")
        out = json.loads(row["response_json"])
        out["replayed"] = True
        return out
    out = fn()
    out["replayed"] = False
    conn.execute(
        "INSERT INTO packing_requests(request_key, endpoint, request_json, "
        "response_json, created_at) VALUES (?, ?, ?, ?, ?)",
        (request_key, endpoint, canonical, _canonical(out), utcnow_iso()),
    )
    return out


# --------------------------------------------------------------------- 基础档案
def get_plan(conn: sqlite3.Connection, plan_id: int) -> sqlite3.Row:
    return _row(conn, "SELECT * FROM packing_plans WHERE id = ?", (plan_id,))


def create_plan(conn: sqlite3.Connection, code: str, name: str,
                litres_per_bucket: int) -> dict[str, Any]:
    try:
        cur = conn.execute(
            "INSERT INTO packing_plans(code, name, litres_per_bucket, created_at) "
            "VALUES (?, ?, ?, ?)",
            (code, name, litres_per_bucket, utcnow_iso()),
        )
    except sqlite3.IntegrityError as exc:
        raise Conflict(f"仓配计划编码已存在: {code}") from exc
    return {"id": cur.lastrowid, "code": code, "name": name,
            "litres_per_bucket": litres_per_bucket}


def list_plans(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    return [dict(r) for r in conn.execute(
        "SELECT * FROM packing_plans ORDER BY id")]


def add_warehouse(conn: sqlite3.Connection, plan_id: int, code: str,
                  name: str) -> dict[str, Any]:
    get_plan(conn, plan_id)
    try:
        cur = conn.execute(
            "INSERT INTO warehouses(plan_id, code, name, created_at) VALUES (?, ?, ?, ?)",
            (plan_id, code, name, utcnow_iso()),
        )
    except sqlite3.IntegrityError as exc:
        raise Conflict(f"仓库编码已存在: {code}") from exc
    return {"id": cur.lastrowid, "plan_id": plan_id, "code": code, "name": name}


def add_shelter(conn: sqlite3.Connection, plan_id: int, code: str,
                name: str) -> dict[str, Any]:
    get_plan(conn, plan_id)
    try:
        cur = conn.execute(
            "INSERT INTO shelters(plan_id, code, name, created_at) VALUES (?, ?, ?, ?)",
            (plan_id, code, name, utcnow_iso()),
        )
    except sqlite3.IntegrityError as exc:
        raise Conflict(f"安置点编码已存在: {code}") from exc
    return {"id": cur.lastrowid, "plan_id": plan_id, "code": code, "name": name}


def _warehouse(conn: sqlite3.Connection, plan_id: int, wid: int) -> sqlite3.Row:
    return _row(conn, "SELECT * FROM warehouses WHERE id = ? AND plan_id = ?",
                (wid, plan_id))


def _batch(conn: sqlite3.Connection, plan_id: int, bid: int) -> sqlite3.Row:
    return _row(conn, "SELECT * FROM bucket_batches WHERE id = ? AND plan_id = ?",
                (bid, plan_id))


def _event(conn: sqlite3.Connection, plan_id: int, kind: str, ref_id: int) -> int:
    cur = conn.execute(
        "INSERT INTO plan_events(plan_id, kind, ref_id, created_at) VALUES (?, ?, ?, ?)",
        (plan_id, kind, ref_id, utcnow_iso()),
    )
    return int(cur.lastrowid)


# --------------------------------------------------------------------- 入库
def _receipt_used_buckets(conn: sqlite3.Connection, plan_id: int,
                          receipt_id: int) -> int:
    return int(conn.execute(
        "SELECT COALESCE(SUM(buckets), 0) AS s FROM bucket_batches "
        "WHERE plan_id = ? AND receipt_id = ?", (plan_id, receipt_id),
    ).fetchone()["s"])


def create_intake(conn: sqlite3.Connection, plan_id: int, code: str,
                  receipt_id: int, warehouse_id: int, buckets: int) -> dict[str, Any]:
    """登记装桶入库：关联实领回执，累计用水量不得超过回执实领量。"""
    plan = get_plan(conn, plan_id)
    _warehouse(conn, plan_id, warehouse_id)
    receipt = _row(conn, "SELECT * FROM draw_receipts WHERE id = ?", (receipt_id,))
    if int(receipt["amount"]) <= 0:
        raise Unprocessable("该回执实领量为零，不能装桶")
    used_buckets = _receipt_used_buckets(conn, plan_id, receipt_id)
    used_litres = used_buckets * int(plan["litres_per_bucket"])
    requested_litres = buckets * int(plan["litres_per_bucket"])
    if used_litres + requested_litres > int(receipt["amount"]):
        raise Unprocessable(
            f"本计划为该回执累计装桶用水 {used_litres + requested_litres}，"
            f"超过实领量 {receipt['amount']}"
        )
    try:
        cur = conn.execute(
            "INSERT INTO bucket_batches(plan_id, code, receipt_id, warehouse_id, buckets, "
            "created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (plan_id, code, receipt_id, warehouse_id, buckets, utcnow_iso()),
        )
    except sqlite3.IntegrityError as exc:
        raise Conflict(f"装桶批次编码已存在: {code}") from exc
    batch_id = int(cur.lastrowid)
    event_id = _event(conn, plan_id, "intake", batch_id)
    return {
        "id": batch_id, "plan_id": plan_id, "code": code, "receipt_id": receipt_id,
        "warehouse_id": warehouse_id, "buckets": buckets,
        "litres_used": requested_litres,
        "receipt_amount": int(receipt["amount"]),
        "receipt_used_litres": used_litres + requested_litres,
        "event_id": event_id,
    }


# --------------------------------------------------------------------- 调拨
def register_transfer(conn: sqlite3.Connection, plan_id: int, code: str,
                      from_warehouse_id: int, to_warehouse_id: int,
                      buckets: int) -> dict[str, Any]:
    get_plan(conn, plan_id)
    _warehouse(conn, plan_id, from_warehouse_id)
    _warehouse(conn, plan_id, to_warehouse_id)
    if from_warehouse_id == to_warehouse_id:
        raise Unprocessable("调拨起讫仓不能相同")
    try:
        cur = conn.execute(
            "INSERT INTO warehouse_transfers(plan_id, code, from_warehouse_id, "
            "to_warehouse_id, buckets, status, created_at) "
            "VALUES (?, ?, ?, ?, ?, 'pending', ?)",
            (plan_id, code, from_warehouse_id, to_warehouse_id, buckets, utcnow_iso()),
        )
    except sqlite3.IntegrityError as exc:
        raise Conflict(f"调拨单编码已存在: {code}") from exc
    return {"id": cur.lastrowid, "plan_id": plan_id, "code": code,
            "from_warehouse_id": from_warehouse_id,
            "to_warehouse_id": to_warehouse_id, "buckets": buckets,
            "status": "pending"}


def _sealed_ids(conn: sqlite3.Connection, plan_id: int) -> set[int]:
    """当前必须暂停一切出库的仓：任一已召回批次在该仓的上限大于零。"""
    recalled = _recalled_batch_ids(conn, plan_id)
    if not recalled:
        return set()
    engine = _engine(conn, plan_id)
    return set(_sealed_warehouses(engine, recalled))


def _assert_can_ship(conn: sqlite3.Connection, plan_id: int, warehouse_id: int) -> None:
    if warehouse_id in _sealed_ids(conn, plan_id):
        raise Conflict(
            "该仓已有召回批次可能仍在库，必须暂停一切出库；请先盘点确认批次去向"
        )


def accept_transfer(conn: sqlite3.Connection, plan_id: int, transfer_id: int) -> dict[str, Any]:
    """双方确认后受理：同时记扣出库仓、入收货仓；库存不足或封存拒绝。"""
    tr = _row(conn, "SELECT * FROM warehouse_transfers WHERE id = ? AND plan_id = ?",
              (transfer_id, plan_id))
    if tr["status"] != "pending":
        raise Conflict("该调拨单已受理，不能重复受理")
    _assert_can_ship(conn, plan_id, tr["from_warehouse_id"])
    stock = _current_stock(conn, plan_id)
    available = stock.get(tr["from_warehouse_id"], 0)
    if available < tr["buckets"]:
        raise Unprocessable(
            f"出库仓实存 {available} 桶，不足调拨 {tr['buckets']} 桶"
        )
    now = utcnow_iso()
    conn.execute(
        "UPDATE warehouse_transfers SET status = 'accepted', accepted_at = ? WHERE id = ?",
        (now, transfer_id),
    )
    event_id = _event(conn, plan_id, "transfer_accepted", transfer_id)
    _refresh(conn, plan_id)
    return {"id": transfer_id, "status": "accepted", "accepted_at": now,
            "event_id": event_id}


# --------------------------------------------------------------------- 签收
def register_delivery(conn: sqlite3.Connection, plan_id: int, code: str,
                      warehouse_id: int, shelter_id: int,
                      buckets: int) -> dict[str, Any]:
    get_plan(conn, plan_id)
    _warehouse(conn, plan_id, warehouse_id)
    _row(conn, "SELECT * FROM shelters WHERE id = ? AND plan_id = ?",
         (shelter_id, plan_id))
    try:
        cur = conn.execute(
            "INSERT INTO shelter_deliveries(plan_id, code, warehouse_id, shelter_id, "
            "buckets, status, created_at) "
            "VALUES (?, ?, ?, ?, ?, 'pending', ?)",
            (plan_id, code, warehouse_id, shelter_id, buckets, utcnow_iso()),
        )
    except sqlite3.IntegrityError as exc:
        raise Conflict(f"交付单编码已存在: {code}") from exc
    return {"id": cur.lastrowid, "plan_id": plan_id, "code": code,
            "warehouse_id": warehouse_id, "shelter_id": shelter_id,
            "buckets": buckets, "status": "pending"}


def sign_delivery(conn: sqlite3.Connection, plan_id: int, delivery_id: int) -> dict[str, Any]:
    """安置点签收后受理：同时记扣发出仓；库存不足拒绝。"""
    dl = _row(conn, "SELECT * FROM shelter_deliveries WHERE id = ? AND plan_id = ?",
              (delivery_id, plan_id))
    if dl["status"] != "pending":
        raise Conflict("该交付单已签收，不能重复签收")
    _assert_can_ship(conn, plan_id, dl["warehouse_id"])
    stock = _current_stock(conn, plan_id)
    available = stock.get(dl["warehouse_id"], 0)
    if available < dl["buckets"]:
        raise Unprocessable(
            f"发出仓实存 {available} 桶，不足签收 {dl['buckets']} 桶"
        )
    now = utcnow_iso()
    conn.execute(
        "UPDATE shelter_deliveries SET status = 'signed', signed_at = ? WHERE id = ?",
        (now, delivery_id),
    )
    event_id = _event(conn, plan_id, "delivery_signed", delivery_id)
    _refresh(conn, plan_id)
    return {"id": delivery_id, "status": "signed", "signed_at": now,
            "event_id": event_id}


# --------------------------------------------------------------------- 库存与模型数据
def _current_stock(conn: sqlite3.Connection, plan_id: int) -> dict[int, int]:
    """按受理记账实时累计各仓总账库存（只在受理事实中移动）。"""
    state: dict[int, int] = {}
    for b in conn.execute(
        "SELECT * FROM bucket_batches WHERE plan_id = ? ORDER BY id", (plan_id,)
    ).fetchall():
        state[b["warehouse_id"]] = state.get(b["warehouse_id"], 0) + b["buckets"]
    for ev in conn.execute(
        "SELECT * FROM plan_events WHERE plan_id = ? ORDER BY id", (plan_id,)
    ).fetchall():
        if ev["kind"] == "transfer_accepted":
            tr = _row(conn, "SELECT * FROM warehouse_transfers WHERE id = ?",
                      (ev["ref_id"],))
            state[tr["from_warehouse_id"]] = state.get(tr["from_warehouse_id"], 0) - tr["buckets"]
            state[tr["to_warehouse_id"]] = state.get(tr["to_warehouse_id"], 0) + tr["buckets"]
        elif ev["kind"] == "delivery_signed":
            dl = _row(conn, "SELECT * FROM shelter_deliveries WHERE id = ?",
                      (ev["ref_id"],))
            state[dl["warehouse_id"]] = state.get(dl["warehouse_id"], 0) - dl["buckets"]
    return {int(w): int(v) for w, v in state.items() if int(w) == w}


def _load_model(conn: sqlite3.Connection, plan_id: int):
    """把计划事实装入 bucket_flow 的 Booking/Count 结构。

    记账顺序 = plan_events.id 顺序；盘点锚定 after_event_id。
    """
    events = conn.execute(
        "SELECT * FROM plan_events WHERE plan_id = ? ORDER BY id", (plan_id,)
    ).fetchall()
    bookings: list[flow.Booking] = []
    warehouse_ids: set[int] = set()
    for ev in events:
        eid = int(ev["id"])
        if ev["kind"] == "intake":
            b = _row(conn, "SELECT * FROM bucket_batches WHERE id = ?", (ev["ref_id"],))
            bookings.append(flow.Booking(
                kind="intake", ledger_id=eid, batch_id=int(b["id"]),
                warehouse_id=int(b["warehouse_id"]), buckets=int(b["buckets"]),
            ))
            warehouse_ids.add(int(b["warehouse_id"]))
        elif ev["kind"] == "transfer_accepted":
            tr = _row(conn, "SELECT * FROM warehouse_transfers WHERE id = ?", (ev["ref_id"],))
            bookings.append(flow.Booking(
                kind="transfer", ledger_id=eid,
                warehouse_id=int(tr["from_warehouse_id"]),
                to_warehouse_id=int(tr["to_warehouse_id"]),
                buckets=int(tr["buckets"]),
            ))
            warehouse_ids.add(int(tr["from_warehouse_id"]))
            warehouse_ids.add(int(tr["to_warehouse_id"]))
        else:
            dl = _row(conn, "SELECT * FROM shelter_deliveries WHERE id = ?", (ev["ref_id"],))
            bookings.append(flow.Booking(
                kind="delivery", ledger_id=eid, warehouse_id=int(dl["warehouse_id"]),
                buckets=int(dl["buckets"]),
            ))
            warehouse_ids.add(int(dl["warehouse_id"]))
    counts: list[flow.Count] = []
    for c in conn.execute(
        "SELECT * FROM inventory_counts WHERE plan_id = ? ORDER BY id", (plan_id,)
    ).fetchall():
        vals: dict[tuple[int, int], int] = {}
        covered: set[int] = set()
        for ln in conn.execute(
            "SELECT * FROM inventory_count_lines WHERE count_id = ?", (c["id"],)
        ).fetchall():
            covered.add(int(ln["warehouse_id"]))
            if int(ln["buckets"]):
                vals[(int(ln["warehouse_id"]), int(ln["batch_id"]))] = int(ln["buckets"])
        counts.append(flow.Count(int(c["after_event_id"]), covered, vals))
        warehouse_ids |= covered
    return bookings, counts, warehouse_ids, events


def _engine(conn: sqlite3.Connection, plan_id: int) -> flow.Engine:
    bookings, counts, _wh, _ev = _load_model(conn, plan_id)
    return flow.Engine(bookings, counts)


def _batch_ids(conn: sqlite3.Connection, plan_id: int) -> list[int]:
    return [int(r["id"]) for r in conn.execute(
        "SELECT id FROM bucket_batches WHERE plan_id = ? ORDER BY id", (plan_id,)
    ).fetchall()]


def _recalled_batch_ids(conn: sqlite3.Connection, plan_id: int) -> list[int]:
    return [int(r["batch_id"]) for r in conn.execute(
        "SELECT batch_id FROM recalls WHERE plan_id = ? ORDER BY batch_id", (plan_id,)
    ).fetchall()]


# --------------------------------------------------------------------- 召回判定
def _sealed_warehouses(
    engine: flow.Engine, recalled: list[int]
) -> dict[int, dict[int, int]]:
    """召回批次在每仓的（最小, 最大）桶数；只保留至少一批上限大于零的仓。

    值给出**上限**：任一已召回批次在某仓的上限大于零，该仓即须停止一切出库。
    """
    out: dict[int, dict[int, int]] = {}
    stock = engine.final_stock()
    for w, total in sorted(stock.items()):
        if total <= 0:
            continue
        per_batch: dict[int, int] = {}
        for bid in recalled:
            bounds = engine.bounds(bid, {"kind": "stock", "warehouse_id": w})
            if bounds is None:
                bounds = (0, total)
            per_batch[bid] = bounds[1]
        if any(mx > 0 for mx in per_batch.values()):
            out[w] = per_batch
    return out


def _delivery_bounds(
    engine: flow.Engine, recalled: list[int]
) -> dict[int, dict[int, int]]:
    """已签收单中召回批次的（最小, 最大）桶数。"""
    out: dict[int, dict[int, int]] = {}
    for bid in recalled:
        # 需要知道签收事件下标：由 Engine 的 bookings 定位
        for i, b in enumerate(engine.bookings, start=1):
            if b.kind != "delivery":
                continue
            bounds = engine.bounds(bid, {"kind": "delivery", "index": i})
            if bounds is None:
                bounds = (0, b.buckets)
            out.setdefault(b.ledger_id, {})[bid] = bounds[1]
    return out


def _refresh(conn: sqlite3.Connection, plan_id: int) -> dict[str, Any]:
    """采纳盘点 / 受理事实后重算：封存仓、待通知清单，并保留历史通知记录。"""
    engine = _engine(conn, plan_id)
    recalled = _recalled_batch_ids(conn, plan_id)
    sealed = _sealed_warehouses(engine, recalled) if recalled else {}
    delivery_max = _delivery_bounds(engine, recalled) if recalled else {}
    # 签收单 ledger_id -> delivery 行
    ledger_to_delivery = {
        int(ev["id"]): int(ev["ref_id"])
        for ev in conn.execute(
            "SELECT * FROM plan_events WHERE plan_id = ? AND kind = 'delivery_signed'",
            (plan_id,),
        ).fetchall()
    }
    now = utcnow_iso()
    for batch_id in recalled:
        for ledger_id, per_batch in delivery_max.items():
            mx = per_batch.get(batch_id, 0)
            delivery_id = ledger_to_delivery.get(ledger_id)
            if delivery_id is None:
                continue
            notice = conn.execute(
                "SELECT * FROM recall_notices WHERE batch_id = ? AND delivery_id = ?",
                (batch_id, delivery_id),
            ).fetchone()
            if mx > 0:
                if notice is None:
                    conn.execute(
                        "INSERT INTO recall_notices(plan_id, batch_id, delivery_id, created_at) "
                        "VALUES (?, ?, ?, ?)",
                        (plan_id, batch_id, delivery_id, now),
                    )
                else:
                    # 后来又可能含该批：若曾证实无需通知，重新回到待通知
                    if notice["not_required_at"] is not None:
                        conn.execute(
                            "UPDATE recall_notices SET not_required_at = NULL WHERE id = ?",
                            (notice["id"],),
                        )
            else:
                if notice is None:
                    # 从未进入过待通知清单：无需为它建立记录
                    continue
                if notice["not_required_at"] is None:
                    conn.execute(
                        "UPDATE recall_notices SET not_required_at = ? WHERE id = ?",
                        (now, notice["id"]),
                    )
    return {
        "sealed_warehouses": sealed,
        "delivery_max_buckets": {
            ledger_to_delivery.get(lid, lid): per for lid, per in delivery_max.items()
        },
    }


# --------------------------------------------------------------------- 召回
def register_recall(conn: sqlite3.Connection, plan_id: int, batch_id: int,
                    reason: str) -> dict[str, Any]:
    get_plan(conn, plan_id)
    _batch(conn, plan_id, batch_id)
    existing = conn.execute(
        "SELECT * FROM recalls WHERE plan_id = ? AND batch_id = ?",
        (plan_id, batch_id),
    ).fetchone()
    if existing is not None:
        if existing["reason"] != reason:
            raise Conflict("该批次已召回，召回原因不同不能覆盖")
        state = _refresh(conn, plan_id)
        return {"id": int(existing["id"]), "plan_id": plan_id, "batch_id": batch_id,
                "reason": reason, **state}
    cur = conn.execute(
        "INSERT INTO recalls(plan_id, batch_id, reason, created_at) "
        "VALUES (?, ?, ?, ?)",
        (plan_id, batch_id, reason, utcnow_iso()),
    )
    state = _refresh(conn, plan_id)
    return {"id": cur.lastrowid, "plan_id": plan_id, "batch_id": batch_id,
            "reason": reason, **state}


def list_recalls(conn: sqlite3.Connection, plan_id: int) -> list[dict[str, Any]]:
    get_plan(conn, plan_id)
    out = []
    engine = _engine(conn, plan_id)
    stock = engine.final_stock()
    for r in conn.execute(
        "SELECT * FROM recalls WHERE plan_id = ? ORDER BY id", (plan_id,)
    ).fetchall():
        per_wh = {}
        for w, total in stock.items():
            if total <= 0:
                continue
            b = engine.bounds(int(r["batch_id"]), {"kind": "stock", "warehouse_id": w})
            if b is None:
                b = (0, total)
            if b[1] > 0:
                per_wh[w] = {"min": b[0], "max": b[1]}
        out.append({"id": int(r["id"]), "batch_id": int(r["batch_id"]),
                    "reason": r["reason"], "created_at": r["created_at"],
                    "warehouses": per_wh})
    return out


# --------------------------------------------------------------------- 盘点
def register_count(conn: sqlite3.Connection, plan_id: int, after_event_id: int,
                   counted_at: str,
                   lines: list[dict[str, int]]) -> dict[str, Any]:
    """登记盘点：锚定某笔记账之后，仅在与全部既有记录相容时采纳。"""
    get_plan(conn, plan_id)
    ev = _row(conn, "SELECT * FROM plan_events WHERE id = ? AND plan_id = ?",
              (after_event_id, plan_id))
    batch_ids = set(_batch_ids(conn, plan_id))
    warehouse_ids = {
        int(r["id"]) for r in conn.execute(
            "SELECT id FROM warehouses WHERE plan_id = ?", (plan_id,)).fetchall()
    }
    processed: dict[tuple[int, int], int] = {}
    covered: set[int] = set()
    for ln in lines:
        wid, bid, val = int(ln["warehouse_id"]), int(ln["batch_id"]), int(ln["buckets"])
        if wid not in warehouse_ids:
            raise NotFound(f"仓库不存在或不属于本计划: {wid}")
        if bid not in batch_ids:
            raise NotFound(f"装桶批次不存在或不属于本计划: {bid}")
        if (wid, bid) in processed:
            raise Unprocessable(f"仓 {wid} 的批次 {bid} 桶数重复给出")
        processed[(wid, bid)] = val
        covered.add(wid)
    # 相容性：用一份"假定本次盘点已采纳"的模型检验
    cur = conn.execute(
        "INSERT INTO inventory_counts(plan_id, after_event_id, counted_at, created_at) "
        "VALUES (?, ?, ?, ?)",
        (plan_id, after_event_id, counted_at, utcnow_iso()),
    )
    count_id = int(cur.lastrowid)
    for (wid, bid), val in processed.items():
        conn.execute(
            "INSERT INTO inventory_count_lines(count_id, warehouse_id, batch_id, buckets) "
            "VALUES (?, ?, ?, ?)", (count_id, wid, bid, val),
        )
    bookings, counts, _wh, _ev = _load_model(conn, plan_id)
    engine = flow.Engine(bookings, counts)
    if not engine.feasible(_batch_ids(conn, plan_id)):
        raise Unprocessable("该盘点与已有记录不相容，不存在相容分桶方式；已拒收")
    state = _refresh(conn, plan_id)
    return {
        "id": count_id, "plan_id": plan_id, "after_event_id": after_event_id,
        "counted_at": counted_at,
        "lines": [{"warehouse_id": w, "batch_id": b, "buckets": v}
                  for (w, b), v in sorted(processed.items())],
        **state,
    }


def list_counts(conn: sqlite3.Connection, plan_id: int) -> list[dict[str, Any]]:
    get_plan(conn, plan_id)
    out = []
    for c in conn.execute(
        "SELECT * FROM inventory_counts WHERE plan_id = ? ORDER BY id", (plan_id,)
    ).fetchall():
        lines = [
            {"warehouse_id": int(ln["warehouse_id"]),
             "batch_id": int(ln["batch_id"]),
             "buckets": int(ln["buckets"])}
            for ln in conn.execute(
                "SELECT * FROM inventory_count_lines WHERE count_id = ? ORDER BY warehouse_id, batch_id",
                (c["id"],),
            ).fetchall()
        ]
        out.append({"id": int(c["id"]), "after_event_id": int(c["after_event_id"]),
                    "counted_at": c["counted_at"], "created_at": c["created_at"],
                    "lines": lines})
    return out


# --------------------------------------------------------------------- 处置查询
def disposal(conn: sqlite3.Connection, plan_id: int) -> dict[str, Any]:
    """召回处置清单：封存仓 + 已签收单的通知状态（待通知/已确认/无需通知）。"""
    get_plan(conn, plan_id)
    engine = _engine(conn, plan_id)
    recalled = _recalled_batch_ids(conn, plan_id)
    stock = engine.final_stock()
    sealed = []
    for w, total in sorted(stock.items()):
        if total <= 0:
            continue
        per_batch = {}
        for bid in recalled:
            b = engine.bounds(bid, {"kind": "stock", "warehouse_id": w})
            if b is None:
                b = (0, total)
            per_batch[str(bid)] = {"min": b[0], "max": b[1]}
        if any(v["max"] > 0 for v in per_batch.values()):
            wh = _row(conn, "SELECT * FROM warehouses WHERE id = ?", (w,))
            sealed.append({"warehouse_id": w, "code": wh["code"], "name": wh["name"],
                           "stock_buckets": total, "recalled_batch_bounds": per_batch})

    ledger_to_delivery = {
        int(ev["id"]): int(ev["ref_id"])
        for ev in conn.execute(
            "SELECT * FROM plan_events WHERE plan_id = ? AND kind = 'delivery_signed'",
            (plan_id,),
        ).fetchall()
    }
    notices = []
    for n in conn.execute(
        "SELECT * FROM recall_notices WHERE plan_id = ? ORDER BY id", (plan_id,)
    ).fetchall():
        dl = _row(conn, "SELECT * FROM shelter_deliveries WHERE id = ?",
                  (n["delivery_id"],))
        sh = _row(conn, "SELECT * FROM shelters WHERE id = ?", (dl["shelter_id"],))
        wh = _row(conn, "SELECT * FROM warehouses WHERE id = ?", (dl["warehouse_id"],))
        if n["confirmed_at"] is not None and n["not_required_at"] is not None:
            status = "confirmed"      # 已确认；后来证实无需通知，确认记录保留
        elif n["confirmed_at"] is not None:
            status = "confirmed"
        elif n["not_required_at"] is not None:
            status = "not_required"
        else:
            status = "pending"
        notices.append({
            "notice_id": int(n["id"]), "batch_id": int(n["batch_id"]),
            "delivery_id": int(n["delivery_id"]), "delivery_code": dl["code"],
            "warehouse_id": int(wh["id"]), "warehouse_code": wh["code"],
            "shelter_id": int(sh["id"]), "shelter_code": sh["code"],
            "buckets": int(dl["buckets"]), "status": status,
            "confirmed_at": n["confirmed_at"],
            "not_required_at": n["not_required_at"],
        })
    counts = {"pending": 0, "confirmed": 0, "not_required": 0}
    for n in notices:
        counts[n["status"]] += 1
    return {
        "plan_id": plan_id,
        "recalled_batch_ids": recalled,
        "sealed_warehouses": sealed,
        "notices": notices,
        "notice_counts": counts,
    }


def confirm_notice(conn: sqlite3.Connection, plan_id: int, notice_id: int,
                   note: str | None) -> dict[str, Any]:
    """登记安置点已确认收到通知（保留记录，即使后来证实无需通知）。"""
    get_plan(conn, plan_id)
    n = _row(conn, "SELECT * FROM recall_notices WHERE id = ? AND plan_id = ?",
             (notice_id, plan_id))
    if n["confirmed_at"] is not None:
        raise Conflict("该通知已确认收到，不能重复确认")
    conn.execute("UPDATE recall_notices SET confirmed_at = ? WHERE id = ?",
                 (utcnow_iso(), notice_id))
    return {"notice_id": notice_id, "plan_id": plan_id, "status": "confirmed",
            "note": note}


def list_batches(conn: sqlite3.Connection, plan_id: int) -> list[dict[str, Any]]:
    get_plan(conn, plan_id)
    return [
        {"id": int(b["id"]), "code": b["code"], "receipt_id": int(b["receipt_id"]),
         "warehouse_id": int(b["warehouse_id"]), "buckets": int(b["buckets"]),
         "created_at": b["created_at"]}
        for b in conn.execute(
            "SELECT * FROM bucket_batches WHERE plan_id = ? ORDER BY id", (plan_id,)
        ).fetchall()
    ]


def plan_detail(conn: sqlite3.Connection, plan_id: int) -> dict[str, Any]:
    plan = dict(get_plan(conn, plan_id))
    plan["warehouses"] = [dict(r) for r in conn.execute(
        "SELECT * FROM warehouses WHERE plan_id = ? ORDER BY id", (plan_id,)).fetchall()]
    plan["shelters"] = [dict(r) for r in conn.execute(
        "SELECT * FROM shelters WHERE plan_id = ? ORDER BY id", (plan_id,)).fetchall()]
    plan["batches"] = list_batches(conn, plan_id)
    plan["transfers"] = [dict(r) for r in conn.execute(
        "SELECT * FROM warehouse_transfers WHERE plan_id = ? ORDER BY id",
        (plan_id,)).fetchall()]
    plan["deliveries"] = [dict(r) for r in conn.execute(
        "SELECT * FROM shelter_deliveries WHERE plan_id = ? ORDER BY id",
        (plan_id,)).fetchall()]
    plan["events"] = [dict(r) for r in conn.execute(
        "SELECT * FROM plan_events WHERE plan_id = ? ORDER BY id", (plan_id,)).fetchall()]
    plan["stock"] = [{"warehouse_id": w, "buckets": v}
                     for w, v in sorted(_current_stock(conn, plan_id).items())]
    plan["recalls"] = list_recalls(conn, plan_id)
    return plan
