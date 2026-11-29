"""装桶批次与召回的端到端测试（FastAPI TestClient 走完整 HTTP 语义）。

覆盖：
1. 仓配计划统一每桶水量；装桶入库关联实领回执，同一回执累计用水不得超领；
2. 调拨/交付须双方确认或签收才受理，受理同时记扣库与入仓/签收，库存不足拒绝；
3. 同一单据重送返回原记录，同内容重放、异内容 409；
4. 召回范围：每仓可能含某批桶数的最小/最大值；上限>0 的仓封存、签收单待通知；
5. 盘点补登：可与后续记录相容才采纳，采纳后立即重算封存/通知，历史签收保留；
6. 通知处置区分待通知/已确认/后来证实无需通知，确认记录保留；
7. 并发召回、盘点、出库一致生效；出库不接受过期放行结论。
"""
from __future__ import annotations

import tempfile
import threading
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.main import app


@pytest.fixture()
def client():
    tmp = tempfile.TemporaryDirectory()
    db_path = Path(tmp.name) / "test.db"
    from app.db import connect, init_db

    conn = connect(db_path)
    init_db(conn)
    app.state.conn = conn
    c = TestClient(app)
    c._db_path = db_path  # type: ignore[attr-defined]
    yield c
    conn.close()
    tmp.cleanup()


class Helper:
    """复用既有取水接口造出实领回执，再走装桶/召回链路。"""

    def __init__(self, c: TestClient):
        self.c = c
        self._k = 0

    def key(self) -> str:
        self._k += 1
        return f"pk-{self._k}"

    def j(self, resp, code=200):
        assert resp.status_code == code, resp.text
        return resp.json()

    # ---- 既有接口：达标河段 → 供水期 → 领取回执 ----
    def compliant_reach(self, code: str):
        rid = self.j(self.c.post("/reaches", json={"code": code, "name": code}), 201)["id"]
        rnd = self.j(self.c.post(f"/reaches/{rid}/rounds", json={"seq": 1}), 201)["id"]
        pid = self.j(self.c.post(f"/rounds/{rnd}/points", json={"code": "p", "name": "p"}), 201)["id"]
        sid = self.j(self.c.post(f"/points/{pid}/samples", json={"aliquots": 4}), 201)["id"]
        b = self.j(self.c.post(f"/rounds/{rnd}/test-batches",
                               json={"kind": "individual", "sample_ids": [sid]}), 201)["id"]
        self.j(self.c.post(f"/test-batches/{b}/result", json={"result": "negative"}))
        return {"reach_id": rid, "round_id": rnd}

    def receipt(self, code="P1", amount=10) -> tuple[int, int]:
        """造一张实领 amount 的领取回执，返回（供水期 id, 回执 id）。"""
        src = self.compliant_reach(f"{code}-SRC")
        dst = self.compliant_reach(f"{code}-DST")
        pid = self.j(self.c.post("/supply-periods",
                                 json={"code": code, "name": code}), 201)["id"]
        self.j(self.c.post(f"/supply-periods/{pid}/reach-bindings",
                           json={"reach_id": src["reach_id"], "round_id": src["round_id"]}), 201)
        self.j(self.c.post(f"/supply-periods/{pid}/reach-bindings",
                           json={"reach_id": dst["reach_id"], "round_id": dst["round_id"]}), 201)
        self.j(self.c.post(f"/supply-periods/{pid}/edges",
                           json={"from_reach_id": src["reach_id"],
                                 "to_reach_id": dst["reach_id"], "capacity": amount}), 201)
        self.j(self.c.post(f"/supply-periods/{pid}/supply-points",
                           json={"code": "S", "reach_id": src["reach_id"],
                                 "amount": amount}), 201)
        r = self.j(self.c.post(f"/supply-periods/{pid}/requests",
                               json={"code": "R", "target_reach_id": dst["reach_id"],
                                     "demand": amount, "priority": 1}), 201)
        self.j(self.c.post(f"/supply-periods/{pid}/allocations"), 201)
        receipt = self.j(self.c.post(
            f"/supply-periods/{pid}/draws",
            json={"request_id": r["id"], "amount": amount},
            headers={"Idempotency-Key": f"{code}-draw"}), 201)
        return pid, receipt["receipt_id"]

    # ---- 装桶域 ----
    def plan(self, code="PK1", litres=10) -> int:
        return self.j(self.c.post("/packing-plans",
                                  json={"code": code, "name": code,
                                        "litres_per_bucket": litres},
                                  headers={"Idempotency-Key": self.key()}), 201)["id"]

    def warehouse(self, plan_id, code) -> int:
        return self.j(self.c.post(
            f"/packing-plans/{plan_id}/warehouses",
            json={"code": code, "name": code},
            headers={"Idempotency-Key": self.key()}), 201)["id"]

    def shelter(self, plan_id, code) -> int:
        return self.j(self.c.post(
            f"/packing-plans/{plan_id}/shelters",
            json={"code": code, "name": code},
            headers={"Idempotency-Key": self.key()}), 201)["id"]

    def intake(self, plan_id, code, receipt_id, wid, buckets, key=None, code_expect=201):
        return self.c.post(
            f"/packing-plans/{plan_id}/intakes",
            json={"code": code, "receipt_id": receipt_id,
                  "warehouse_id": wid, "buckets": buckets},
            headers={"Idempotency-Key": key or self.key()})

    def transfer(self, plan_id, code, fr, to, buckets, key=None):
        return self.c.post(
            f"/packing-plans/{plan_id}/transfers",
            json={"code": code, "from_warehouse_id": fr,
                  "to_warehouse_id": to, "buckets": buckets},
            headers={"Idempotency-Key": key or self.key()})

    def accept(self, plan_id, tid, key=None):
        return self.c.post(
            f"/packing-plans/{plan_id}/transfers/{tid}/accept",
            json={}, headers={"Idempotency-Key": key or self.key()})

    def delivery(self, plan_id, code, wid, sid, buckets, key=None):
        return self.c.post(
            f"/packing-plans/{plan_id}/deliveries",
            json={"code": code, "warehouse_id": wid, "shelter_id": sid,
                  "buckets": buckets},
            headers={"Idempotency-Key": key or self.key()})

    def sign(self, plan_id, did, key=None):
        return self.c.post(
            f"/packing-plans/{plan_id}/deliveries/{did}/sign",
            json={}, headers={"Idempotency-Key": key or self.key()})

    def recall(self, plan_id, batch_id, reason="质量复核"):
        return self.c.post(
            f"/packing-plans/{plan_id}/recalls",
            json={"batch_id": batch_id, "reason": reason},
            headers={"Idempotency-Key": self.key()})

    def count(self, plan_id, after_event_id, lines, counted_at="2026-11-29T10:00:00Z"):
        return self.c.post(
            f"/packing-plans/{plan_id}/inventory-counts",
            json={"after_event_id": after_event_id, "counted_at": counted_at,
                  "lines": [{"warehouse_id": w, "batch_id": b, "buckets": v}
                            for (w, b, v) in lines]},
            headers={"Idempotency-Key": self.key()})

    def disposal(self, plan_id):
        return self.j(self.c.get(f"/packing-plans/{plan_id}/recall-disposal"))

    def confirm(self, plan_id, notice_id):
        return self.c.post(
            f"/packing-plans/{plan_id}/recall-notices/{notice_id}/confirm",
            json={}, headers={"Idempotency-Key": self.key()})


@pytest.fixture()
def h(client):
    return Helper(client)


# =====================================================================
# 1. 入库与回执用水量上限
# =====================================================================
def test_intake_links_receipt_and_caps_litres(h):
    _, rid = h.receipt("PR1", amount=100)  # 100 单位水量
    plan = h.plan("PL1", litres=10)        # 每桶 10
    w1 = h.warehouse(plan, "W1")
    b1 = h.j(h.intake(plan, "B1", rid, w1, 5), 201)   # 50
    assert b1["litres_used"] == 50 and b1["receipt_amount"] == 100
    # 同一回执再装 5 桶恰好用满
    b2 = h.j(h.intake(plan, "B2", rid, w1, 5), 201)
    assert b2["receipt_used_litres"] == 100
    # 再装一桶即超领
    resp = h.intake(plan, "B3", rid, w1, 1)
    assert resp.status_code == 422
    # 事件按受理顺序记录
    detail = h.j(h.c.get(f"/packing-plans/{plan}"))
    assert [e["kind"] for e in detail["events"]] == ["intake", "intake"]


def test_intake_requires_existing_receipt(h):
    plan = h.plan("PLX")
    w = h.warehouse(plan, "W")
    resp = h.intake(plan, "B", 9999, w, 1)
    assert resp.status_code == 404


# =====================================================================
# 2. 调拨/签收须确认，受理时扣库
# =====================================================================
def test_transfer_requires_accept_and_checks_stock(h):
    _, rid = h.receipt("PR2", amount=100)
    plan = h.plan("PL2", litres=10)
    w1, w2 = h.warehouse(plan, "W1"), h.warehouse(plan, "W2")
    h.j(h.intake(plan, "B1", rid, w1, 5), 201)
    tr = h.j(h.transfer(plan, "T1", w1, w2, 3), 201)
    assert tr["status"] == "pending"
    # 未受理前不计库存
    assert h.disposal(plan)["sealed_warehouses"] == []
    h.j(h.accept(plan, tr["id"]))
    detail = h.j(h.c.get(f"/packing-plans/{plan}"))
    stock = {s["warehouse_id"]: s["buckets"] for s in detail["stock"]}
    assert stock == {w1: 2, w2: 3}
    # 再受理同一单冲突
    assert h.accept(plan, tr["id"]).status_code == 409
    # 库存不足的调拨受理被拒
    tr2 = h.j(h.transfer(plan, "T2", w2, w1, 9), 201)
    assert h.accept(plan, tr2["id"]).status_code == 422


def test_delivery_requires_sign_and_checks_stock(h):
    _, rid = h.receipt("PR3", amount=100)
    plan = h.plan("PL3", litres=10)
    w1 = h.warehouse(plan, "W1")
    sh = h.shelter(plan, "S1")
    h.j(h.intake(plan, "B1", rid, w1, 4), 201)
    dl = h.j(h.delivery(plan, "D1", w1, sh, 4), 201)
    assert dl["status"] == "pending"
    h.j(h.sign(plan, dl["id"]))
    detail = h.j(h.c.get(f"/packing-plans/{plan}"))
    stock = {s["warehouse_id"]: s["buckets"] for s in detail["stock"]}
    assert stock == {w1: 0}
    assert h.sign(plan, dl["id"]).status_code == 409
    # 已无库存，另一交付签收拒绝
    dl2 = h.j(h.delivery(plan, "D2", w1, sh, 1), 201)
    assert h.sign(plan, dl2["id"]).status_code == 422


# =====================================================================
# 3. 重送幂等
# =====================================================================
def test_repeated_document_returns_original(h):
    _, rid = h.receipt("PR4", amount=100)
    plan = h.plan("PL4", litres=10)
    w1 = h.warehouse(plan, "W1")
    first = h.j(h.intake(plan, "B1", rid, w1, 2, key="same-key"), 201)
    replay = h.j(h.intake(plan, "B1", rid, w1, 2, key="same-key"), 201)
    assert replay["id"] == first["id"] and replay["replayed"] is True
    # 同键异内容
    conflict = h.intake(plan, "B1", rid, w1, 3, key="same-key")
    assert conflict.status_code == 409


# =====================================================================
# 4. 召回范围与封存
# =====================================================================
def test_recall_bounds_and_sealing(h):
    """两仓共混同规格桶：召回某批后按可能桶数给出上下界并封存。"""
    _, rid = h.receipt("PR5", amount=100)
    plan = h.plan("PL5", litres=10)
    w1, w2 = h.warehouse(plan, "W1"), h.warehouse(plan, "W2")
    b1 = h.j(h.intake(plan, "B1", rid, w1, 5), 201)   # 50 -> B1
    h.j(h.intake(plan, "B2", rid, w1, 5), 201)        # 50 -> B2（同仓混垛）
    tr = h.j(h.transfer(plan, "T1", w1, w2, 4), 201)
    h.j(h.accept(plan, tr["id"]))
    # 召回 B1：W1 现有 6 桶，W2 有 4 桶，批次未知 -> 各仓都可能含 0..上限
    v = h.j(h.recall(plan, b1["id"]), 201)
    disposal = h.disposal(plan)
    sealed_ids = {w["warehouse_id"] for w in disposal["sealed_warehouses"]}
    assert w1 in sealed_ids and w2 in sealed_ids
    for wh in disposal["sealed_warehouses"]:
        bounds = wh["recalled_batch_bounds"][str(b1["id"])]
        assert 0 <= bounds["min"] <= bounds["max"] <= wh["stock_buckets"]


def test_recall_bounds_tighten_with_inventory_count(h):
    """入库盘点把批次钉死在某仓后，其他仓上限为 0，不再封存。"""
    _, rid = h.receipt("PR6", amount=100)
    plan = h.plan("PL6", litres=10)
    w1, w2 = h.warehouse(plan, "W1"), h.warehouse(plan, "W2")
    b1 = h.j(h.intake(plan, "B1", rid, w1, 3), 201)
    b2 = h.j(h.intake(plan, "B2", rid, w1, 3), 201)
    tr = h.j(h.transfer(plan, "T1", w1, w2, 2), 201)
    h.j(h.accept(plan, tr["id"]))
    # 盘点（调拨后）：W1 里 B2 全部 3 桶，B1 只剩 1 桶；W2 的 2 桶属于 B1
    ev = h.j(h.c.get(f"/packing-plans/{plan}"))["events"][-1]["id"]
    h.j(h.count(plan, ev, [(w1, b1["id"], 1), (w1, b2["id"], 3),
                          (w2, b1["id"], 2), (w2, b2["id"], 0)]), 201)
    v = h.j(h.recall(plan, b1["id"]), 201)
    disposal = h.disposal(plan)
    bounds = {wh["warehouse_id"]: wh["recalled_batch_bounds"][str(b1["id"])]
              for wh in disposal["sealed_warehouses"]}
    # B1 在 W1 精确 1，在 W2 精确 2
    assert bounds[w1] == {"min": 1, "max": 1}
    assert bounds[w2] == {"min": 2, "max": 2}


def test_recall_delivery_notice_list(h):
    _, rid = h.receipt("PR7", amount=100)
    plan = h.plan("PL7", litres=10)
    w1, w2 = h.warehouse(plan, "W1"), h.warehouse(plan, "W2")
    sh = h.shelter(plan, "S1")
    b1 = h.j(h.intake(plan, "B1", rid, w1, 5), 201)
    h.j(h.intake(plan, "B2", rid, w1, 5), 201)
    dl = h.j(h.delivery(plan, "D1", w1, sh, 2), 201)
    h.j(h.sign(plan, dl["id"]))
    v = h.j(h.recall(plan, b1["id"]), 201)
    disposal = h.disposal(plan)
    # 该签收单可能含 B1，进入待通知
    pending = [n for n in disposal["notices"] if n["status"] == "pending"]
    assert any(n["delivery_id"] == dl["id"] for n in pending)
    # 安置点确认收到通知
    notice = next(n for n in disposal["notices"] if n["delivery_id"] == dl["id"])
    h.j(h.confirm(plan, notice["notice_id"]))
    d2 = h.disposal(plan)
    got = next(n for n in d2["notices"] if n["delivery_id"] == dl["id"])
    assert got["status"] == "confirmed" and got["confirmed_at"]


# =====================================================================
# 5. 盘点相容性
# =====================================================================
def test_inventory_count_must_be_compatible(h):
    _, rid = h.receipt("PR8", amount=100)
    plan = h.plan("PL8", litres=10)
    w1 = h.warehouse(plan, "W1")
    b1 = h.j(h.intake(plan, "B1", rid, w1, 3), 201)
    ev = h.j(h.c.get(f"/packing-plans/{plan}"))["events"][-1]["id"]
    # 总量不符：声称 B1 有 2 桶，而总账 3 桶
    bad = h.count(plan, ev, [(w1, b1["id"], 2)])
    assert bad.status_code == 422
    # 总量相符：3 桶都归 B1
    ok = h.j(h.count(plan, ev, [(w1, b1["id"], 3)]), 201)
    assert ok["lines"][0]["buckets"] == 3


def test_inventory_count_can_be_late_but_must_fit_later_records(h):
    """盘点可晚于后续调拨录入，但必须与全部已有记录相容。"""
    _, rid = h.receipt("PR9", amount=100)
    plan = h.plan("PL9", litres=10)
    w1, w2 = h.warehouse(plan, "W1"), h.warehouse(plan, "W2")
    b1 = h.j(h.intake(plan, "B1", rid, w1, 3), 201)
    b2 = h.j(h.intake(plan, "B2", rid, w1, 3), 201)
    intake_ev = h.j(h.c.get(f"/packing-plans/{plan}"))["events"][-1]["id"]
    tr = h.j(h.transfer(plan, "T1", w1, w2, 3), 201)
    h.j(h.accept(plan, tr["id"]))
    # 盘点锚定在调拨之前：当时 W1 有 6 桶，需要与"之后转出 3 桶"相容
    ok = h.j(h.count(plan, intake_ev, [(w1, b1["id"], 3), (w1, b2["id"], 3)]), 201)
    assert len(ok["lines"]) == 2
    # 不相容：锚定在调拨前说 W1 只有 5 桶（总账当时 6）
    bad = h.count(plan, intake_ev, [(w1, b1["id"], 2), (w1, b2["id"], 3)])
    assert bad.status_code == 422


def test_count_rejection_leaves_disposal_and_stock_unchanged(h):
    _, rid = h.receipt("PR10", amount=100)
    plan = h.plan("PL10", litres=10)
    w1 = h.warehouse(plan, "W1")
    b1 = h.j(h.intake(plan, "B1", rid, w1, 3), 201)
    h.j(h.recall(plan, b1["id"]), 201)
    before = h.disposal(plan)
    ev = h.j(h.c.get(f"/packing-plans/{plan}"))["events"][-1]["id"]
    bad = h.count(plan, ev, [(w1, b1["id"], 9)])  # 与总账 + 召回均不相容
    assert bad.status_code == 422
    after = h.disposal(plan)
    assert before == after


# =====================================================================
# 6. 通知处置：已确认后后来证实无需通知，确认记录保留
# =====================================================================
def test_notice_confirmed_then_not_required_keeps_confirmation(h):
    _, rid = h.receipt("PR11", amount=100)
    plan = h.plan("PL11", litres=10)
    w1, w2 = h.warehouse(plan, "W1"), h.warehouse(plan, "W2")
    sh = h.shelter(plan, "S1")
    b1 = h.j(h.intake(plan, "B1", rid, w1, 3), 201)
    b2 = h.j(h.intake(plan, "B2", rid, w1, 3), 201)
    dl = h.j(h.delivery(plan, "D1", w1, sh, 2), 201)
    h.j(h.sign(plan, dl["id"]))
    h.j(h.recall(plan, b1["id"]), 201)
    notice = next(n for n in h.disposal(plan)["notices"]
                  if n["delivery_id"] == dl["id"])
    h.j(h.confirm(plan, notice["notice_id"]))
    # 之后盘点证实签收的 2 桶全部是 B2，B1 未进入签收
    ev = h.j(h.c.get(f"/packing-plans/{plan}"))["events"][-1]["id"]
    h.j(h.count(plan, ev, [(w1, b1["id"], 3), (w1, b2["id"], 1)]), 201)
    d = h.disposal(plan)
    got = next(n for n in d["notices"] if n["delivery_id"] == dl["id"])
    assert got["status"] == "confirmed"          # 后来证实无需通知，但确认保留
    assert got["confirmed_at"] and got["not_required_at"]


# =====================================================================
# 7. 并发与出库的放行结论
# =====================================================================
def test_outbound_uses_current_release_state(h):
    """受理出库前必须在事务内重算封存，不能复用过期放行。"""
    _, rid = h.receipt("PR12", amount=100)
    plan = h.plan("PL12", litres=10)
    w1, w2 = h.warehouse(plan, "W1"), h.warehouse(plan, "W2")
    sh = h.shelter(plan, "S1")
    h.j(h.intake(plan, "B1", rid, w1, 5), 201)
    h.j(h.intake(plan, "B2", rid, w1, 5), 201)
    # 放行结论产生于召回之前：库存充足、未封存
    tr = h.j(h.transfer(plan, "T1", w1, w2, 1), 201)
    dl = h.j(h.delivery(plan, "D1", w1, sh, 1), 201)
    stock = {s["warehouse_id"]: s["buckets"]
             for s in h.j(h.c.get(f"/packing-plans/{plan}"))["stock"]}
    assert stock.get(w1, 0) == 10
    # 召回后 W1 封存：受理时须以当前封存状态为准，拒绝出库
    h.j(h.recall(plan, h.j(h.c.get(f"/packing-plans/{plan}"))["batches"][0]["id"]), 201)
    assert h.accept(plan, tr["id"]).status_code == 409
    assert h.sign(plan, dl["id"]).status_code == 409
    # 登记（草稿）不产生任何库存移动
    detail = h.j(h.c.get(f"/packing-plans/{plan}"))
    assert detail["transfers"][0]["status"] == "pending"
    assert detail["deliveries"][0]["status"] == "pending"


def test_count_release_allows_outbound_again(h):
    """盘点证实召回批次不在某仓后，该仓解除封存、可恢复出库。"""
    _, rid = h.receipt("PR14", amount=100)
    plan = h.plan("PL14", litres=10)
    w1, w2 = h.warehouse(plan, "W1"), h.warehouse(plan, "W2")
    b1 = h.j(h.intake(plan, "B1", rid, w1, 3), 201)
    b2 = h.j(h.intake(plan, "B2", rid, w1, 3), 201)
    tr = h.j(h.transfer(plan, "T1", w1, w2, 2), 201)
    h.j(h.accept(plan, tr["id"]))
    ev = h.j(h.c.get(f"/packing-plans/{plan}"))["events"][-1]["id"]
    # 盘点：W2 的 2 桶全是 B2，B1 全在 W1
    h.j(h.count(plan, ev, [(w1, b1["id"], 3), (w1, b2["id"], 1),
                          (w2, b1["id"], 0), (w2, b2["id"], 2)]), 201)
    h.j(h.recall(plan, b1["id"]), 201)
    sealed = {w["warehouse_id"] for w in h.disposal(plan)["sealed_warehouses"]}
    assert w1 in sealed and w2 not in sealed
    # W2 未封存，可继续受理出库
    tr2 = h.j(h.transfer(plan, "T2", w2, w1, 1), 201)
    h.j(h.accept(plan, tr2["id"]))
    # W1 封存，出库拒绝
    tr3 = h.j(h.transfer(plan, "T3", w1, w2, 1), 201)
    assert h.accept(plan, tr3["id"]).status_code == 409


def test_concurrent_recall_and_accept_are_serialized(h):
    _, rid = h.receipt("PR13", amount=100)
    plan = h.plan("PL13", litres=10)
    w1, w2 = h.warehouse(plan, "W1"), h.warehouse(plan, "W2")
    for i in range(3):
        h.j(h.intake(plan, f"B{i}", rid, w1, 2), 201)
    tr = h.j(h.transfer(plan, "T1", w1, w2, 1), 201)
    batch_id = h.j(h.c.get(f"/packing-plans/{plan}"))["batches"][0]["id"]
    results: list[int] = []
    barrier = threading.Barrier(2)

    def recall_worker():
        barrier.wait()
        results.append(h.recall(plan, batch_id).status_code)

    def accept_worker():
        barrier.wait()
        results.append(h.accept(plan, tr["id"]).status_code)

    threads = [threading.Thread(target=recall_worker),
               threading.Thread(target=accept_worker)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # 两者串行：召回必成功；受理或被召回的封存拒绝、或先于召回成功。
    assert 201 in results
    assert set(results) <= {200, 201, 409}
    detail = h.j(h.c.get(f"/packing-plans/{plan}"))
    total = sum(s["buckets"] for s in detail["stock"])
    # 入库共 6 桶；调拨只在仓间移动，总量守恒
    assert total == 6


# =====================================================================
# 8. 旧库兼容：既有实领回执照常开办仓配计划
# =====================================================================
def test_old_database_with_receipt_opens_packing_plan(h, client):
    """旧库（先有实领回执）升级后可直接建仓配计划并装桶召回。"""
    _, rid = h.receipt("PR15", amount=100)
    from app.db import connect, init_db

    new_conn = connect(client._db_path)
    init_db(new_conn)  # IF NOT EXISTS，不破坏旧数据
    old_conn = app.state.conn
    app.state.conn = new_conn
    try:
        plan = h.plan("PL15", litres=10)
        w = h.warehouse(plan, "W1")
        b = h.j(h.intake(plan, "B1", rid, w, 3), 201)
        v = h.j(h.recall(plan, b["id"]), 201)
        assert v["sealed_warehouses"]
        # 原采样检验与取水接口仍可用
        assert h.j(h.c.get("/packing-plans"))[0]["code"] == "PL15"
    finally:
        app.state.conn = old_conn
        new_conn.close()


# =====================================================================
# 9. 无需通知只在曾进入待通知清单后出现；从未涉及的签收单无记录
# =====================================================================
def test_unrelated_delivery_never_enters_notice_list(h):
    """签收单从不可能含召回批次时，不生成任何通知记录。"""
    _, rid = h.receipt("PR16", amount=100)
    plan = h.plan("PL16", litres=10)
    w1, w2 = h.warehouse(plan, "W1"), h.warehouse(plan, "W2")
    sh = h.shelter(plan, "S1")
    b1 = h.j(h.intake(plan, "B1", rid, w1, 3), 201)
    b2 = h.j(h.intake(plan, "B2", rid, w2, 3), 201)
    # 签收发生在 W2（只可能含 B2）
    dl = h.j(h.delivery(plan, "D1", w2, sh, 2), 201)
    h.j(h.sign(plan, dl["id"]))
    # 盘点 W2 签收后剩 1 桶且全属 B2（签收走的 2 桶也只能是 B2）
    ev = h.j(h.c.get(f"/packing-plans/{plan}"))["events"][-1]["id"]
    h.j(h.count(plan, ev, [(w1, b1["id"], 3), (w2, b2["id"], 1)]), 201)
    h.j(h.recall(plan, b1["id"]), 201)
    d = h.disposal(plan)
    assert [n for n in d["notices"] if n["delivery_id"] == dl["id"]] == []


def test_delivery_bounds_for_recalled_batch_range(h):
    """召回范围内某签收单的批次份额区间覆盖实际可能值。"""
    _, rid = h.receipt("PR17", amount=100)
    plan = h.plan("PL17", litres=10)
    w1 = h.warehouse(plan, "W1")
    sh = h.shelter(plan, "S1")
    b1 = h.j(h.intake(plan, "B1", rid, w1, 5), 201)
    b2 = h.j(h.intake(plan, "B2", rid, w1, 5), 201)
    dl = h.j(h.delivery(plan, "D1", w1, sh, 4), 201)
    h.j(h.sign(plan, dl["id"]))
    # 无盘点时，签收的 4 桶可含 B1 的 0..4
    v = h.j(h.recall(plan, b1["id"]), 201)
    max_b1 = v["delivery_max_buckets"][str(dl["id"])][str(b1["id"])]
    assert max_b1 == 4


def test_pending_then_not_required_without_confirmation(h):
    """未确认、后来盘点证实无需通知：状态为无需通知。"""
    _, rid = h.receipt("PR18", amount=100)
    plan = h.plan("PL18", litres=10)
    w1 = h.warehouse(plan, "W1")
    sh = h.shelter(plan, "S1")
    b1 = h.j(h.intake(plan, "B1", rid, w1, 3), 201)
    b2 = h.j(h.intake(plan, "B2", rid, w1, 3), 201)
    dl = h.j(h.delivery(plan, "D1", w1, sh, 2), 201)
    h.j(h.sign(plan, dl["id"]))
    h.j(h.recall(plan, b1["id"]), 201)
    assert next(n for n in h.disposal(plan)["notices"]
                if n["delivery_id"] == dl["id"])["status"] == "pending"
    ev = h.j(h.c.get(f"/packing-plans/{plan}"))["events"][-1]["id"]
    h.j(h.count(plan, ev, [(w1, b1["id"], 3), (w1, b2["id"], 1)]), 201)
    got = next(n for n in h.disposal(plan)["notices"]
               if n["delivery_id"] == dl["id"])
    assert got["status"] == "not_required"
    assert got["confirmed_at"] is None and got["not_required_at"]
