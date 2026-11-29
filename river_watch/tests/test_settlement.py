"""输水费用结算的端到端测试（FastAPI TestClient 走完整 HTTP 语义）。

覆盖：
1. 费用导入：每条实际水路每条经过边各一条费用、金额=实领量×费率、
   一张回执只入账一次（同键重放 / 同内容核对 / 改费率拒绝）；
2. 争议：提出即暂停新汇款；确认 / 改金额（含归零）/ 改单位三组处理，
   多付退回、欠付补足、责任改派后原退款与新应付分别结算；
3. 汇款指令：登记即在途并占用付款方资金、部分金额合开、同费用同对
   单位只许一个方向在途、到账/未付款两种终态确认、流水号全局唯一；
4. 幂等重放、并发次序、重启续办与旧库兼容、结算查询可核对。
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
    def __init__(self, c: TestClient):
        self.c = c
        self._k = 0

    def key(self) -> str:
        self._k += 1
        return f"key-{self._k}"

    def j(self, resp, code=200):
        assert resp.status_code == code, resp.text
        return resp.json()

    # ---- 复用既有接口搭建达标河段与取水回执 ----
    def compliant_reach(self, code: str, aliquots: int = 4):
        rid = self.j(self.c.post("/reaches", json={"code": code, "name": code}), 201)["id"]
        rnd = self.j(self.c.post(f"/reaches/{rid}/rounds", json={"seq": 1}), 201)["id"]
        pid = self.j(self.c.post(f"/rounds/{rnd}/points", json={"code": "p", "name": "p"}), 201)["id"]
        sid = self.j(self.c.post(f"/points/{pid}/samples", json={"aliquots": aliquots}), 201)["id"]
        b = self.j(self.c.post(
            f"/rounds/{rnd}/test-batches",
            json={"kind": "individual", "sample_ids": [sid]}), 201)["id"]
        self.j(self.c.post(f"/test-batches/{b}/result", json={"result": "negative"}))
        return {"reach_id": rid, "round_id": rnd, "point_id": pid, "sample_id": sid}

    def period(self, code="W1"):
        return self.j(self.c.post("/supply-periods", json={"code": code, "name": code}), 201)["id"]

    def bind(self, pid, info):
        self.j(self.c.post(f"/supply-periods/{pid}/reach-bindings",
                           json={"reach_id": info["reach_id"], "round_id": info["round_id"]}), 201)

    def edge(self, pid, fr, to, cap):
        return self.j(self.c.post(f"/supply-periods/{pid}/edges",
                                  json={"from_reach_id": fr, "to_reach_id": to,
                                        "capacity": cap}), 201)["id"]

    def supply(self, pid, code, reach_id, amount):
        return self.j(self.c.post(f"/supply-periods/{pid}/supply-points",
                                  json={"code": code, "reach_id": reach_id,
                                        "amount": amount}), 201)["id"]

    def request(self, pid, code, target, demand, priority):
        return self.j(self.c.post(f"/supply-periods/{pid}/requests",
                                  json={"code": code, "target_reach_id": target,
                                        "demand": demand, "priority": priority}), 201)["id"]

    def allocate(self, pid):
        return self.j(self.c.post(f"/supply-periods/{pid}/allocations"), 201)

    def draw(self, pid, request_id, amount, key=None, code=201):
        resp = self.c.post(f"/supply-periods/{pid}/draws",
                           json={"request_id": request_id, "amount": amount},
                           headers={"Idempotency-Key": key or self.key()})
        return self.j(resp, code)

    # ---- 结算域 ----
    def unit(self, code, key=None):
        return self.j(self.c.post("/settlement/units", json={"code": code, "name": code},
                                  headers={"Idempotency-Key": key or self.key()}), 201)["id"]

    def deposit(self, unit_id, amount, ref, key=None, code=201):
        resp = self.c.post("/settlement/deposits",
                           json={"unit_id": unit_id, "amount": amount, "external_ref": ref},
                           headers={"Idempotency-Key": key or self.key()})
        assert resp.status_code == code, resp.text
        return resp.json()

    def import_charges(self, receipt_id, payer, edge_rates, key=None, code=201):
        resp = self.c.post("/settlement/charge-imports",
                           json={"receipt_id": receipt_id, "payer_unit_id": payer,
                                 "edge_rates": edge_rates},
                           headers={"Idempotency-Key": key or self.key()})
        assert resp.status_code == code, resp.text
        return resp.json()

    def dispute(self, charge_id, reason="有异议", key=None, code=201):
        resp = self.c.post(f"/settlement/charges/{charge_id}/disputes",
                           json={"reason": reason},
                           headers={"Idempotency-Key": key or self.key()})
        assert resp.status_code == code, resp.text
        return resp.json()

    def resolve(self, dispute_id, key=None, code=200, **body):
        body.setdefault("reason", "处理完毕")
        resp = self.c.post(f"/settlement/disputes/{dispute_id}/resolve",
                           json=body, headers={"Idempotency-Key": key or self.key()})
        assert resp.status_code == code, resp.text
        return resp.json()

    def order(self, payer, payee, lines, key=None, code=201):
        resp = self.c.post("/settlement/orders",
                           json={"payer_unit_id": payer, "payee_unit_id": payee,
                                 "lines": lines},
                           headers={"Idempotency-Key": key or self.key()})
        assert resp.status_code == code, resp.text
        return resp.json()

    def confirm_received(self, order_id, ref, key=None, code=200):
        resp = self.c.post(f"/settlement/orders/{order_id}/confirm-received",
                           json={"external_ref": ref},
                           headers={"Idempotency-Key": key or self.key()})
        assert resp.status_code == code, resp.text
        return resp.json()

    def confirm_unpaid(self, order_id, key=None, code=200):
        resp = self.c.post(f"/settlement/orders/{order_id}/confirm-unpaid",
                           json={}, headers={"Idempotency-Key": key or self.key()})
        assert resp.status_code == code, resp.text
        return resp.json()

    def funds(self, unit_id):
        return self.j(self.c.get(f"/settlement/units/{unit_id}"))

    def charge(self, charge_id):
        return self.j(self.c.get(f"/settlement/charges/{charge_id}"))


@pytest.fixture()
def h(client):
    return Helper(client)


def build_chain(h: Helper, volume: int = 6):
    """UP→MID→DOWN 单路径两边；全部领取后返回导入所需素材。"""
    up, mid, down = (h.compliant_reach(x) for x in ("UP", "MID", "DOWN"))
    pid = h.period()
    for info in (up, mid, down):
        h.bind(pid, info)
    e1 = h.edge(pid, up["reach_id"], mid["reach_id"], volume)
    e2 = h.edge(pid, mid["reach_id"], down["reach_id"], volume)
    h.supply(pid, "S1", up["reach_id"], volume)
    req = h.request(pid, "R", down["reach_id"], volume, 1)
    h.allocate(pid)
    receipt = h.draw(pid, req, volume)
    return {"period_id": pid, "receipt": receipt, "e1": e1, "e2": e2,
            "request_id": req, "up": up, "mid": mid, "down": down}


def import_two_edges(h: Helper, env, payer, payee1, payee2, rate1=2, rate2=3, key=None):
    return h.import_charges(
        env["receipt"]["receipt_id"], payer,
        [{"edge_id": env["e1"], "payee_unit_id": payee1, "rate": rate1},
         {"edge_id": env["e2"], "payee_unit_id": payee2, "rate": rate2}],
        key=key)


# =====================================================================
# 1. 费用导入
# =====================================================================
def test_import_creates_one_charge_per_path_edge(h):
    env = build_chain(h, volume=6)
    payer, e1u, e2u = h.unit("PAYER"), h.unit("EDGE1"), h.unit("EDGE2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    assert imp["reconciled"] is False and imp["replayed"] is False
    assert len(imp["charges"]) == 2                      # 1 条水路 × 2 条经过边
    by_edge = {c["edge_id"]: c for c in imp["charges"]}
    assert by_edge[env["e1"]]["amount"] == 6 * 2         # 金额 = 该路实领量 × 费率
    assert by_edge[env["e2"]]["amount"] == 6 * 3
    assert imp["total_amount"] == 12 + 18
    # 费用详情可核对到原水路
    detail = h.charge(by_edge[env["e1"]]["charge_id"])
    assert detail["water_path"]["edges"][0]["edge_id"] == env["e1"]
    assert detail["water_path"]["volume"] == 6
    st = detail["settlements"][0]
    assert st["recognized"] is True and st["payable"] == 12
    assert st["net_received"] == 0 and st["outstanding"] == 12


def test_import_split_paths_one_charge_per_path_edge(h):
    """两个供水点拆水：2 条路径 × 各 1 条边 = 2 条费用。"""
    a, b, dst = (h.compliant_reach(x) for x in ("A", "B", "DST"))
    pid = h.period()
    for info in (a, b, dst):
        h.bind(pid, info)
    ea = h.edge(pid, a["reach_id"], dst["reach_id"], 3)
    eb = h.edge(pid, b["reach_id"], dst["reach_id"], 4)
    h.supply(pid, "SA", a["reach_id"], 3)
    h.supply(pid, "SB", b["reach_id"], 4)
    req = h.request(pid, "R", dst["reach_id"], 7, 1)
    h.allocate(pid)
    receipt = h.draw(pid, req, 7)
    assert len(receipt["paths"]) == 2
    payer, eu = h.unit("P"), h.unit("E")
    imp = h.import_charges(receipt["receipt_id"], payer, [
        {"edge_id": ea, "payee_unit_id": eu, "rate": 1},
        {"edge_id": eb, "payee_unit_id": eu, "rate": 2},
    ])
    amounts = sorted(c["amount"] for c in imp["charges"])
    assert amounts == [3 * 1, 4 * 2]                     # 各路实领量 × 各自费率


def test_import_same_receipt_only_once_and_never_overwritten(h):
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    rates = [{"edge_id": env["e1"], "payee_unit_id": e1u, "rate": 2},
             {"edge_id": env["e2"], "payee_unit_id": e2u, "rate": 3}]
    first = h.import_charges(env["receipt"]["receipt_id"], payer, rates, key="imp-1")
    # 同键同内容重放：返回原导入批
    replay = h.import_charges(env["receipt"]["receipt_id"], payer, rates, key="imp-1")
    assert replay["replayed"] is True and replay["import_id"] == first["import_id"]
    # 同键异内容 → 409
    h.import_charges(env["receipt"]["receipt_id"], payer,
                     [dict(r, rate=9) for r in rates], key="imp-1", code=409)
    # 换键同内容：核对到原费用，不重复入账
    again = h.import_charges(env["receipt"]["receipt_id"], payer, rates, key="imp-2")
    assert again["reconciled"] is True and again["import_id"] == first["import_id"]
    # 换键改费率：拒绝覆盖
    h.import_charges(env["receipt"]["receipt_id"], payer,
                     [dict(r, rate=9) for r in rates], key="imp-3", code=409)
    charges = h.j(h.c.get(f"/settlement/charges?receipt_id={env['receipt']['receipt_id']}"))
    assert len(charges) == 2                             # 仍只有最初两条


def test_import_validations(h):
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    rid = env["receipt"]["receipt_id"]
    # 回执不存在
    h.import_charges(9999, payer, [], code=404)
    # 收付款单位相同
    h.import_charges(rid, payer, [
        {"edge_id": env["e1"], "payee_unit_id": payer, "rate": 1},
        {"edge_id": env["e2"], "payee_unit_id": e2u, "rate": 1}], code=422)
    # 缺少经过的边 / 多余边 / 重复边
    h.import_charges(rid, payer, [
        {"edge_id": env["e1"], "payee_unit_id": e1u, "rate": 1}], code=422)
    h.import_charges(rid, payer, [
        {"edge_id": env["e1"], "payee_unit_id": e1u, "rate": 1},
        {"edge_id": env["e2"], "payee_unit_id": e2u, "rate": 1},
        {"edge_id": 9999, "payee_unit_id": e2u, "rate": 1}], code=422)
    h.import_charges(rid, payer, [
        {"edge_id": env["e1"], "payee_unit_id": e1u, "rate": 1},
        {"edge_id": env["e1"], "payee_unit_id": e1u, "rate": 2},
        {"edge_id": env["e2"], "payee_unit_id": e2u, "rate": 1}], code=422)
    # 单位不存在 / 负费率
    h.import_charges(rid, payer, [
        {"edge_id": env["e1"], "payee_unit_id": 9999, "rate": 1},
        {"edge_id": env["e2"], "payee_unit_id": e2u, "rate": 1}], code=404)
    resp = h.c.post("/settlement/charge-imports",
                    json={"receipt_id": rid, "payer_unit_id": payer,
                          "edge_rates": [{"edge_id": env["e1"], "payee_unit_id": e1u,
                                          "rate": -1},
                                         {"edge_id": env["e2"], "payee_unit_id": e2u,
                                          "rate": 1}]},
                    headers={"Idempotency-Key": h.key()})
    assert resp.status_code == 422
    # 全部校验失败均不入账
    assert h.j(h.c.get(f"/settlement/charges?receipt_id={rid}")) == []


def test_import_receipt_without_edges_yields_no_charges(h):
    """供水点与目的同河段：路径不经过任何边，导入产生 0 条费用。"""
    dst = h.compliant_reach("DST")
    pid = h.period()
    h.bind(pid, dst)
    h.supply(pid, "S", dst["reach_id"], 3)
    req = h.request(pid, "R", dst["reach_id"], 3, 1)
    h.allocate(pid)
    receipt = h.draw(pid, req, 3)
    assert receipt["paths"][0]["edge_ids"] == []
    payer = h.unit("P")
    imp = h.import_charges(receipt["receipt_id"], payer, [])
    assert imp["charges"] == [] and imp["total_amount"] == 0


# =====================================================================
# 2. 争议与处理
# =====================================================================
def test_dispute_pauses_new_remittance_until_resolved(h):
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    charge_id = imp["charges"][0]["charge_id"]           # 应付 12
    h.deposit(payer, 100, "DEP-1")
    # 提出争议 → 暂停该费用新汇款
    d = h.dispute(charge_id, "费率存疑")
    assert h.charge(charge_id)["status"] == "disputed"
    h.order(payer, e1u, [{"charge_id": charge_id, "amount": 5}], code=409)
    # 重复提出争议 → 409
    h.dispute(charge_id, "重复", code=409)
    # 确认原费用 → 恢复可汇款
    r = h.resolve(d["dispute_id"])
    assert r["resolution"] == "confirm"
    assert h.charge(charge_id)["status"] == "active"
    h.order(payer, e1u, [{"charge_id": charge_id, "amount": 5}])
    # 已处理的争议不能重复处理
    h.resolve(d["dispute_id"], code=409)


def test_adjust_amount_triggers_refund_of_overpayment(h):
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    charge_id = imp["charges"][0]["charge_id"]           # 应付 12
    h.deposit(payer, 100, "DEP-1")
    order = h.order(payer, e1u, [{"charge_id": charge_id, "amount": 12}])
    h.confirm_received(order["order_id"], "TX-1")
    assert h.funds(e1u)["available"] == 12
    # 争议：金额改认定为 5 → 多付 7 应由原收款单位退回
    d = h.dispute(charge_id)
    r = h.resolve(d["dispute_id"], new_amount=5)
    assert r["resolution"] == "adjust" and r["current"]["amount"] == 5
    st = h.charge(charge_id)["settlements"][0]
    assert st["payable"] == 5 and st["net_received"] == 12 and st["outstanding"] == -7
    # 欠付方向已无可付；退款方向可退 7
    h.order(payer, e1u, [{"charge_id": charge_id, "amount": 1}], code=422)
    refund = h.order(e1u, payer, [{"charge_id": charge_id, "amount": 7}])
    h.confirm_received(refund["order_id"], "TX-2")
    st = h.charge(charge_id)["settlements"][0]
    assert st["net_received"] == 5 and st["outstanding"] == 0
    assert h.funds(payer)["available"] == 100 - 12 + 7
    assert h.funds(e1u)["available"] == 12 - 7


def test_adjust_to_zero_makes_full_amount_refundable(h):
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    charge_id = imp["charges"][0]["charge_id"]
    h.deposit(payer, 100, "DEP-1")
    order = h.order(payer, e1u, [{"charge_id": charge_id, "amount": 12}])
    h.confirm_received(order["order_id"], "TX-1")
    d = h.dispute(charge_id)
    r = h.resolve(d["dispute_id"], new_amount=0)         # 归零
    assert r["current"]["amount"] == 0
    st = h.charge(charge_id)["settlements"][0]
    assert st["payable"] == 0 and st["outstanding"] == -12
    refund = h.order(e1u, payer, [{"charge_id": charge_id, "amount": 12}])
    h.confirm_received(refund["order_id"], "TX-2")
    assert h.charge(charge_id)["settlements"][0]["outstanding"] == 0


def test_reassignment_settles_old_refund_and_new_payable_separately(h):
    env = build_chain(h)
    payer, e1u = h.unit("P"), h.unit("E1")
    payer2, e2u = h.unit("P2"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    charge_id = imp["charges"][0]["charge_id"]           # 原 P→E1 应付 12
    h.deposit(payer, 100, "DEP-1")
    order = h.order(payer, e1u, [{"charge_id": charge_id, "amount": 12}])
    h.confirm_received(order["order_id"], "TX-1")
    # 责任改给另一组单位（P2→E2），金额不变
    d = h.dispute(charge_id)
    r = h.resolve(d["dispute_id"], new_payer_unit_id=payer2, new_payee_unit_id=e2u)
    assert r["resolution"] == "reassign"
    settlements = {s["payee_unit_id"]: s for s in h.charge(charge_id)["settlements"]}
    old, new = settlements[e1u], settlements[e2u]
    # 原单位之间：认定应付归零，已到账 12 全部转为应退
    assert old["recognized"] is False and old["payable"] == 0 and old["outstanding"] == -12
    # 新单位之间：应付 12 尚未到账
    assert new["recognized"] is True and new["payable"] == 12 and new["outstanding"] == 12
    # 原付款方向不可再付；原收款单位退回 12
    h.order(payer, e1u, [{"charge_id": charge_id, "amount": 1}], code=422)
    refund = h.order(e1u, payer, [{"charge_id": charge_id, "amount": 12}])
    h.confirm_received(refund["order_id"], "TX-2")
    # 新认定付款单位补足 12
    h.deposit(payer2, 50, "DEP-2")
    pay = h.order(payer2, e2u, [{"charge_id": charge_id, "amount": 12}])
    h.confirm_received(pay["order_id"], "TX-3")
    settlements = {s["payee_unit_id"]: s for s in h.charge(charge_id)["settlements"]}
    assert settlements[e1u]["outstanding"] == 0
    assert settlements[e2u]["outstanding"] == 0
    # 双方资金分别结算：E1 退回后归零，E2 实收 12
    assert h.funds(e1u)["available"] == 0
    assert h.funds(e2u)["available"] == 12
    assert h.funds(payer)["available"] == 100
    assert h.funds(payer2)["available"] == 38


def test_in_flight_order_settles_by_original_pair_after_reassignment(h):
    """在途指令仍属于原来那对单位：改派后确认仍按原指令结算。"""
    env = build_chain(h)
    payer, e1u = h.unit("P"), h.unit("E1")
    payer2, e2u = h.unit("P2"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    charge_id = imp["charges"][0]["charge_id"]
    h.deposit(payer, 100, "DEP-1")
    order = h.order(payer, e1u, [{"charge_id": charge_id, "amount": 12}])
    # 在途期间发生争议与责任更正
    d = h.dispute(charge_id)
    h.resolve(d["dispute_id"], new_payer_unit_id=payer2, new_payee_unit_id=e2u)
    # 后到确认仍按原指令（P→E1）结算
    h.confirm_received(order["order_id"], "TX-1")
    settlements = {s["payee_unit_id"]: s for s in h.charge(charge_id)["settlements"]}
    assert settlements[e1u]["net_received"] == 12 and settlements[e1u]["outstanding"] == -12
    assert settlements[e2u]["payable"] == 12 and settlements[e2u]["net_received"] == 0
    assert h.funds(e1u)["available"] == 12


def test_dispute_records_are_traceable(h):
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    charge_id = imp["charges"][0]["charge_id"]
    d1 = h.dispute(charge_id, "第一次异议")
    h.resolve(d1["dispute_id"], new_amount=10, reason="复核后改额")
    d2 = h.dispute(charge_id, "第二次异议")
    h.resolve(d2["dispute_id"], reason="维持原认定")
    disputes = h.charge(charge_id)["disputes"]
    assert [d["resolution"] for d in disputes] == ["adjust", "confirm"]
    assert disputes[0]["reason"] == "第一次异议"
    assert disputes[0]["resolution_reason"] == "复核后改额"
    assert disputes[0]["new_amount"] == 10
    assert h.charge(charge_id)["cur_amount"] == 10


# =====================================================================
# 3. 汇款指令与结算资金
# =====================================================================
def test_order_batches_partial_amounts_and_reserves_funds(h):
    env = build_chain(h)
    payer, eu = h.unit("P"), h.unit("E")
    # 两条边同一收款单位 → 可合开一张指令
    imp = import_two_edges(h, env, payer, eu, eu, rate1=2, rate2=3)
    c1, c2 = (c["charge_id"] for c in imp["charges"])
    h.deposit(payer, 100, "DEP-1")
    # 各费用部分金额合开一张：12 应付付 5，18 应付付 7
    order = h.order(payer, eu, [{"charge_id": c1, "amount": 5},
                                {"charge_id": c2, "amount": 7}])
    assert order["total_amount"] == 12 and order["status"] == "in_flight"
    funds = h.funds(payer)
    assert funds["available"] == 88 and funds["in_flight_out"] == 12
    # 登记即在途：同费用同方向剩余额度随之收紧
    h.order(payer, eu, [{"charge_id": c1, "amount": 8}], code=422)   # 12-5=7 不足 8
    h.order(payer, eu, [{"charge_id": c1, "amount": 7}])             # 恰好可再开
    # 到账确认后占用成为收款方可用资金
    h.confirm_received(order["order_id"], "TX-1")
    assert h.funds(eu)["available"] == 12
    assert h.funds(payer)["in_flight_out"] == 7


def test_order_registration_rules(h):
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    c1 = imp["charges"][0]["charge_id"]                  # 应付 12（P→E1）
    c2 = imp["charges"][1]["charge_id"]                  # 应付 18（P→E2）
    # 资金不足
    h.deposit(payer, 10, "DEP-1")
    h.order(payer, e1u, [{"charge_id": c1, "amount": 12}], code=422)
    h.deposit(payer, 100, "DEP-2")
    # 超出待结缺额
    h.order(payer, e1u, [{"charge_id": c1, "amount": 13}], code=422)
    # 同一费用重复行
    h.order(payer, e1u, [{"charge_id": c1, "amount": 1},
                         {"charge_id": c1, "amount": 2}], code=422)
    # 收付款相同 / 费用不存在 / 跨收款单位合开
    h.order(payer, payer, [{"charge_id": c1, "amount": 1}], code=422)
    h.order(payer, e1u, [{"charge_id": 9999, "amount": 1}], code=404)
    h.order(payer, e1u, [{"charge_id": c1, "amount": 1},
                         {"charge_id": c2, "amount": 1}], code=422)  # c2 收款方是 E2
    # 全部失败均不产生指令
    assert h.j(h.c.get("/settlement/orders")) == []


def test_one_direction_in_flight_per_charge_and_pair(h):
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    c1 = imp["charges"][0]["charge_id"]
    h.deposit(payer, 100, "DEP-1")
    h.deposit(e1u, 100, "DEP-2")
    order = h.order(payer, e1u, [{"charge_id": c1, "amount": 12}])
    # 同费用同对单位反方向在途：拒绝（即使 E1 资金充足）
    h.order(e1u, payer, [{"charge_id": c1, "amount": 1}], code=409)
    # 确认到账后反方向不再在途；但无多付则退款方向缺额为 0
    h.confirm_received(order["order_id"], "TX-1")
    h.order(e1u, payer, [{"charge_id": c1, "amount": 1}], code=422)


def test_confirmations_are_terminal_and_refs_globally_unique(h):
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    c1, c2 = (c["charge_id"] for c in imp["charges"])
    h.deposit(payer, 100, "DEP-1")
    o1 = h.order(payer, e1u, [{"charge_id": c1, "amount": 12}])
    o2 = h.order(payer, e2u, [{"charge_id": c2, "amount": 18}])
    # 入金流水号与到账确认流水号全局唯一
    h.confirm_received(o1["order_id"], "DEP-1", code=409)
    h.confirm_received(o1["order_id"], "TX-1")
    h.confirm_received(o1["order_id"], "TX-1B", code=409)   # 已终态
    h.confirm_unpaid(o1["order_id"], code=409)              # 已终态
    h.confirm_received(o2["order_id"], "TX-1", code=409)    # 流水号重用
    h.confirm_unpaid(o2["order_id"])
    h.confirm_received(o2["order_id"], "TX-2", code=409)    # 已终态
    # 未付款确认释放占用
    funds = h.funds(payer)
    assert funds["available"] == 100 - 12 and funds["in_flight_out"] == 0
    assert h.funds(e2u)["available"] == 0
    # 入金流水号同样全局唯一
    h.deposit(payer, 1, "TX-1", code=409)


def test_mutation_idempotent_replay(h):
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    c1 = imp["charges"][0]["charge_id"]
    # 入金重放
    d1 = h.deposit(payer, 50, "DEP-1", key="dep-1")
    d2 = h.deposit(payer, 50, "DEP-1", key="dep-1")
    assert d2["replayed"] is True and d1["id"] == d2["id"]
    assert h.funds(payer)["deposits_total"] == 50
    # 指令重放不重复占用
    o1 = h.order(payer, e1u, [{"charge_id": c1, "amount": 12}], key="ord-1")
    o2 = h.order(payer, e1u, [{"charge_id": c1, "amount": 12}], key="ord-1")
    assert o2["replayed"] is True and o1["order_id"] == o2["order_id"]
    assert h.funds(payer)["in_flight_out"] == 12
    # 确认重放
    r1 = h.confirm_received(o1["order_id"], "TX-1", key="cfm-1")
    r2 = h.confirm_received(o1["order_id"], "TX-1", key="cfm-1")
    assert r2["replayed"] is True and r1["order_id"] == r2["order_id"]
    assert h.funds(e1u)["available"] == 12
    # 争议与处理重放
    dp1 = h.dispute(c1, key="dsp-1")
    dp2 = h.dispute(c1, key="dsp-1")
    assert dp2["replayed"] is True and dp1["dispute_id"] == dp2["dispute_id"]
    rs1 = h.resolve(dp1["dispute_id"], key="rsl-1", new_amount=12)
    rs2 = h.resolve(dp1["dispute_id"], key="rsl-1", new_amount=12)
    assert rs2["replayed"] is True and rs1["dispute_id"] == rs2["dispute_id"]
    # 同键异内容 → 409
    h.deposit(payer, 51, "DEP-9", key="dep-1", code=409)
    h.resolve(dp1["dispute_id"], key="rsl-1", new_amount=1, code=409)


def test_unpaid_release_frees_charge_and_funds(h):
    """确认未付款后：占用释放，该费用同方向可重新开指令。"""
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    c1 = imp["charges"][0]["charge_id"]
    h.deposit(payer, 12, "DEP-1")
    order = h.order(payer, e1u, [{"charge_id": c1, "amount": 12}])
    assert h.funds(payer)["available"] == 0
    h.confirm_unpaid(order["order_id"])
    assert h.funds(payer)["available"] == 12            # 占用释放回付款方
    assert h.funds(payer)["in_flight_out"] == 0
    # 费用未到账，可重新开指令并完成到账
    again = h.order(payer, e1u, [{"charge_id": c1, "amount": 12}])
    h.confirm_received(again["order_id"], "TX-1")
    assert h.charge(c1)["settlements"][0]["outstanding"] == 0


def test_adjust_and_reassign_combined(h):
    """一次处理同时改金额与改单位组（adjust_reassign）。"""
    env = build_chain(h)
    payer, e1u = h.unit("P"), h.unit("E1")
    payer2, e2u = h.unit("P2"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    c1 = imp["charges"][0]["charge_id"]                  # 原 P→E1 应付 12
    h.deposit(payer, 100, "DEP-1")
    order = h.order(payer, e1u, [{"charge_id": c1, "amount": 12}])
    h.confirm_received(order["order_id"], "TX-1")
    d = h.dispute(c1)
    r = h.resolve(d["dispute_id"], new_amount=8,
                  new_payer_unit_id=payer2, new_payee_unit_id=e2u)
    assert r["resolution"] == "adjust_reassign"
    settlements = {s["payee_unit_id"]: s for s in h.charge(c1)["settlements"]}
    assert settlements[e1u]["outstanding"] == -12        # 原对全额应退
    assert settlements[e2u]["payable"] == 8              # 新对按新金额应付
    # 新单位组与现认定相同不属于"另一组"；只给一个单位也不允许
    #（处理校验失败争议仍在，可修正后重新处理）
    d2 = h.dispute(c1)
    h.resolve(d2["dispute_id"], new_payer_unit_id=payer2,
              new_payee_unit_id=e2u, code=422)
    h.resolve(d2["dispute_id"], new_payer_unit_id=payer2, code=422)
    h.resolve(d2["dispute_id"])                          # 确认原认定，争议关闭
    # 收尾：退回与补足分别结清
    refund = h.order(e1u, payer, [{"charge_id": c1, "amount": 12}])
    h.confirm_received(refund["order_id"], "TX-2")
    h.deposit(payer2, 8, "DEP-2")
    pay = h.order(payer2, e2u, [{"charge_id": c1, "amount": 8}])
    h.confirm_received(pay["order_id"], "TX-3")
    assert all(s["outstanding"] == 0 for s in h.charge(c1)["settlements"])


# =====================================================================
# 4. 并发、重启与查询
# =====================================================================
def test_concurrent_orders_and_confirmations_serialize(h):
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    c1 = imp["charges"][0]["charge_id"]                  # 应付 12
    h.deposit(payer, 12, "DEP-1")

    results: list[int] = []
    barrier = threading.Barrier(4)

    def place_order(i: int):
        barrier.wait()
        resp = h.c.post("/settlement/orders",
                        json={"payer_unit_id": payer, "payee_unit_id": e1u,
                              "lines": [{"charge_id": c1, "amount": 6}]},
                        headers={"Idempotency-Key": f"race-{i}"})
        results.append(resp.status_code)

    threads = [threading.Thread(target=place_order, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # 应付 12、资金 12：恰好两张各 6 的指令成功，其余按一致次序失败
    assert sorted(results) == [201, 201, 422, 422]
    assert h.funds(payer)["in_flight_out"] == 12

    # 同一指令的两种确认并发：恰有一个生效，且为终态
    confirms: list[int] = []
    barrier2 = threading.Barrier(2)

    def confirm(kind: int):
        barrier2.wait()
        if kind == 0:
            resp = h.c.post("/settlement/orders/1/confirm-received",
                            json={"external_ref": "TX-RACE"},
                            headers={"Idempotency-Key": "race-cfm-1"})
        else:
            resp = h.c.post("/settlement/orders/1/confirm-unpaid",
                            json={}, headers={"Idempotency-Key": "race-cfm-2"})
        confirms.append(resp.status_code)

    t1 = threading.Thread(target=confirm, args=(0,))
    t2 = threading.Thread(target=confirm, args=(1,))
    t1.start(); t2.start(); t1.join(); t2.join()
    assert sorted(confirms) == [200, 409]
    final = h.j(h.c.get("/settlement/orders/1"))
    assert final["status"] in ("received", "unpaid")


def test_restart_and_old_database_continue(h, client):
    """旧库（先有取水核销数据）升级后可直接导入费用并继续结算。"""
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    c1 = imp["charges"][0]["charge_id"]
    h.deposit(payer, 100, "DEP-1")
    order = h.order(payer, e1u, [{"charge_id": c1, "amount": 12}])

    # 用同一数据库文件新建连接，模拟重启（IF NOT EXISTS 不破坏旧数据）
    from app.db import connect, init_db

    new_conn = connect(client._db_path)
    init_db(new_conn)
    old_conn = app.state.conn
    app.state.conn = new_conn
    try:
        # 在途指令与费用都在；继续结算
        assert h.funds(payer)["in_flight_out"] == 12
        h.confirm_received(order["order_id"], "TX-1")
        assert h.funds(e1u)["available"] == 12
        # 原取水核销与采样接口仍可用
        receipts = h.j(h.c.get(f"/supply-periods/{env['period_id']}/receipts"))
        assert len(receipts) == 1
        verdict = h.j(h.c.get(f"/rounds/{env['up']['round_id']}/verdict"))
        assert verdict["reach_verdict"] == "compliant"
    finally:
        app.state.conn = old_conn
        new_conn.close()


def test_settlement_queries_trace_to_path_disputes_and_remittances(h):
    env = build_chain(h)
    payer, e1u, e2u = h.unit("P"), h.unit("E1"), h.unit("E2")
    imp = import_two_edges(h, env, payer, e1u, e2u)
    c1, c2 = (c["charge_id"] for c in imp["charges"])
    h.deposit(payer, 100, "DEP-1")
    o1 = h.order(payer, e1u, [{"charge_id": c1, "amount": 12}])
    h.confirm_received(o1["order_id"], "TX-1")
    d = h.dispute(c2, "待核")
    # 费用详情：原水路 + 争议 + 汇款记录
    detail = h.charge(c1)
    assert detail["receipt_id"] == env["receipt"]["receipt_id"]
    assert [e["edge_id"] for e in detail["water_path"]["edges"]] == [env["e1"], env["e2"]]
    assert detail["remittances"][0]["order_id"] == o1["order_id"]
    assert detail["remittances"][0]["order_status"] == "received"
    # 列表过滤
    by_status = h.j(h.c.get("/settlement/charges?status=disputed"))
    assert [c["charge_id"] for c in by_status] == [c2]
    by_pair = h.j(h.c.get(f"/settlement/charges?payee_unit_id={e1u}"))
    assert [c["charge_id"] for c in by_pair] == [c1]
    assert by_pair[0]["settlement"] == {"payable": 12, "net_received": 12,
                                        "in_flight": 0, "outstanding": 0}
    # 单位对汇总
    pair = h.j(h.c.get(f"/settlement/pairs/{payer}/{e2u}"))
    assert pair["totals"]["payable"] == 18 and pair["totals"]["outstanding"] == 18
    # 指令列表过滤
    orders = h.j(h.c.get(f"/settlement/orders?unit_id={e1u}&status=received"))
    assert [o["order_id"] for o in orders] == [o1["order_id"]]
    # 单位资金
    funds = h.funds(payer)
    assert funds["deposits_total"] == 100 and funds["paid_total"] == 12
    assert funds["available"] == 88
    # 入金记录
    deposits = h.j(h.c.get(f"/settlement/deposits?unit_id={payer}"))
    assert len(deposits) == 1 and deposits[0]["external_ref"] == "DEP-1"
    # 争议费用解决后恢复
    h.resolve(d["dispute_id"])
    assert h.j(h.c.get("/settlement/charges?status=disputed")) == []
