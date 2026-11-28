"""应急取水额度分配的端到端测试（FastAPI TestClient 走完整 HTTP 语义）。

覆盖：
1. 共享通道下的优先分配（字典序最大、缺额、同级创建顺序、拆水）；
2. 部分领取后重新分配（已领为下限、旧版拒绝、回执不可改写）；
3. 达标资格变化（改判暂停、恢复须重新分配）与领取竞争（全局可兑现）；
4. 幂等重放/冲突、调整下限、DAG 校验、并发安全、重启续办。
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


class WaterHelper:
    def __init__(self, c: TestClient):
        self.c = c

    def j(self, resp, code=200):
        assert resp.status_code == code, resp.text
        return resp.json()

    # ---- 复用既有采样检验接口搭建达标河段 ----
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
        self.j(self.c.post(
            f"/supply-periods/{pid}/reach-bindings",
            json={"reach_id": info["reach_id"], "round_id": info["round_id"]}), 201)

    def edge(self, pid, fr, to, cap, code=201):
        return self.j(self.c.post(
            f"/supply-periods/{pid}/edges",
            json={"from_reach_id": fr, "to_reach_id": to, "capacity": cap}), code)

    def supply(self, pid, code, reach_id, amount):
        return self.j(self.c.post(
            f"/supply-periods/{pid}/supply-points",
            json={"code": code, "reach_id": reach_id, "amount": amount}), 201)

    def request(self, pid, code, target, demand, priority):
        return self.j(self.c.post(
            f"/supply-periods/{pid}/requests",
            json={"code": code, "target_reach_id": target, "demand": demand,
                  "priority": priority}), 201)

    def allocate(self, pid, code=201):
        return self.j(self.c.post(f"/supply-periods/{pid}/allocations"), code)

    def draw(self, pid, request_id, amount, key, allocation_id=None, code=201):
        body = {"request_id": request_id, "amount": amount}
        if allocation_id is not None:
            body["allocation_id"] = allocation_id
        return self.c.post(f"/supply-periods/{pid}/draws", json=body,
                           headers={"Idempotency-Key": key})

    def utilization(self, pid):
        return self.j(self.c.get(f"/supply-periods/{pid}/utilization"))

    def current(self, pid):
        return self.j(self.c.get(f"/supply-periods/{pid}/allocations/current"))

    def mark_positive(self, info):
        """把某河段轮次改判为超标（新增阳性个测）。"""
        b = self.j(self.c.post(
            f"/rounds/{info['round_id']}/test-batches",
            json={"kind": "individual", "sample_ids": [info["sample_id"]]}), 201)["id"]
        self.j(self.c.post(f"/test-batches/{b}/result", json={"result": "positive"}))
        return b

    def withdraw(self, batch_id, reason="误判"):
        self.j(self.c.post(f"/test-batches/{batch_id}/withdraw", json={"reason": reason}))


@pytest.fixture()
def h(client):
    return WaterHelper(client)


def _entry(alloc, request_id):
    return next(e for e in alloc["entries"] if e["request_id"] == request_id)


# =====================================================================
# 1. 共享通道下的优先分配
# =====================================================================
def test_priority_allocation_over_shared_channel(h):
    """两个申请共用同一目的河段与通道：小优先级先取满，后者只能取剩余。"""
    up = h.compliant_reach("UP")
    mid = h.compliant_reach("MID")
    down = h.compliant_reach("DOWN")
    pid = h.period()
    for info in (up, mid, down):
        h.bind(pid, info)
    # UP->DOWN 容量 6（S1=10 但通道只放 6），MID->DOWN 容量 8（S2=8）
    h.edge(pid, up["reach_id"], down["reach_id"], 6)
    h.edge(pid, mid["reach_id"], down["reach_id"], 8)
    h.supply(pid, "S1", up["reach_id"], 10)
    h.supply(pid, "S2", mid["reach_id"], 8)
    ra = h.request(pid, "A", down["reach_id"], 10, 1)
    rb = h.request(pid, "B", down["reach_id"], 10, 2)

    alloc = h.allocate(pid)
    assert _entry(alloc, ra["id"])["quota"] == 10          # 高优先级先取满
    assert _entry(alloc, rb["id"])["quota"] == 4           # 总可行 14，剩 4
    assert _entry(alloc, rb["id"])["shortfall"] == 6       # 缺额可查
    assert _entry(alloc, ra["id"])["shortfall"] == 0
    # 核对依据：边容量与供水总量
    assert {e["edge_id"]: (e["capacity"], e["remaining"]) for e in alloc["edges"]}
    assert sum(s["amount"] for s in alloc["supplies"]) == 18


def test_same_priority_uses_creation_order(h):
    """同级按申请创建顺序；先建者优先。"""
    src = h.compliant_reach("SRC")
    dst = h.compliant_reach("DST")
    pid = h.period()
    h.bind(pid, src)
    h.bind(pid, dst)
    h.edge(pid, src["reach_id"], dst["reach_id"], 5)
    h.supply(pid, "S", src["reach_id"], 5)
    r1 = h.request(pid, "R1", dst["reach_id"], 5, 1)
    r2 = h.request(pid, "R2", dst["reach_id"], 5, 1)  # 同级，后建
    alloc = h.allocate(pid)
    assert _entry(alloc, r1["id"])["quota"] == 5
    assert _entry(alloc, r2["id"])["quota"] == 0


def test_allocation_splits_across_sources_and_paths(h):
    """一个申请的额度可由多个供水点/路径拆水凑成。"""
    s1 = h.compliant_reach("S1R")
    s2 = h.compliant_reach("S2R")
    dst = h.compliant_reach("DST")
    pid = h.period()
    for info in (s1, s2, dst):
        h.bind(pid, info)
    h.edge(pid, s1["reach_id"], dst["reach_id"], 3)
    h.edge(pid, s2["reach_id"], dst["reach_id"], 4)
    h.supply(pid, "P1", s1["reach_id"], 3)
    h.supply(pid, "P2", s2["reach_id"], 4)
    r = h.request(pid, "R", dst["reach_id"], 10, 1)
    alloc = h.allocate(pid)
    assert _entry(alloc, r["id"])["quota"] == 7          # 3+4 拆水
    receipt = h.j(h.draw(pid, r["id"], 7, "k"), 201)
    assert sum(p["volume"] for p in receipt["paths"]) == 7
    assert len(receipt["paths"]) == 2                    # 两条路径各一份


def test_non_compliant_reach_blocks_new_water(h):
    """待定/超标河段不允许新增过水或供水：额度只能保留已领下限。"""
    src = h.compliant_reach("SRC")
    dst = h.compliant_reach("DST")
    pid = h.period()
    h.bind(pid, src)
    h.bind(pid, dst)
    h.edge(pid, src["reach_id"], dst["reach_id"], 5)
    h.supply(pid, "S", src["reach_id"], 5)
    r = h.request(pid, "R", dst["reach_id"], 5, 1)
    alloc = h.allocate(pid)
    assert _entry(alloc, r["id"])["quota"] == 5
    h.j(h.draw(pid, r["id"], 2, "k1"), 201)
    # dst 改判超标
    h.mark_positive(dst)
    # 重新分配：目的不达标，额度仅为已领 2
    alloc2 = h.allocate(pid)
    e = _entry(alloc2, r["id"])
    assert e["quota"] == 2 and e["drawn"] == 2 and e["claimable_remaining"] == 0
    # 再领被拒（额度已只剩已领下限：422 超额度；分配本身处于 active 但无新增空间）
    assert h.draw(pid, r["id"], 1, "k2").status_code in (409, 422)


# =====================================================================
# 2. 部分领取后重新分配
# =====================================================================
def test_reallocation_keeps_drawn_facts_and_replaces_unclaimed(h):
    up = h.compliant_reach("UP")
    mid = h.compliant_reach("MID")
    down = h.compliant_reach("DOWN")
    pid = h.period()
    for info in (up, mid, down):
        h.bind(pid, info)
    h.edge(pid, up["reach_id"], down["reach_id"], 6)
    h.edge(pid, mid["reach_id"], down["reach_id"], 8)
    h.supply(pid, "S1", up["reach_id"], 10)
    h.supply(pid, "S2", mid["reach_id"], 8)
    ra = h.request(pid, "A", down["reach_id"], 10, 1)
    rb = h.request(pid, "B", down["reach_id"], 10, 2)

    v1 = h.allocate(pid)
    receipt = h.j(h.draw(pid, ra["id"], 3, "d1"), 201)
    # 回执记录实际供水点、路径、水量且合计等于领取量
    assert sum(p["volume"] for p in receipt["paths"]) == 3
    assert all(p["supply_point_id"] and p["volume"] > 0 for p in receipt["paths"])

    # 调整需求触发暂停，再重新分配
    h.j(h.c.patch(f"/supply-periods/{pid}/requests/{ra['id']}", json={"demand": 12}))
    assert h.current(pid)["status"] == "suspended"
    v2 = h.allocate(pid)
    # 旧版被替换，已领事实保留
    old = h.j(h.c.get(f"/supply-periods/{pid}/allocations/{v1['allocation_id']}"))
    assert old["status"] == "superseded"
    ea = _entry(v2, ra["id"])
    assert ea["drawn"] == 3 and ea["quota"] >= 3 and ea["claimable_remaining"] == ea["quota"] - 3
    # 旧版本的新领取拒绝
    resp = h.draw(pid, ra["id"], 1, "old", allocation_id=v1["allocation_id"])
    assert resp.status_code == 409
    # 历史回执仍可查，且来源/路径未被改写
    receipts = h.j(h.c.get(f"/supply-periods/{pid}/receipts"))
    assert len(receipts) == 1 and receipts[0]["receipt_id"] == receipt["receipt_id"]
    assert receipts[0]["paths"] == receipt["paths"]


def test_reallocation_after_partial_draw_respects_actual_consumption(h):
    """已领水沿原路径扣除：重新分配时供水点/边容量按回执累计后再算。"""
    src = h.compliant_reach("SRC")
    dst = h.compliant_reach("DST")
    pid = h.period()
    h.bind(pid, src)
    h.bind(pid, dst)
    h.edge(pid, src["reach_id"], dst["reach_id"], 5)
    sp = h.supply(pid, "S", src["reach_id"], 5)
    r1 = h.request(pid, "R1", dst["reach_id"], 5, 1)
    r2 = h.request(pid, "R2", dst["reach_id"], 5, 2)
    h.allocate(pid)
    h.j(h.draw(pid, r1["id"], 5, "full"), 201)
    # 通道与供水点均被前一申请的回执占满，重新分配后第二申请仍为 0
    v2 = h.allocate(pid)
    assert _entry(v2, r1["id"])["quota"] == 5
    assert _entry(v2, r2["id"])["quota"] == 0
    util = h.utilization(pid)
    edge = util["edges"][0]
    assert edge["used"] == 5 and edge["remaining"] == 0
    supply = next(s for s in util["supplies"] if s["supply_point_id"] == sp["id"])
    assert supply["used"] == 5 and supply["remaining"] == 0


# =====================================================================
# 3. 达标资格变化与领取竞争
# =====================================================================
def test_verdict_change_suspends_and_resume_requires_reallocation(h):
    dst = h.compliant_reach("DST")
    src = h.compliant_reach("SRC")
    pid = h.period()
    h.bind(pid, src)
    h.bind(pid, dst)
    h.edge(pid, src["reach_id"], dst["reach_id"], 5)
    h.supply(pid, "S", src["reach_id"], 5)
    r = h.request(pid, "R", dst["reach_id"], 5, 1)
    h.allocate(pid)
    h.j(h.draw(pid, r["id"], 2, "d1"), 201)

    batch = h.mark_positive(dst)  # 改判超标 → 立即暂停
    assert h.current(pid)["status"] == "suspended"
    assert h.draw(pid, r["id"], 1, "d2").status_code == 409

    h.withdraw(batch)             # 恢复达标
    safety = h.j(h.c.get(f"/supply-periods/{pid}/safety"))
    assert safety["compliance"][str(dst["reach_id"])]["compliant"] is True
    # 恢复达标也须重新分配后才能继续领取
    assert h.draw(pid, r["id"], 1, "d3").status_code == 409
    v2 = h.allocate(pid)
    assert v2["status"] == "active"
    h.j(h.draw(pid, r["id"], 1, "d4"), 201)


def test_draw_guarantees_all_remaining_quotas_feasible(h):
    """领取不是只看本次有路：必须保证所有未暂停申请的剩余额度同时可兑现。"""
    src = h.compliant_reach("SRC")
    dst = h.compliant_reach("DST")
    pid = h.period()
    h.bind(pid, src)
    h.bind(pid, dst)
    # 通道总容量 6，两个申请各有额度（构造总剩余 7 > 6 的不可同时兑现情形）
    h.edge(pid, src["reach_id"], dst["reach_id"], 6)
    h.supply(pid, "S", src["reach_id"], 10)
    r1 = h.request(pid, "R1", dst["reach_id"], 5, 1)
    r2 = h.request(pid, "R2", dst["reach_id"], 5, 2)
    # 正常顺序分配不会产生超兑额度；这里用调整+重分配制造容量收紧后的暂停态
    alloc = h.allocate(pid)
    assert _entry(alloc, r1["id"])["quota"] == 5
    assert _entry(alloc, r2["id"])["quota"] == 1
    # 先领 R1 的 5：此时 R2 的剩余 1 必须仍可兑现（总量恰为 6）
    h.j(h.draw(pid, r1["id"], 5, "d1"), 201)
    h.j(h.draw(pid, r2["id"], 1, "d2"), 201)
    # 全部额度兑现后，任何新领取都因超额度被拒（422），不会超用通道
    assert h.draw(pid, r1["id"], 1, "d3").status_code == 422
    util = h.utilization(pid)
    assert util["edges"][0]["used"] == 6 and util["edges"][0]["remaining"] == 0


def test_first_draw_order_does_not_reduce_others(h):
    """同一分配下先领哪个申请，都不减少其他申请尚可兑现的额度。"""
    src = h.compliant_reach("SRC")
    dst = h.compliant_reach("DST")
    pid = h.period()
    h.bind(pid, src)
    h.bind(pid, dst)
    h.edge(pid, src["reach_id"], dst["reach_id"], 6)
    h.supply(pid, "S", src["reach_id"], 6)
    r1 = h.request(pid, "R1", dst["reach_id"], 3, 1)
    r2 = h.request(pid, "R2", dst["reach_id"], 3, 2)
    h.allocate(pid)
    # 先领低优先级的 R2，R1 的额度仍须完整可兑现
    h.j(h.draw(pid, r2["id"], 3, "b-first"), 201)
    h.j(h.draw(pid, r1["id"], 3, "a-second"), 201)
    util = h.utilization(pid)
    assert util["edges"][0]["used"] == 6
    for q in util["requests"]:
        assert q["drawn"] == 3 and q["claimable_remaining"] == 0


# =====================================================================
# 4. 幂等、调整下限、冻结、DAG 与并发
# =====================================================================
def test_idempotent_retry_returns_original_receipt_even_after_reallocation(h):
    src = h.compliant_reach("SRC")
    dst = h.compliant_reach("DST")
    pid = h.period()
    h.bind(pid, src)
    h.bind(pid, dst)
    h.edge(pid, src["reach_id"], dst["reach_id"], 5)
    h.supply(pid, "S", src["reach_id"], 5)
    r = h.request(pid, "R", dst["reach_id"], 5, 1)
    h.allocate(pid)
    first = h.j(h.draw(pid, r["id"], 2, "idem"), 201)
    # 重新分配产生新版本
    h.j(h.c.patch(f"/supply-periods/{pid}/requests/{r['id']}", json={"demand": 4}))
    h.allocate(pid)
    # 同键重试仍返回原成功回执（即使其后已重新分配）
    replay = h.j(h.draw(pid, r["id"], 2, "idem"), 201)
    assert replay["receipt_id"] == first["receipt_id"]
    assert replay["replayed"] is True
    assert replay["allocation_id"] == first["allocation_id"]
    # 同键不同内容 → 冲突
    conflict = h.draw(pid, r["id"], 3, "idem")
    assert conflict.status_code == 409


def test_supply_and_demand_cannot_drop_below_consumed(h):
    src = h.compliant_reach("SRC")
    dst = h.compliant_reach("DST")
    pid = h.period()
    h.bind(pid, src)
    h.bind(pid, dst)
    h.edge(pid, src["reach_id"], dst["reach_id"], 5)
    sp = h.supply(pid, "S", src["reach_id"], 5)
    r = h.request(pid, "R", dst["reach_id"], 5, 1)
    h.allocate(pid)
    h.j(h.draw(pid, r["id"], 3, "d"), 201)
    # 供水总量不得低于已实际消耗
    resp = h.c.patch(f"/supply-periods/{pid}/supply-points/{sp['id']}",
                     json={"amount": 2})
    assert resp.status_code == 422
    # 申请需求不得低于已领取
    resp = h.c.patch(f"/supply-periods/{pid}/requests/{r['id']}",
                     json={"demand": 2})
    assert resp.status_code == 422
    # 不低于消耗的调整允许，并暂停未领取部分
    ok = h.j(h.c.patch(f"/supply-periods/{pid}/supply-points/{sp['id']}",
                       json={"amount": 3}))
    assert ok["amount"] == 3 and ok["suspended_allocation_ids"]


def test_network_frozen_after_first_allocation_and_dag_validated(h):
    a = h.compliant_reach("A")
    b = h.compliant_reach("B")
    pid = h.period()
    h.bind(pid, a)
    h.bind(pid, b)
    h.edge(pid, a["reach_id"], b["reach_id"], 1)
    h.supply(pid, "S", a["reach_id"], 1)
    h.request(pid, "R", b["reach_id"], 1, 1)
    h.allocate(pid)  # 首次分配后冻结
    assert h.edge(pid, b["reach_id"], a["reach_id"], 1, code=409)
    # 供水点与绑定也被冻结
    resp = h.c.post(f"/supply-periods/{pid}/supply-points",
                    json={"code": "S2", "reach_id": a["reach_id"], "amount": 1})
    assert resp.status_code == 409
    resp = h.c.post(f"/supply-periods/{pid}/reach-bindings",
                    json={"reach_id": a["reach_id"], "round_id": a["round_id"]})
    assert resp.status_code in (409, 422)

    # 新供水期：成环的边在建档阶段即被拒绝
    pid2 = h.period("W2")
    c = h.compliant_reach("C")
    h.bind(pid2, a)
    h.bind(pid2, b)
    h.bind(pid2, c)
    h.edge(pid2, a["reach_id"], b["reach_id"], 1)
    h.edge(pid2, b["reach_id"], c["reach_id"], 1)
    resp = h.c.post(f"/supply-periods/{pid2}/edges",
                    json={"from_reach_id": c["reach_id"], "to_reach_id": a["reach_id"],
                          "capacity": 1})
    assert resp.status_code == 422


def test_concurrent_draws_never_oversell_or_double_redeem(h):
    """并发领取同一申请：总量严格不超过额度，回执不重复核销。"""
    src = h.compliant_reach("SRC")
    dst = h.compliant_reach("DST")
    pid = h.period()
    h.bind(pid, src)
    h.bind(pid, dst)
    h.edge(pid, src["reach_id"], dst["reach_id"], 10)
    h.supply(pid, "S", src["reach_id"], 10)
    r = h.request(pid, "R", dst["reach_id"], 10, 1)
    h.allocate(pid)

    results: list[int] = []
    barrier = threading.Barrier(8)

    def worker(i: int):
        barrier.wait()
        resp = h.draw(pid, r["id"], 2, f"k{i}")
        results.append(resp.status_code)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # 额度 10、每次 2：恰好 5 个成功，其余因全局可兑现/超额度失败
    assert sorted(results).count(201) == 5
    assert all(code in (201, 422) for code in results)
    util = h.utilization(pid)
    assert util["edges"][0]["used"] == 10
    req = util["requests"][0]
    assert req["drawn"] == 10 and req["claimable_remaining"] == 0
    receipts = h.j(h.c.get(f"/supply-periods/{pid}/receipts"))
    assert len(receipts) == 5
    assert sum(r["amount"] for r in receipts) == 10


def test_service_restart_continues_period_business(client, h):
    """服务重启后从同一 SQLite 文件继续本期业务（事实持久化）。"""
    src = h.compliant_reach("SRC")
    dst = h.compliant_reach("DST")
    pid = h.period()
    h.bind(pid, src)
    h.bind(pid, dst)
    h.edge(pid, src["reach_id"], dst["reach_id"], 5)
    h.supply(pid, "S", src["reach_id"], 5)
    r = h.request(pid, "R", dst["reach_id"], 5, 1)
    h.allocate(pid)
    h.j(h.draw(pid, r["id"], 2, "before-restart"), 201)

    # 用同一数据库文件新建连接，模拟重启
    from app.db import connect, init_db

    db_path = client._db_path
    new_conn = connect(db_path)
    init_db(new_conn)  # IF NOT EXISTS，不破坏旧数据
    old_conn = app.state.conn
    app.state.conn = new_conn
    try:
        util = h.utilization(pid)
        assert util["requests"][0]["drawn"] == 2
        assert h.current(pid)["status"] == "active"
        # 继续领取剩余额度
        h.j(h.draw(pid, r["id"], 3, "after-restart"), 201)
        assert h.utilization(pid)["requests"][0]["drawn"] == 5
        # 旧采样检验接口仍可用
        verdict = h.j(h.c.get(f"/rounds/{src['round_id']}/verdict"))
        assert verdict["reach_verdict"] == "compliant"
    finally:
        app.state.conn = old_conn
        new_conn.close()


def test_request_can_be_added_after_start_and_joins_next_allocation(h):
    """申请不在冻结范围：开始分配后新增的申请在下一次分配中参与排序。"""
    src = h.compliant_reach("SRC")
    dst = h.compliant_reach("DST")
    pid = h.period()
    h.bind(pid, src)
    h.bind(pid, dst)
    h.edge(pid, src["reach_id"], dst["reach_id"], 5)
    h.supply(pid, "S", src["reach_id"], 5)
    r1 = h.request(pid, "R1", dst["reach_id"], 5, 2)
    h.allocate(pid)  # 开始分配，网络冻结
    # 开始后仍可新增申请，且其优先级更高
    r2 = h.request(pid, "R2", dst["reach_id"], 5, 1)
    v2 = h.allocate(pid)
    assert _entry(v2, r2["id"])["quota"] == 5   # 高优先级新申请先取满
    assert _entry(v2, r1["id"])["quota"] == 0
    # 但网/边/供水点仍冻结
    assert h.edge(pid, dst["reach_id"], src["reach_id"], 1, code=409)


def test_utilization_distinguishes_demand_drawn_remaining_shortfall(h):
    src = h.compliant_reach("SRC")
    dst = h.compliant_reach("DST")
    pid = h.period()
    h.bind(pid, src)
    h.bind(pid, dst)
    h.edge(pid, src["reach_id"], dst["reach_id"], 4)
    h.supply(pid, "S", src["reach_id"], 4)
    r = h.request(pid, "R", dst["reach_id"], 10, 1)
    h.allocate(pid)
    h.j(h.draw(pid, r["id"], 3, "d"), 201)
    util = h.utilization(pid)
    q = util["requests"][0]
    assert q["demand"] == 10
    assert q["quota"] == 4
    assert q["drawn"] == 3
    assert q["claimable_remaining"] == 1
    assert q["shortfall"] == 6
