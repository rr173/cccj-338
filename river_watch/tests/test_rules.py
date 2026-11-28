"""端到端业务规则测试（通过 FastAPI TestClient 走完整 HTTP 语义）。"""
from __future__ import annotations

import tempfile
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
    c = TestClient(app)  # 不进入上下文，避免 startup 再建连接
    yield c
    conn.close()
    tmp.cleanup()


# --------------------------------------------------------------------- 辅助
class Helper:
    def __init__(self, c: TestClient):
        self.c = c

    def reach(self, code="R1", name="一号河段"):
        r = self.c.post("/reaches", json={"code": code, "name": name})
        assert r.status_code == 201, r.text
        return r.json()["id"]

    def round(self, reach_id, seq=1):
        r = self.c.post(f"/reaches/{reach_id}/rounds", json={"seq": seq})
        assert r.status_code == 201, r.text
        return r.json()["id"]

    def point(self, round_id, code, name=None):
        r = self.c.post(f"/rounds/{round_id}/points",
                        json={"code": code, "name": name or f"点{code}"})
        assert r.status_code == 201, r.text
        return r.json()["id"]

    def sample(self, point_id, aliquots=4):
        r = self.c.post(f"/points/{point_id}/samples", json={"aliquots": aliquots})
        assert r.status_code == 201, r.text
        return r.json()

    def batch(self, round_id, sample_ids, kind="composite", expect=201):
        r = self.c.post(f"/rounds/{round_id}/test-batches",
                        json={"kind": kind, "sample_ids": sample_ids})
        assert r.status_code == expect, r.text
        return r.json()

    def result(self, batch_id, result, expect=200):
        r = self.c.post(f"/test-batches/{batch_id}/result", json={"result": result})
        assert r.status_code == expect, r.text
        return r.json()

    def verdict(self, round_id):
        r = self.c.get(f"/rounds/{round_id}/verdict")
        assert r.status_code == 200, r.text
        return r.json()

    def point_verdict(self, point_id):
        r = self.c.get(f"/points/{point_id}/verdict")
        assert r.status_code == 200, r.text
        return r.json()

    def publish(self, round_id):
        r = self.c.post(f"/rounds/{round_id}/publications", json={"note": "首次发布"})
        assert r.status_code == 201, r.text
        return r.json()

    def pubs(self, round_id):
        r = self.c.get(f"/rounds/{round_id}/publications")
        assert r.status_code == 200, r.text
        return r.json()


@pytest.fixture()
def h(client):
    return Helper(client)


def _by_code(state):
    return {p["point_code"]: p for p in state["points"]}


# --------------------------------------------------------------------- 1. 全阴达标 + 发布快照
def test_negative_composite_makes_all_negative_and_compliant(h):
    rid = h.reach()
    rnd = h.round(rid)
    pids = [h.point(rnd, c) for c in ("A", "B", "C")]
    sids = [h.sample(pid, aliquots=3)["id"] for pid in pids]

    b = h.batch(rnd, sids)
    h.result(b["id"], "negative")

    state = h.verdict(rnd)
    assert state["reach_verdict"] == "compliant"
    for p in state["points"]:
        assert p["verdict"] == "negative"
        assert p["aliquots"]["used"] == 1
        assert p["aliquots"]["available"] == 2
        assert b["id"] in p["evidence"]["negative_support_batches"]

    pub = h.publish(rnd)
    assert pub["evidence_version"] == state["evidence_version"]
    assert pub["snapshot"]["reach_verdict"] == "compliant"
    assert pub["superseded"] is False
    assert h.pubs(rnd)[0]["superseded"] is False


# --------------------------------------------------------------------- 2. 阳性混测 + 扣除推导
def test_positive_composite_deduction_derives_last_point(h):
    rid = h.reach()
    rnd = h.round(rid)
    pids = {c: h.point(rnd, c) for c in ("A", "B", "C", "D")}
    sids = {c: h.sample(pid, aliquots=4)["id"] for c, pid in pids.items()}

    b = h.batch(rnd, [sids[c] for c in ("A", "B", "C", "D")])
    h.result(b["id"], "positive")

    # 阳性只证明组内至少一份阳性，不能公布到具体点
    state = h.verdict(rnd)
    assert state["reach_verdict"] == "pending"
    assert all(p["verdict"] == "unknown" for p in state["points"])

    # 逐点获得阴性支持，推导只在最后一份扣除完成时成立
    for c in ("A", "B", "C"):
        ind = h.batch(rnd, [sids[c]], kind="individual")
        h.result(ind["id"], "negative")
        state = h.verdict(rnd)
        d = _by_code(state)["D"]
        if c != "C":
            assert d["verdict"] == "unknown"
        else:
            assert d["verdict"] == "derived_positive"
            assert d["needs_review"] is True  # 证据随依赖复核
            assert d["evidence"]["derived_from_batch"] == b["id"]
            assert d["evidence"]["derived_dependencies"] == sorted(
                pids[x] for x in ("A", "B", "C")
            )

    state = h.verdict(rnd)
    assert state["reach_verdict"] == "exceeded"  # 任一点有效阳性即可报超标
    d = _by_code(state)
    assert {d[c]["verdict"] for c in ("A", "B", "C")} == {"negative"}


# --------------------------------------------------------------------- 3. 无效结果耗分装不退 + 耗尽补采两态
def test_invalid_consumes_aliquot_and_resample_flow(h):
    rid = h.reach()
    rnd = h.round(rid)
    pid = h.point(rnd, "A")
    sid = h.sample(pid, aliquots=2)["id"]

    b = h.batch(rnd, [sid], kind="individual")
    # 开始即冻结扣分装
    assert h.point_verdict(pid)["aliquots"]["available"] == 1
    h.result(b["id"], "invalid")

    pv = h.point_verdict(pid)
    assert pv["verdict"] == "unknown"          # 无效结果没有证据
    assert pv["aliquots"]["used"] == 1         # 已耗不退

    b2 = h.batch(rnd, [sid], kind="recheck")
    h.result(b2["id"], "invalid")
    pv = h.point_verdict(pid)
    assert pv["aliquots"]["available"] == 0
    assert pv["exhausted"] is True

    # 耗尽不可判定 → 补采申请；接收前后状态可区分
    r = h.c.post(f"/points/{pid}/resample-requests", json={"reason": "分装耗尽"})
    assert r.status_code == 201
    req_id = r.json()["id"]
    pv = h.point_verdict(pid)
    assert pv["resample"]["status"] == "applied"

    # 已耗尽，不能再发起检验
    h.batch(rnd, [sid], kind="individual", expect=422)
    # 未接收时重复申请拒绝
    r = h.c.post(f"/points/{pid}/resample-requests", json={"reason": "再申请"})
    assert r.status_code == 409

    r = h.c.post(f"/resample-requests/{req_id}/receive", json={"aliquots": 3})
    assert r.status_code == 201
    new_sid = r.json()["new_sample_id"]
    assert new_sid != sid
    pv = h.point_verdict(pid)
    assert pv["resample"]["status"] == "received"
    assert pv["current_sample_id"] == new_sid
    assert pv["verdict"] == "unknown"          # 新原样，旧结论不延续
    assert pv["aliquots"]["available"] == 3

    # 重复接收拒绝
    r = h.c.post(f"/resample-requests/{req_id}/receive", json={"aliquots": 1})
    assert r.status_code == 409


# --------------------------------------------------------------------- 4. 撤回误判 → 推导级联撤销 + 公告失效
def test_withdraw_removes_derived_verdict_and_marks_publication(h):
    rid = h.reach()
    rnd = h.round(rid)
    pa, pb = h.point(rnd, "A"), h.point(rnd, "B")
    sa = h.sample(pa, 3)["id"]
    sb = h.sample(pb, 3)["id"]

    comp = h.batch(rnd, [sa, sb])
    h.result(comp["id"], "positive")
    neg = h.batch(rnd, [sa], kind="individual")
    h.result(neg["id"], "negative")

    state = h.verdict(rnd)
    assert _by_code(state)["B"]["verdict"] == "derived_positive"
    pub = h.publish(rnd)
    assert pub["reach_verdict"] == "exceeded"

    # 撤回阴性个测（误判）→ B 的推导失去扣除依据
    r = h.c.post(f"/test-batches/{neg['id']}/withdraw", json={"reason": "误判"})
    assert r.status_code == 200
    state = h.verdict(rnd)
    assert _by_code(state)["B"]["verdict"] == "unknown"
    assert _by_code(state)["A"]["verdict"] == "unknown"
    assert state["reach_verdict"] == "pending"

    pubs = h.pubs(rnd)
    assert pubs[0]["id"] == pub["id"]
    assert pubs[0]["superseded"] is True             # 后来失效的公告被标明
    assert "test_withdrawn" in pubs[0]["superseded_reason"]

    # 再撤回混测本身，仍然无证据；重复撤回拒绝
    h.c.post(f"/test-batches/{comp['id']}/withdraw", json={"reason": "误判"})
    r = h.c.post(f"/test-batches/{comp['id']}/withdraw", json={"reason": "再撤"})
    assert r.status_code == 409
    assert h.verdict(rnd)["reach_verdict"] == "pending"


# --------------------------------------------------------------------- 5. 保管链失效：整批无效 + 新原样不继承旧推导
def test_chain_invalidation_voids_batches_and_resample_resets(h):
    rid = h.reach()
    rnd = h.round(rid)
    pa, pb = h.point(rnd, "A"), h.point(rnd, "B")
    sa = h.sample(pa, 4)["id"]
    sb = h.sample(pb, 4)["id"]

    neg_batch = h.batch(rnd, [sa, sb])
    h.result(neg_batch["id"], "negative")
    assert h.verdict(rnd)["reach_verdict"] == "compliant"

    # A 的原样保管链失效 → 使用它的整批结果无效
    r = h.c.post(f"/samples/{sa}/chain-invalid", json={"reason": "封条破损"})
    assert r.status_code == 200
    assert neg_batch["id"] in r.json()["voided_batches"]

    state = h.verdict(rnd)
    d = _by_code(state)
    assert d["A"]["verdict"] == "unavailable"
    assert d["A"]["needs_review"] is True
    assert d["B"]["verdict"] == "unknown"            # B 的阴性也来自该批，同步灭失
    assert state["reach_verdict"] == "pending"
    assert neg_batch["id"] in state["void_batches"]

    # 失效样本不能再发起检验，也不能重复宣布
    h.batch(rnd, [sa], kind="individual", expect=422)
    r = h.c.post(f"/samples/{sa}/chain-invalid", json={"reason": "x"})
    assert r.status_code == 409

    # 补采接收 → 新原样；旧批次仍无效，旧推导不落到新原样
    req = h.c.post(f"/points/{pa}/resample-requests", json={"reason": "链失效"}).json()
    r = h.c.post(f"/resample-requests/{req['id']}/receive", json={"aliquots": 2})
    assert r.status_code == 201
    new_sa = r.json()["new_sample_id"]
    d = _by_code(h.verdict(rnd))
    assert d["A"]["verdict"] == "unknown"
    assert d["A"]["current_sample_id"] == new_sa

    # 用新原样与 B 重测阴性，才能重新达标
    b2 = h.batch(rnd, [new_sa, sb])
    h.result(b2["id"], "negative")
    assert h.verdict(rnd)["reach_verdict"] == "compliant"


def test_chain_invalid_on_derived_positive_sample_clears_derivation(h):
    rid = h.reach()
    rnd = h.round(rid)
    pa, pb = h.point(rnd, "A"), h.point(rnd, "B")
    sa = h.sample(pa, 3)["id"]
    sb = h.sample(pb, 3)["id"]
    comp = h.batch(rnd, [sa, sb])
    h.result(comp["id"], "positive")
    neg = h.batch(rnd, [sa], kind="individual")
    h.result(neg["id"], "negative")
    assert _by_code(h.verdict(rnd))["B"]["verdict"] == "derived_positive"

    # B 的旧原样失效：混测整批无效（A 的个测阴性仍有效），新原样不得继承推导阳性
    h.c.post(f"/samples/{sb}/chain-invalid", json={"reason": "温控异常"})
    req = h.c.post(f"/points/{pb}/resample-requests", json={"reason": "链失效"}).json()
    recv = h.c.post(f"/resample-requests/{req['id']}/receive", json={"aliquots": 2}).json()
    state = h.verdict(rnd)
    d = _by_code(state)
    assert d["B"]["verdict"] == "unknown"
    assert d["B"]["current_sample_id"] == recv["new_sample_id"]
    assert d["A"]["verdict"] == "negative"           # A 的个测不依赖失效样本
    assert state["reach_verdict"] == "pending"


# --------------------------------------------------------------------- 6. 同份样本直接阳性 + 有效阴性 → 待复核
def test_conflict_between_direct_positive_and_negative(h):
    rid = h.reach()
    rnd = h.round(rid)
    pa, pb = h.point(rnd, "A"), h.point(rnd, "B")
    sa = h.sample(pa, 4)["id"]
    sb = h.sample(pb, 4)["id"]

    pos = h.batch(rnd, [sa], kind="individual")
    h.result(pos["id"], "positive")
    neg_comp = h.batch(rnd, [sa, sb])
    h.result(neg_comp["id"], "negative")

    state = h.verdict(rnd)
    d = _by_code(state)
    assert d["A"]["verdict"] == "conflict"
    assert d["A"]["needs_review"] is True
    assert d["B"]["verdict"] == "negative"
    # 冲突点不是有效阳性，也不能算全阴 → 河段待定
    assert state["reach_verdict"] == "pending"

    # 冲突点的阴性不得参与扣除推导：再加 C/D/E 阳性混测含 A，其余点全阴，
    # A 不应被当作干净阴性扣除点，也不会被推成阳性（它本身有直接阳性）
    pc, pd, pe = h.point(rnd, "C"), h.point(rnd, "D"), h.point(rnd, "E")
    sc, sd, se = h.sample(pc, 3)["id"], h.sample(pd, 3)["id"], h.sample(pe, 3)["id"]
    comp = h.batch(rnd, [sa, sc, sd, se])
    h.result(comp["id"], "positive")
    for s in (sc, sd, se):
        ind = h.batch(rnd, [s], kind="individual")
        h.result(ind["id"], "negative")
    d = _by_code(h.verdict(rnd))
    assert d["A"]["verdict"] == "conflict"
    assert all(d[x]["verdict"] == "negative" for x in ("B", "C", "D", "E"))
    assert h.verdict(rnd)["reach_verdict"] == "pending"


# --------------------------------------------------------------------- 7. 发起检验的硬性规则
def test_batch_construction_rules(h):
    rid = h.reach()
    rnd = h.round(rid)
    pa, pb = h.point(rnd, "A"), h.point(rnd, "B")
    sa = h.sample(pa, 2)["id"]
    sb = h.sample(pb, 2)["id"]

    # 超过四份
    r = h.c.post(f"/rounds/{rnd}/test-batches",
                 json={"kind": "composite", "sample_ids": [1, 2, 3, 4, 5]})
    assert r.status_code == 422
    # 同点重复（同一样本出现两次）
    r = h.c.post(f"/rounds/{rnd}/test-batches",
                 json={"kind": "composite", "sample_ids": [sa, sa]})
    assert r.status_code == 422
    # 个测只能一份
    r = h.c.post(f"/rounds/{rnd}/test-batches",
                 json={"kind": "individual", "sample_ids": [sa, sb]})
    assert r.status_code == 422
    # 单份 composite 拒绝，引导走 individual/recheck
    r = h.c.post(f"/rounds/{rnd}/test-batches",
                 json={"kind": "composite", "sample_ids": [sa]})
    assert r.status_code == 422

    # 同一点只能有一份当前原样
    r = h.c.post(f"/points/{pa}/samples", json={"aliquots": 1})
    assert r.status_code == 409

    # running 批不能重复登记结果
    b = h.batch(rnd, [sa, sb])
    h.result(b["id"], "negative")
    h.result(b["id"], "positive", expect=409)

    # 阴性点不可补采
    r = h.c.post(f"/points/{pa}/resample-requests", json={"reason": "想补"})
    assert r.status_code == 422


# --------------------------------------------------------------------- 8. 复验阳性 = 直接阳性；复验阴性可作支持
def test_recheck_individual_counts_as_single_test(h):
    rid = h.reach()
    rnd = h.round(rid)
    pa = h.point(rnd, "A")
    sa = h.sample(pa, 3)["id"]
    b = h.batch(rnd, [sa], kind="recheck")
    h.result(b["id"], "positive")
    pv = h.point_verdict(pa)
    assert pv["verdict"] == "positive"
    assert b["id"] in pv["evidence"]["direct_positive_batches"]
    assert h.verdict(rnd)["reach_verdict"] == "exceeded"


# --------------------------------------------------------------------- 9. 发布后证据变化产生新版本并标注旧公告
def test_publication_versions_and_supersession(h):
    rid = h.reach()
    rnd = h.round(rid)
    pa, pb = h.point(rnd, "A"), h.point(rnd, "B")
    sa = h.sample(pa, 2)["id"]
    sb = h.sample(pb, 2)["id"]
    b = h.batch(rnd, [sa, sb])
    h.result(b["id"], "negative")

    pub1 = h.publish(rnd)
    v1 = pub1["evidence_version"]

    h.c.post(f"/test-batches/{b['id']}/withdraw", json={"reason": "误判"})
    state = h.verdict(rnd)
    assert state["evidence_version"] > v1
    pubs = h.pubs(rnd)
    assert pubs[0]["superseded"] is True
    assert pubs[0]["snapshot"]["reach_verdict"] == "compliant"  # 快照保持发布时原样

    pub2 = h.publish(rnd)
    assert pub2["superseded"] is False
    assert pub2["reach_verdict"] == "pending"
    assert h.pubs(rnd)[1]["superseded"] is False


# --------------------------------------------------------------------- 10. 空轮次与无样本点待定
def test_empty_and_unsampled_round_is_pending(h):
    rid = h.reach()
    rnd = h.round(rid)
    assert h.verdict(rnd)["reach_verdict"] == "pending"
    h.point(rnd, "A")
    state = h.verdict(rnd)
    assert state["reach_verdict"] == "pending"
    assert state["points"][0]["verdict"] == "unavailable"


# --------------------------------------------------------------------- 11. 有分装未耗尽时不允许补采
def test_resample_blocked_while_aliquots_remain(h):
    rid = h.reach()
    rnd = h.round(rid)
    pid = h.point(rnd, "A")
    h.sample(pid, aliquots=3)  # 未做任何检验，仍是 unknown 但有分装
    r = h.c.post(f"/points/{pid}/resample-requests", json={"reason": "想换样"})
    assert r.status_code == 422


# --------------------------------------------------------------------- 12. 引擎级联推导（两个阳性混测相互依赖）
def test_engine_cascade_deduction(client):
    from app.engine import compute_round_state

    rows = {
        "points": [
            {"id": 1, "code": "A", "name": "A"},
            {"id": 2, "code": "B", "name": "B"},
            {"id": 3, "code": "C", "name": "C"},
        ],
        "samples": [
            {"id": 10, "point_id": 1, "seq": 1, "initial_aliquots": 4,
             "used_aliquots": 2, "qualified": 1, "is_current": 1},
            {"id": 11, "point_id": 2, "seq": 1, "initial_aliquots": 4,
             "used_aliquots": 2, "qualified": 1, "is_current": 1},
            {"id": 12, "point_id": 3, "seq": 1, "initial_aliquots": 4,
             "used_aliquots": 2, "qualified": 1, "is_current": 1},
        ],
        "batches": [
            {"id": 100, "kind": "composite", "status": "completed", "result": "positive"},
            {"id": 101, "kind": "composite", "status": "completed", "result": "positive"},
            {"id": 102, "kind": "individual", "status": "completed", "result": "negative"},
        ],
        "items": [
            {"batch_id": 100, "sample_id": 10, "point_id": 1},
            {"batch_id": 100, "sample_id": 11, "point_id": 2},
            {"batch_id": 101, "sample_id": 11, "point_id": 2},
            {"batch_id": 101, "sample_id": 12, "point_id": 3},
            {"batch_id": 102, "sample_id": 10, "point_id": 1},
        ],
        "resamples": [],
    }
    state = compute_round_state(rows)
    d = {p["point_id"]: p for p in state["points"]}
    # A 阴性 → 批100 扣除 A 后推导 B 阳性 → 批101 扣除 B 后推导 C 阳性
    assert d[1]["verdict"] == "negative"
    assert d[2]["verdict"] == "derived_positive"
    assert d[3]["verdict"] == "derived_positive"
    assert d[3]["evidence"]["derived_dependencies"] == [2]
    assert state["reach_verdict"] == "exceeded"
