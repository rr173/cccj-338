"""应急取水额度分配冒烟脚本：对运行中的服务走完整业务链路。

用法：python scripts/smoke_water.py [base_url]

场景：
1. 三个达标河段组成 DAG，两供水点、两个优先级不同的取水申请；
2. 共享通道下高优先级先取满，低优先级取剩余，回执记录实际路径；
3. 部分领取后调整需求 → 暂停 → 重新分配（已领保留、旧版拒领）；
4. 改判超标立即暂停、撤回恢复后须重新分配才能继续领；
5. 幂等键重放返回原回执，同键异内容冲突。
"""
from __future__ import annotations

import sys

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8899"
c = httpx.Client(base_url=BASE, timeout=10)


def show(title: str, resp: httpx.Response, code: int = 200) -> dict:
    print(f"\n== {title} -> {resp.status_code}")
    data = resp.json()
    print(data)
    assert resp.status_code == code, data
    return data


# 1. 三个达标河段（复用既有采样检验接口）
reaches: dict[str, dict] = {}
for code in ("UP", "MID", "DOWN"):
    rid = show("建河段", c.post("/reaches", json={"code": f"W-{code}", "name": code}), 201)["id"]
    rnd = show("建轮次", c.post(f"/reaches/{rid}/rounds", json={"seq": 1}), 201)["id"]
    pid = show("建采样点", c.post(f"/rounds/{rnd}/points", json={"code": "p", "name": "p"}), 201)["id"]
    sid = show("交原样", c.post(f"/points/{pid}/samples", json={"aliquots": 3}), 201)["id"]
    bid = show("发起个测", c.post(f"/rounds/{rnd}/test-batches",
                                  json={"kind": "individual", "sample_ids": [sid]}), 201)["id"]
    show("登记阴性", c.post(f"/test-batches/{bid}/result", json={"result": "negative"}))
    reaches[code] = {"reach_id": rid, "round_id": rnd, "sample_id": sid}

# 2. 供水期建档：DAG + 供水点 + 申请
period_id = show("建供水期", c.post("/supply-periods",
                                    json={"code": "P-2026-1", "name": "2026 第一供水期"}), 201)["id"]
for info in reaches.values():
    show("绑定河段轮次", c.post(f"/supply-periods/{period_id}/reach-bindings",
                                json={"reach_id": info["reach_id"], "round_id": info["round_id"]}), 201)
up, mid, down = reaches["UP"]["reach_id"], reaches["MID"]["reach_id"], reaches["DOWN"]["reach_id"]
show("边 UP->DOWN=6", c.post(f"/supply-periods/{period_id}/edges",
                             json={"from_reach_id": up, "to_reach_id": down, "capacity": 6}), 201)
show("边 MID->DOWN=8", c.post(f"/supply-periods/{period_id}/edges",
                              json={"from_reach_id": mid, "to_reach_id": down, "capacity": 8}), 201)
show("供水点 S1=10", c.post(f"/supply-periods/{period_id}/supply-points",
                            json={"code": "S1", "reach_id": up, "amount": 10}), 201)
show("供水点 S2=8", c.post(f"/supply-periods/{period_id}/supply-points",
                           json={"code": "S2", "reach_id": mid, "amount": 8}), 201)
ra = show("申请 A 需求10 优先级1", c.post(f"/supply-periods/{period_id}/requests",
          json={"code": "A", "target_reach_id": down, "demand": 10, "priority": 1}), 201)
rb = show("申请 B 需求10 优先级2", c.post(f"/supply-periods/{period_id}/requests",
          json={"code": "B", "target_reach_id": down, "demand": 10, "priority": 2}), 201)

# 3. 首次分配：共享通道下 A 取满 10，B 取剩余 4
v1 = show("首次分配", c.post(f"/supply-periods/{period_id}/allocations"), 201)
entry_a = next(e for e in v1["entries"] if e["request_id"] == ra["id"])
entry_b = next(e for e in v1["entries"] if e["request_id"] == rb["id"])
assert entry_a["quota"] == 10 and entry_b["quota"] == 4, v1["entries"]

# 4. A 部分领取 3，幂等重放与冲突
receipt = show("A 领取 3", c.post(f"/supply-periods/{period_id}/draws",
                                  json={"request_id": ra["id"], "amount": 3},
                                  headers={"Idempotency-Key": "draw-a-1"}), 201)
assert sum(p["volume"] for p in receipt["paths"]) == 3
replay = show("同键重放（原回执）", c.post(f"/supply-periods/{period_id}/draws",
                                          json={"request_id": ra["id"], "amount": 3},
                                          headers={"Idempotency-Key": "draw-a-1"}), 201)
assert replay["receipt_id"] == receipt["receipt_id"] and replay["replayed"] is True
show("同键异内容冲突", c.post(f"/supply-periods/{period_id}/draws",
                             json={"request_id": ra["id"], "amount": 4},
                             headers={"Idempotency-Key": "draw-a-1"}), 409)

# 5. 调整需求 → 暂停 → 重新分配
show("调整 A 需求为 12（暂停）", c.patch(f"/supply-periods/{period_id}/requests/{ra['id']}",
                                        json={"demand": 12}))
show("暂停期间领取拒绝", c.post(f"/supply-periods/{period_id}/draws",
                                json={"request_id": ra["id"], "amount": 1},
                                headers={"Idempotency-Key": "draw-a-x"}), 409)
v2 = show("重新分配", c.post(f"/supply-periods/{period_id}/allocations"), 201)
assert v2["version"] == 2 and v2["status"] == "active"
assert next(e for e in v2["entries"] if e["request_id"] == ra["id"])["drawn"] == 3

# 6. 改判超标 → 立即暂停；撤回恢复 → 须重新分配
batch = show("DOWN 新增阳性个测", c.post(
    f"/rounds/{reaches['DOWN']['round_id']}/test-batches",
    json={"kind": "individual", "sample_ids": [reaches["DOWN"]["sample_id"]]}), 201)["id"]
show("登记阳性（分配暂停）", c.post(f"/test-batches/{batch}/result",
                                    json={"result": "positive"}))
cur = show("当前分配应 suspended", c.get(f"/supply-periods/{period_id}/allocations/current"))
assert cur["status"] == "suspended"
show("暂停领取拒绝", c.post(f"/supply-periods/{period_id}/draws",
                            json={"request_id": rb["id"], "amount": 1},
                            headers={"Idempotency-Key": "draw-b-1"}), 409)
show("撤回阳性（恢复达标）", c.post(f"/test-batches/{batch}/withdraw",
                                    json={"reason": "实验室误判"}))
show("未重新分配仍拒绝领取", c.post(f"/supply-periods/{period_id}/draws",
                                    json={"request_id": rb["id"], "amount": 1},
                                    headers={"Idempotency-Key": "draw-b-2"}), 409)
v3 = show("重新分配后恢复 active", c.post(f"/supply-periods/{period_id}/allocations"), 201)
assert v3["status"] == "active"

# 7. 核对查询
util = show("利用率与核对依据", c.get(f"/supply-periods/{period_id}/utilization"))
for e in util["edges"]:
    assert e["used"] <= e["capacity"]
for s in util["supplies"]:
    assert s["used"] <= s["amount"]
receipts = show("回执列表", c.get(f"/supply-periods/{period_id}/receipts"))
assert len(receipts) == 1 and receipts[0]["amount"] == 3

print("\n应急取水冒烟全部断言通过 ✓")
