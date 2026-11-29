"""装桶批次与召回冒烟脚本：对运行中的服务走完整业务链路。

用法：python scripts/smoke_packing.py [base_url]

场景：
1. 用既有采样检验 + 取水接口造出一张实领回执；
2. 建仓配计划（统一每桶水量）与两仓一安置点，装桶入库两个批次；
3. 调拨受理（扣库入仓）、安置点签收（扣库），草稿单须确认后才记账；
4. 召回某批次：给出每仓可能桶数区间并封存上限>0 的仓，签收单进入待通知；
5. 补登盘点把签收桶钉到另一批，封存与待通知随之重算，确认记录保留；
6. 幂等重送返回原记录、同键异内容冲突。
"""
from __future__ import annotations

import sys

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8899"
c = httpx.Client(base_url=BASE, timeout=15)
_n = 0


def key() -> str:
    global _n
    _n += 1
    return f"smoke-pack-{_n}"


def show(title: str, resp: httpx.Response, code: int = 200) -> dict:
    print(f"\n== {title} -> {resp.status_code}")
    data = resp.json()
    print(data)
    assert resp.status_code == code, data
    return data


def post(path: str, body: dict, code: int = 200) -> dict:
    return show(f"POST {path}", c.post(path, json=body,
                                        headers={"Idempotency-Key": key()}), code)


# 1. 造一张实领回执（复用既有采样检验与取水接口）
def compliant(code: str) -> dict:
    rid = show("建河段", c.post("/reaches", json={"code": code, "name": code}), 201)["id"]
    rnd = show("建轮次", c.post(f"/reaches/{rid}/rounds", json={"seq": 1}), 201)["id"]
    pid = show("建采样点", c.post(f"/rounds/{rnd}/points",
                                  json={"code": "p", "name": "p"}), 201)["id"]
    sid = show("交原样", c.post(f"/points/{pid}/samples", json={"aliquots": 3}), 201)["id"]
    bid = show("发起个测", c.post(f"/rounds/{rnd}/test-batches",
                                  json={"kind": "individual", "sample_ids": [sid]}), 201)["id"]
    show("登记阴性", c.post(f"/test-batches/{bid}/result", json={"result": "negative"}))
    return {"reach_id": rid, "round_id": rnd}


src, dst = compliant("PK-SRC"), compliant("PK-DST")
period = show("建供水期", c.post("/supply-periods",
                                 json={"code": "PK-PERIOD", "name": "装桶供水"}), 201)["id"]
for info in (src, dst):
    show("绑定河段", c.post(f"/supply-periods/{period}/reach-bindings",
                            json={"reach_id": info["reach_id"],
                                  "round_id": info["round_id"]}), 201)
show("输水边", c.post(f"/supply-periods/{period}/edges",
                      json={"from_reach_id": src["reach_id"],
                            "to_reach_id": dst["reach_id"], "capacity": 100}), 201)
show("供水点", c.post(f"/supply-periods/{period}/supply-points",
                      json={"code": "S", "reach_id": src["reach_id"], "amount": 100}), 201)
req = show("取水申请", c.post(f"/supply-periods/{period}/requests",
                              json={"code": "R", "target_reach_id": dst["reach_id"],
                                    "demand": 100, "priority": 1}), 201)
show("首次分配", c.post(f"/supply-periods/{period}/allocations"), 201)
receipt = show("领取 100", c.post(f"/supply-periods/{period}/draws",
                                  json={"request_id": req["id"], "amount": 100},
                                  headers={"Idempotency-Key": "smoke-draw"}), 201)
receipt_id = receipt["receipt_id"]

# 2. 仓配计划：每桶 10 单位水量，100 实领 = 10 桶
plan = post("/packing-plans", {"code": "PK-PLAN", "name": "召回演示",
                               "litres_per_bucket": 10}, 201)["id"]
w1 = post(f"/packing-plans/{plan}/warehouses", {"code": "W1", "name": "中转仓一"}, 201)["id"]
w2 = post(f"/packing-plans/{plan}/warehouses", {"code": "W2", "name": "中转仓二"}, 201)["id"]
sh = post(f"/packing-plans/{plan}/shelters", {"code": "SH", "name": "安置点"}, 201)["id"]
b1 = post(f"/packing-plans/{plan}/intakes",
          {"code": "B1", "receipt_id": receipt_id, "warehouse_id": w1, "buckets": 5}, 201)
b2 = post(f"/packing-plans/{plan}/intakes",
          {"code": "B2", "receipt_id": receipt_id, "warehouse_id": w1, "buckets": 5}, 201)
show("回执超额装桶被拒", c.post(
    f"/packing-plans/{plan}/intakes",
    json={"code": "B3", "receipt_id": receipt_id, "warehouse_id": w1, "buckets": 1},
    headers={"Idempotency-Key": key()}), 422)

# 3. 调拨受理与签收
tr = post(f"/packing-plans/{plan}/transfers",
          {"code": "T1", "from_warehouse_id": w1, "to_warehouse_id": w2,
           "buckets": 4}, 201)
show("调拨未受理前不计库存", c.get(f"/packing-plans/{plan}"))
post(f"/packing-plans/{plan}/transfers/{tr['id']}/accept", {}, 200)
dl = post(f"/packing-plans/{plan}/deliveries",
          {"code": "D1", "warehouse_id": w1, "shelter_id": sh, "buckets": 2}, 201)
post(f"/packing-plans/{plan}/deliveries/{dl['id']}/sign", {}, 200)

# 4. 召回 B1：给出可能桶数区间，封存上限>0 的仓
disp = post(f"/packing-plans/{plan}/recalls",
            {"batch_id": b1["id"], "reason": "质量复核"}, 201)
assert disp["sealed_warehouses"], disp

# 5. 先补登"签收前"盘点：W1 有 B1 4 + B2 2，W2 有 B1 1 + B2 3
events = c.get(f"/packing-plans/{plan}").json()["events"]
ev_transfer, ev_delivery = events[-2]["id"], events[-1]["id"]
before_body = {"after_event_id": ev_transfer, "counted_at": "2026-11-29T11:00:00Z",
               "lines": [
                   {"warehouse_id": w1, "batch_id": b1["id"], "buckets": 4},
                   {"warehouse_id": w1, "batch_id": b2["id"], "buckets": 2},
                   {"warehouse_id": w2, "batch_id": b1["id"], "buckets": 1},
                   {"warehouse_id": w2, "batch_id": b2["id"], "buckets": 3},
               ]}
count = show("补登签收前盘点", c.post(
    f"/packing-plans/{plan}/inventory-counts", json=before_body,
    headers={"Idempotency-Key": "smoke-count-1"}), 201)
disposal = show("召回处置", c.get(f"/packing-plans/{plan}/recall-disposal"))
# 签收的 2 桶可能含 0..2 桶 B1，故进入待通知
notice = next(n for n in disposal["notices"] if n["delivery_id"] == dl["id"])
assert notice["status"] == "pending"
post(f"/packing-plans/{plan}/recall-notices/{notice['notice_id']}/confirm", {}, 200)

# 6. 同一盘点重送返回原记录；同键异内容冲突
replay = show("盘点重送（原记录）", c.post(
    f"/packing-plans/{plan}/inventory-counts", json=before_body,
    headers={"Idempotency-Key": "smoke-count-1"}), 201)
assert replay["id"] == count["id"] and replay["replayed"] is True
changed = dict(before_body)
changed["lines"] = before_body["lines"][:-1] + [
    {"warehouse_id": w2, "batch_id": b2["id"], "buckets": 2}]
show("同键异内容冲突", c.post(
    f"/packing-plans/{plan}/inventory-counts", json=changed,
    headers={"Idempotency-Key": "smoke-count-1"}), 409)

# 7. 再补登"签收后"盘点：签收走的 2 桶全属 B2，B1 未进入签收。
#    签收单改判无需通知，但此前已确认记录保留。
after_body = {"after_event_id": ev_delivery, "counted_at": "2026-11-29T13:00:00Z",
              "lines": [
                  {"warehouse_id": w1, "batch_id": b1["id"], "buckets": 4},
                  {"warehouse_id": w1, "batch_id": b2["id"], "buckets": 0},
                  {"warehouse_id": w2, "batch_id": b1["id"], "buckets": 1},
                  {"warehouse_id": w2, "batch_id": b2["id"], "buckets": 3},
              ]}
show("补登签收后盘点：签收不含召回批次", c.post(
    f"/packing-plans/{plan}/inventory-counts", json=after_body,
    headers={"Idempotency-Key": "smoke-count-2"}), 201)
final = show("最终处置", c.get(f"/packing-plans/{plan}/recall-disposal"))
got = next(n for n in final["notices"] if n["delivery_id"] == dl["id"])
assert got["confirmed_at"] and got["not_required_at"], got

print("\n装桶召回冒烟全部断言通过 ✓")
