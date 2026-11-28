"""手工冒烟脚本：对运行中的服务走一条完整业务链路。

用法：python scripts/smoke.py [base_url]
"""
import sys

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8899"
c = httpx.Client(base_url=BASE, timeout=10)


def show(title, resp):
    data = resp.json()
    print(f"\n== {title} -> {resp.status_code}")
    print(data)
    resp.raise_for_status()
    return data


# 1. 建档
reach = show("建河段", c.post("/reaches", json={"code": "RH-01", "name": "示范河段"}))
rnd = show("建轮次", c.post(f"/reaches/{reach['id']}/rounds", json={"seq": 1}))
rid = rnd["id"]
pids, sids = {}, {}
for code in ("A", "B", "C"):
    p = show(f"建点{code}", c.post(f"/rounds/{rid}/points", json={"code": code, "name": f"点{code}"}))
    s = show(f"采样{code}", c.post(f"/points/{p['id']}/samples", json={"aliquots": 4}))
    pids[code], sids[code] = p["id"], s["id"]

# 2. 四份以内混样，阳性
b = show("发起3份混样", c.post(f"/rounds/{rid}/test-batches",
                              json={"kind": "composite", "sample_ids": list(sids.values())}))
show("登记阳性", c.post(f"/test-batches/{b['id']}/result", json={"result": "positive"}))
st = show("阳性后结论（应 pending，点均 unknown）", c.get(f"/rounds/{rid}/verdict"))

# 3. 两个点阴性个测 → 第三点推导阳性
for code in ("A", "B"):
    ind = show(f"{code} 阴性个测", c.post(f"/rounds/{rid}/test-batches",
                                        json={"kind": "individual", "sample_ids": [sids[code]]}))
    c.post(f"/test-batches/{ind['id']}/result", json={"result": "negative"}).raise_for_status()
st = show("扣除后结论（C 应 derived_positive，河段 exceeded）", c.get(f"/rounds/{rid}/verdict"))
pub = show("超标发布", c.post(f"/rounds/{rid}/publications", json={"note": "第一期超标公告"}))

# 4. 撤回 A 的阴性个测 → 推导失去依据 → 旧公告失效
neg_a = [x for x in st["points"] if x["point_code"] == "A"][0]["evidence"]["negative_support_batches"][0]
show("撤回 A 阴性个测", c.post(f"/test-batches/{neg_a}/withdraw", json={"reason": "误判撤回"}))
st = show("撤回后结论（应回 pending）", c.get(f"/rounds/{rid}/verdict"))
pubs = show("公告列表（旧公告应 superseded=true）", c.get(f"/rounds/{rid}/publications"))
log = show("证据版本日志", c.get(f"/rounds/{rid}/evidence-log"))

assert st["reach_verdict"] == "pending"
assert pubs[0]["superseded"] is True
assert len(log) == len({e["version"] for e in log})
print("\n冒烟全部断言通过 ✓")
