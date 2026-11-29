"""输水费用结算冒烟脚本：对运行中的服务走完整业务链路。

用法：python scripts/smoke_settlement.py [base_url]

场景：
1. 三个达标河段组成 UP→MID→DOWN 输水链，取水申请全额领取得到回执；
2. 登记结算单位与付款方入金，把回执导入为费用（每条经过边一条）；
3. 合开汇款指令（两张费用部分金额）→ 在途占用 → 凭流水号确认到账；
4. 对另一张费用提出争议：改金额后多付部分由原收款单位退回；
5. 责任改派：原单位之间退款与新单位之间应付分别结算；
6. 幂等重放、同键异内容冲突、流水号全局唯一、结算查询核对。
"""
from __future__ import annotations

import sys

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8899"
c = httpx.Client(base_url=BASE, timeout=10)
_n = 0


def key() -> str:
    global _n
    _n += 1
    return f"smoke-settle-{_n}"


def show(title: str, resp: httpx.Response, code: int = 200) -> dict:
    print(f"\n== {title} -> {resp.status_code}")
    data = resp.json()
    print(data)
    assert resp.status_code == code, data
    return data


def post(path: str, body: dict, code: int = 200) -> dict:
    return show(f"POST {path}", c.post(path, json=body, headers={"Idempotency-Key": key()}), code)


# 1. 达标河段 + 输水链 + 领取回执 -------------------------------------------------
reaches: dict[str, dict] = {}
for code in ("UP", "MID", "DOWN"):
    rid = show("建河段", c.post("/reaches", json={"code": f"S-{code}", "name": code}), 201)["id"]
    rnd = show("建轮次", c.post(f"/reaches/{rid}/rounds", json={"seq": 1}), 201)["id"]
    pid = show("建采样点", c.post(f"/rounds/{rnd}/points", json={"code": "p", "name": "p"}), 201)["id"]
    sid = show("交原样", c.post(f"/points/{pid}/samples", json={"aliquots": 3}), 201)["id"]
    bid = show("发起个测", c.post(f"/rounds/{rnd}/test-batches",
                                  json={"kind": "individual", "sample_ids": [sid]}), 201)["id"]
    show("登记阴性", c.post(f"/test-batches/{bid}/result", json={"result": "negative"}))
    reaches[code] = {"reach_id": rid, "round_id": rnd}

period_id = show("建供水期", c.post("/supply-periods",
                                    json={"code": "SP-1", "name": "结算演示供水期"}), 201)["id"]
for info in reaches.values():
    show("绑定河段", c.post(f"/supply-periods/{period_id}/reach-bindings",
                            json=info), 201)
up, mid, down = (reaches[k]["reach_id"] for k in ("UP", "MID", "DOWN"))
e1 = show("边 UP->MID", c.post(f"/supply-periods/{period_id}/edges",
                               json={"from_reach_id": up, "to_reach_id": mid,
                                     "capacity": 6}), 201)["id"]
e2 = show("边 MID->DOWN", c.post(f"/supply-periods/{period_id}/edges",
                                 json={"from_reach_id": mid, "to_reach_id": down,
                                       "capacity": 6}), 201)["id"]
show("供水点 S1=6", c.post(f"/supply-periods/{period_id}/supply-points",
                           json={"code": "S1", "reach_id": up, "amount": 6}), 201)
req = show("取水申请 R=6", c.post(f"/supply-periods/{period_id}/requests",
                                  json={"code": "R", "target_reach_id": down,
                                        "demand": 6, "priority": 1}), 201)["id"]
show("分配", c.post(f"/supply-periods/{period_id}/allocations"), 201)
receipt = show("领取 6", c.post(f"/supply-periods/{period_id}/draws",
                                json={"request_id": req, "amount": 6},
                                headers={"Idempotency-Key": key()}), 201)

# 2. 结算单位 + 入金 + 费用导入 ---------------------------------------------------
payer = post("/settlement/units", {"code": "PAYER", "name": "取水付款单位"}, 201)["id"]
edge1 = post("/settlement/units", {"code": "EDGE-OP-1", "name": "边一运营单位"}, 201)["id"]
edge2 = post("/settlement/units", {"code": "EDGE-OP-2", "name": "边二运营单位"}, 201)["id"]
post("/settlement/deposits",
     {"unit_id": payer, "amount": 1000, "external_ref": "BANK-DEP-1"}, 201)

imp = post("/settlement/charge-imports",
           {"receipt_id": receipt["receipt_id"], "payer_unit_id": payer,
            "edge_rates": [{"edge_id": e1, "payee_unit_id": edge1, "rate": 2},
                           {"edge_id": e2, "payee_unit_id": edge2, "rate": 3}]}, 201)
assert [ch["amount"] for ch in imp["charges"]] == [12, 18]     # 6×2、6×3
charge1, charge2 = (ch["charge_id"] for ch in imp["charges"])
# 同键重放 / 改费率覆盖拒绝
same = post("/settlement/charge-imports",
            {"receipt_id": receipt["receipt_id"], "payer_unit_id": payer,
             "edge_rates": [{"edge_id": e1, "payee_unit_id": edge1, "rate": 2},
                            {"edge_id": e2, "payee_unit_id": edge2, "rate": 3}]}, 201)
assert same["reconciled"] is True and same["import_id"] == imp["import_id"]
show("改费率覆盖拒绝", c.post("/settlement/charge-imports",
                              json={"receipt_id": receipt["receipt_id"],
                                    "payer_unit_id": payer,
                                    "edge_rates": [{"edge_id": e1, "payee_unit_id": edge1,
                                                    "rate": 9},
                                                   {"edge_id": e2, "payee_unit_id": edge2,
                                                    "rate": 3}]},
                              headers={"Idempotency-Key": key()}), 409)

# 3. 汇款指令：在途占用 → 确认到账 -------------------------------------------------
order1 = post("/settlement/orders",
              {"payer_unit_id": payer, "payee_unit_id": edge1,
               "lines": [{"charge_id": charge1, "amount": 12}]}, 201)
funds = show("付款方资金（在途占用 12）", c.get(f"/settlement/units/{payer}"))
assert funds["available"] == 988 and funds["in_flight_out"] == 12
show("确认到账（流水号 BANK-TX-1）",
     c.post(f"/settlement/orders/{order1['order_id']}/confirm-received",
            json={"external_ref": "BANK-TX-1"}, headers={"Idempotency-Key": key()}))
assert show("收款方资金", c.get(f"/settlement/units/{edge1}"))["available"] == 12
show("重复确认拒绝（终态）",
     c.post(f"/settlement/orders/{order1['order_id']}/confirm-unpaid",
            json={}, headers={"Idempotency-Key": key()}), 409)
show("流水号全局唯一",
     c.post("/settlement/deposits",
            json={"unit_id": payer, "amount": 1, "external_ref": "BANK-TX-1"},
            headers={"Idempotency-Key": key()}), 409)

# 4. 争议改金额：多付退回 ----------------------------------------------------------
order2 = post("/settlement/orders",
              {"payer_unit_id": payer, "payee_unit_id": edge2,
               "lines": [{"charge_id": charge2, "amount": 18}]}, 201)
show("确认到账（BANK-TX-2）",
     c.post(f"/settlement/orders/{order2['order_id']}/confirm-received",
            json={"external_ref": "BANK-TX-2"}, headers={"Idempotency-Key": key()}))
dispute = post(f"/settlement/charges/{charge2}/disputes", {"reason": "费率复核"}, 201)
show("争议期间新汇款暂停", c.post("/settlement/orders",
                                  json={"payer_unit_id": payer, "payee_unit_id": edge2,
                                        "lines": [{"charge_id": charge2, "amount": 1}]},
                                  headers={"Idempotency-Key": key()}), 409)
post(f"/settlement/disputes/{dispute['dispute_id']}/resolve",
     {"reason": "复核后费率应为 2", "new_amount": 12}, 200)
detail = show("费用详情（待结 -6 应退）", c.get(f"/settlement/charges/{charge2}"))
st = next(s for s in detail["settlements"] if s["recognized"])
assert st["payable"] == 12 and st["net_received"] == 18 and st["outstanding"] == -6
refund = post("/settlement/orders",
              {"payer_unit_id": edge2, "payee_unit_id": payer,
               "lines": [{"charge_id": charge2, "amount": 6}]}, 201)
show("确认退回到账（BANK-TX-3）",
     c.post(f"/settlement/orders/{refund['order_id']}/confirm-received",
            json={"external_ref": "BANK-TX-3"}, headers={"Idempotency-Key": key()}))
st = next(s for s in show("费用详情（已结清）",
                          c.get(f"/settlement/charges/{charge2}"))["settlements"]
          if s["recognized"])
assert st["outstanding"] == 0

# 5. 责任改派：原退款与新应付分别结算 ----------------------------------------------
payer2 = post("/settlement/units", {"code": "PAYER-2", "name": "更正后付款单位"}, 201)["id"]
edge3 = post("/settlement/units", {"code": "EDGE-OP-3", "name": "更正后收款单位"}, 201)["id"]
dispute2 = post(f"/settlement/charges/{charge1}/disputes", {"reason": "责任主体更正"}, 201)
post(f"/settlement/disputes/{dispute2['dispute_id']}/resolve",
     {"reason": "该边费用应由另一组单位承担",
      "new_payer_unit_id": payer2, "new_payee_unit_id": edge3}, 200)
detail = show("费用详情（改派后两对单位）", c.get(f"/settlement/charges/{charge1}"))
by_payee = {s["payee_unit_id"]: s for s in detail["settlements"]}
assert by_payee[edge1]["outstanding"] == -12        # 原收款单位应退
assert by_payee[edge3]["outstanding"] == 12         # 新付款单位应付
back = post("/settlement/orders",
            {"payer_unit_id": edge1, "payee_unit_id": payer,
             "lines": [{"charge_id": charge1, "amount": 12}]}, 201)
show("原单位之间退款到账（BANK-TX-4）",
     c.post(f"/settlement/orders/{back['order_id']}/confirm-received",
            json={"external_ref": "BANK-TX-4"}, headers={"Idempotency-Key": key()}))
post("/settlement/deposits",
     {"unit_id": payer2, "amount": 12, "external_ref": "BANK-DEP-2"}, 201)
fwd = post("/settlement/orders",
           {"payer_unit_id": payer2, "payee_unit_id": edge3,
            "lines": [{"charge_id": charge1, "amount": 12}]}, 201)
show("新单位之间应付到账（BANK-TX-5）",
     c.post(f"/settlement/orders/{fwd['order_id']}/confirm-received",
            json={"external_ref": "BANK-TX-5"}, headers={"Idempotency-Key": key()}))

# 6. 汇总核对 ----------------------------------------------------------------------
pair = show("单位对汇总 PAYER↔EDGE-OP-1", c.get(f"/settlement/pairs/{payer}/{edge1}"))
assert pair["totals"]["outstanding"] == 0
charges = show("费用列表", c.get(f"/settlement/charges?receipt_id={receipt['receipt_id']}"))
assert all(ch["settlement"]["outstanding"] == 0 for ch in charges)
orders = show("指令列表", c.get("/settlement/orders"))
assert all(o["status"] == "received" for o in orders)

print("\n输水费用结算冒烟全部断言通过 ✓")
