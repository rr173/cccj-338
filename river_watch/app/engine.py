"""证据与结论推导引擎。

本模块只做"读 + 推导"，不写库。给定一个轮次的全部原始数据，重算：

1. 各检验批是否仍是有效证据（批内任一样本保管链失效 / 检验被撤回 /
   结果无效 ⇒ 整批无证据；无效结果耗用的分装在服务层已扣减，不退）。
2. 每个点当前原样的证据集合：
   - 有效阴性支持：有效个测阴性，或该点参与的有效阴性混测；
   - 直接阳性：以该点唯一份样本进行的有效阳性个测；
   - 推导阳性：从有效阳性混测中扣除"有有效阴性支持且无冲突"的点后，
     组内仅剩一个未解释点时推导得出，证据依赖整批与被扣除的阴性，须复核。
3. 点结论（按优先级）：
   无当前原样 / 当前原样保管链失效 → unavailable
   直接阳性 ∧ 有效阴性            → conflict（待复核，阴性不得参与推导）
   直接阳性                       → positive
   推导阳性                       → derived_positive（待复核）
   有效阴性支持                   → negative
   否则                           → unknown
4. 河段结论：任一有效阳性 → exceeded；所有指定点有效阴性 → compliant；
   其余（无有效阳性但尚未全阴，含待定/待复核/缺样）→ pending。

关键不变量
----------
- 阴性支持只来自有效个测或阴性混测，绝不从推导阳性反推阴性；
- 待复核（冲突）点的阴性不得用于扣除推导；
- 推导只作用于"当前原样"——补采产生新原样后，旧批中的旧样本 id 与新
  原样 id 不同，旧推导自然不会落到新原样上；
- 任一样本保管链失效，使用它的整批结果无效（直接阳性证据同时灭失）。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# 点结论枚举
UNAVAILABLE = "unavailable"          # 无合格当前原样（待/需补采）
CONFLICT = "conflict"                # 同份样本直接阳性 + 有效阴性，待复核
POSITIVE = "positive"                # 有效直接阳性
DERIVED_POSITIVE = "derived_positive"  # 混测扣除推导阳性（证据随依赖复核）
NEGATIVE = "negative"                # 有效阴性
UNKNOWN = "unknown"                  # 证据不足，尚未判定

# 河段结论
EXCEEDED = "exceeded"                # 超标：任一点有效阳性
COMPLIANT = "compliant"              # 达标：所有指定点均为有效阴性
PENDING = "pending"                  # 待定：无有效阳性但未全阴

# 需要补采的结论
RESAMPLE_VERDICTS = {UNAVAILABLE, UNKNOWN}
# 计入河段"有效阳性"的结论
POSITIVE_VERDICTS = {POSITIVE, DERIVED_POSITIVE}
# 有效阴性结论
NEGATIVE_VERDICTS = {NEGATIVE}


@dataclass
class PointState:
    point_id: int
    point_code: str
    point_name: str
    current_sample_id: int | None
    sample_qualified: bool
    initial_aliquots: int
    used_aliquots: int
    available_aliquots: int
    verdict: str
    needs_review: bool
    direct_positive_batches: list[int] = field(default_factory=list)
    negative_support_batches: list[int] = field(default_factory=list)
    derived_from_batch: int | None = None
    derived_dependencies: list[int] = field(default_factory=list)
    resample_id: int | None = None
    resample_status: str | None = None
    exhausted: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "point_id": self.point_id,
            "point_code": self.point_code,
            "point_name": self.point_name,
            "current_sample_id": self.current_sample_id,
            "sample_qualified": self.sample_qualified,
            "aliquots": {
                "initial": self.initial_aliquots,
                "used": self.used_aliquots,
                "available": self.available_aliquots,
            },
            "verdict": self.verdict,
            "needs_review": self.needs_review,
            "exhausted": self.exhausted,
            "resample": (
                None
                if self.resample_id is None
                else {
                    "id": self.resample_id,
                    "status": self.resample_status,
                }
            ),
            "evidence": {
                "direct_positive_batches": self.direct_positive_batches,
                "negative_support_batches": self.negative_support_batches,
                "derived_from_batch": self.derived_from_batch,
                "derived_dependencies": self.derived_dependencies,
            },
        }


def _effective_batches(rows: list[Any], valid_sample_ids: set[int]) -> dict[int, dict[str, Any]]:
    """返回有效批映射 batch_id -> 信息。

    有效条件：已完成、未撤回、结果为阴性/阳性（无效结果无证据）、
    批内冻结的全部样本当前仍保管链有效。
    """
    items_by_batch: dict[int, list[Any]] = {}
    for it in rows["items"]:
        items_by_batch.setdefault(it["batch_id"], []).append(it)

    effective: dict[int, dict[str, Any]] = {}
    for b in rows["batches"]:
        if b["status"] != "completed" or b["result"] not in ("negative", "positive"):
            continue
        items = items_by_batch.get(b["id"], [])
        if not items:
            continue
        # 原样失效使使用它的整批结果无效
        if any(it["sample_id"] not in valid_sample_ids for it in items):
            continue
        effective[b["id"]] = {
            "id": b["id"],
            "kind": b["kind"],
            "result": b["result"],
            "sample_ids": [it["sample_id"] for it in items],
            "point_ids": [it["point_id"] for it in items],
        }
    return effective


def compute_round_state(rows: dict[str, Any]) -> dict[str, Any]:
    """根据轮次全量数据重算所有点与河段结论。

    参数 ``rows`` 键：``points``、``samples``、``batches``、``items``、
    ``resamples``，均为可按列名取值的映射序列（sqlite3.Row 或 dict）。
    """
    points = [dict(p) for p in rows["points"]]
    samples = [dict(s) for s in rows["samples"]]
    resamples = [dict(r) for r in rows["resamples"]]

    current_sample: dict[int, dict[str, Any]] = {
        s["point_id"]: s for s in samples if s["is_current"] == 1
    }
    # 保管链仍有效的样本（含历史样本；失效样本参与的批次整批无效）
    valid_sample_ids = {s["id"] for s in samples if s["qualified"] == 1}

    effective = _effective_batches(rows, valid_sample_ids)

    # 每个点针对其"当前原样"收集证据
    neg_support: dict[int, list[int]] = {p["id"]: [] for p in points}
    direct_pos: dict[int, list[int]] = {p["id"]: [] for p in points}
    for b in effective.values():
        for pid, sid in zip(b["point_ids"], b["sample_ids"]):
            cur = current_sample.get(pid)
            if cur is None or sid != cur["id"]:
                continue  # 旧原样的证据不落到新原样上（补采即新原样）
            if b["result"] == "negative":
                neg_support[pid].append(b["id"])
            elif b["result"] == "positive" and len(b["sample_ids"]) == 1:
                # 个测阳性（含复验个测）= 直接阳性
                direct_pos[pid].append(b["id"])

    # ---- 阳性混测扣除推导（不动点迭代，保证多批依赖可级联） ----
    derived: dict[int, dict[str, Any]] = {}

    def _clean_negatives() -> set[int]:
        """有有效阴性支持、且无任何阳性（直接/推导）与冲突的点。

        待复核点的阴性不得参与推导；推导阳性点也不回供阴性。
        """
        out = set()
        for p in points:
            pid = p["id"]
            if not neg_support[pid]:
                continue
            if direct_pos[pid] or pid in derived:
                continue
            out.add(pid)
        return out

    composite_pos = [b for b in effective.values() if b["result"] == "positive" and len(b["sample_ids"]) > 1]
    while True:
        clean = _clean_negatives()
        changed = False
        for b in composite_pos:
            member_points = set(b["point_ids"])
            already = {pid for pid in member_points if pid in derived or direct_pos[pid]}
            remaining = member_points - clean - already
            if len(remaining) == 1:
                pid = next(iter(remaining))
                if pid not in derived:
                    # 依赖 = 同批其余各点（阴性扣除点 + 已阳性点），证据随依赖复核
                    derived[pid] = {
                        "batch_id": b["id"],
                        "dependencies": sorted(member_points - {pid}),
                    }
                    changed = True
        if not changed:
            break

    # 最新补采申请（每点取 id 最大者）
    latest_resample: dict[int, dict[str, Any]] = {}
    for r in resamples:
        prev = latest_resample.get(r["point_id"])
        if prev is None or r["id"] > prev["id"]:
            latest_resample[r["point_id"]] = r

    states: list[PointState] = []
    for p in points:
        pid = p["id"]
        cur = current_sample.get(pid)
        rs = latest_resample.get(pid)
        if cur is None:
            state = PointState(
                point_id=pid, point_code=p["code"], point_name=p["name"],
                current_sample_id=None, sample_qualified=False,
                initial_aliquots=0, used_aliquots=0, available_aliquots=0,
                verdict=UNAVAILABLE, needs_review=True,
                resample_id=rs["id"] if rs else None,
                resample_status=rs["status"] if rs else None,
            )
            states.append(state)
            continue

        available = cur["initial_aliquots"] - cur["used_aliquots"]
        chain_ok = cur["qualified"] == 1
        has_neg = bool(neg_support[pid])
        has_direct = bool(direct_pos[pid])
        has_derived = pid in derived

        if not chain_ok:
            verdict = UNAVAILABLE
            needs_review = True
        elif has_direct and has_neg:
            verdict = CONFLICT          # 待复核，且其阴性不参与推导
            needs_review = True
        elif has_direct:
            verdict = POSITIVE
            needs_review = False
        elif has_derived:
            verdict = DERIVED_POSITIVE  # 证据随依赖复核
            needs_review = True
        elif has_neg:
            verdict = NEGATIVE
            needs_review = False
        else:
            verdict = UNKNOWN
            needs_review = available == 0

        state = PointState(
            point_id=pid, point_code=p["code"], point_name=p["name"],
            current_sample_id=cur["id"], sample_qualified=chain_ok,
            initial_aliquots=cur["initial_aliquots"],
            used_aliquots=cur["used_aliquots"],
            available_aliquots=available,
            verdict=verdict, needs_review=needs_review,
            direct_positive_batches=sorted(direct_pos[pid]),
            negative_support_batches=sorted(neg_support[pid]),
            derived_from_batch=derived[pid]["batch_id"] if has_derived else None,
            derived_dependencies=derived[pid]["dependencies"] if has_derived else [],
            resample_id=rs["id"] if rs else None,
            resample_status=rs["status"] if rs else None,
            exhausted=bool(available <= 0 and verdict in RESAMPLE_VERDICTS),
        )
        states.append(state)

    verdicts = {s.verdict for s in states}
    if verdicts & POSITIVE_VERDICTS:
        reach_verdict = EXCEEDED
    elif points and verdicts <= NEGATIVE_VERDICTS:  # 所有指定点均为有效阴性
        reach_verdict = COMPLIANT
    else:
        reach_verdict = PENDING

    return {
        "reach_verdict": reach_verdict,
        "points": [s.to_dict() for s in states],
        "effective_batches": sorted(effective.keys()),
        "void_batches": sorted(
            b["id"] for b in rows["batches"]
            if b["id"] not in effective and b["status"] == "completed"
        ),
    }
