"""FastAPI 请求/响应侧的 Pydantic 模型。"""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field, field_validator

TestResult = Literal["negative", "positive", "invalid"]
TestKind = Literal["individual", "composite", "recheck"]
SampleStatus = Literal["applied", "received"]


class ReachIn(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=128)


class RoundIn(BaseModel):
    seq: int = Field(gt=0)


class PointIn(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=128)


class SampleIn(BaseModel):
    aliquots: int = Field(gt=0, description="等量分装的有限份数")


class BatchIn(BaseModel):
    kind: TestKind = "composite"
    sample_ids: list[int] = Field(min_length=1, description="本批冻结的样本（个测仅 1 个，混样 2~4 个）")
    note: str | None = None

    @field_validator("sample_ids")
    @classmethod
    def _validate_sample_ids(cls, v: list[int]) -> list[int]:
        if len(v) > 4:
            raise ValueError("同一批混样最多四份")
        if len(set(v)) != len(v):
            raise ValueError("同一采样点在同一批中只占一份（样本不得重复）")
        return v


class ResultIn(BaseModel):
    result: TestResult
    note: str | None = None


class WithdrawIn(BaseModel):
    reason: str = Field(min_length=1, max_length=512)


class ChainInvalidIn(BaseModel):
    reason: str = Field(min_length=1, max_length=512)


class ResampleIn(BaseModel):
    reason: str = Field(min_length=1, max_length=512)


class ReceiveResampleIn(BaseModel):
    aliquots: int = Field(gt=0, description="新原样的等量分装份数")


class PublishIn(BaseModel):
    note: str | None = None


# ====================================================================
# 应急取水额度分配（全部水量均为非负整数，由各字段 ge=0/gt=0 约束）
# ====================================================================
class PeriodIn(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=128)


class ReachBindingIn(BaseModel):
    reach_id: int
    round_id: int


class EdgeIn(BaseModel):
    from_reach_id: int
    to_reach_id: int
    capacity: int = Field(ge=0)


class SupplyPointIn(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    reach_id: int
    amount: int = Field(ge=0)


class WithdrawalRequestIn(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    target_reach_id: int
    demand: int = Field(ge=0)
    priority: int


class SupplyAdjustIn(BaseModel):
    amount: int = Field(ge=0)


class RequestAdjustIn(BaseModel):
    demand: int | None = Field(default=None, ge=0)
    priority: int | None = None


class DrawIn(BaseModel):
    request_id: int
    amount: int = Field(gt=0)
    allocation_id: int | None = Field(
        default=None, description="可选：指定领取所针对的分配版本；不传则使用当前 active 版本"
    )


# ====================================================================
# 输水费用结算（金额一律为同一最小货币单位的非负整数）
# ====================================================================
class SettlementUnitIn(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=128)


class DepositIn(BaseModel):
    unit_id: int
    amount: int = Field(gt=0, description="追加的已缴存结算资金（最小货币单位）")
    external_ref: str = Field(min_length=1, max_length=128,
                              description="外部入金流水号（与到账确认流水号全局唯一）")
    note: str | None = None


class EdgeRateIn(BaseModel):
    edge_id: int
    payee_unit_id: int
    rate: int = Field(ge=0, description="每单位水量的非负整数费率")


class ChargeImportIn(BaseModel):
    receipt_id: int = Field(description="已有领取回执")
    payer_unit_id: int = Field(description="取水申请的付款单位")
    edge_rates: list[EdgeRateIn] = Field(
        default_factory=list,
        description="回执实际水路经过的每条边的收款单位与费率（须恰好覆盖全部经过边）",
    )


class DisputeIn(BaseModel):
    reason: str = Field(min_length=1, max_length=512)


class ResolveDisputeIn(BaseModel):
    reason: str = Field(min_length=1, max_length=512, description="处理原因")
    new_amount: int | None = Field(default=None, ge=0,
                                   description="改金额（含归零）；不传表示金额不变")
    new_payer_unit_id: int | None = Field(default=None,
                                          description="改为另一组付款单位（须与收款单位同时给出）")
    new_payee_unit_id: int | None = Field(default=None,
                                          description="改为另一组收款单位（须与付款单位同时给出）")


class OrderLineIn(BaseModel):
    charge_id: int
    amount: int = Field(gt=0, description="本指令为该费用承担的金额（允许部分金额）")


class RemittanceOrderIn(BaseModel):
    payer_unit_id: int
    payee_unit_id: int
    lines: list[OrderLineIn] = Field(min_length=1)
    note: str | None = None


class ConfirmReceivedIn(BaseModel):
    external_ref: str = Field(min_length=1, max_length=128,
                              description="外部到账流水号（与入金流水号全局唯一）")


class ConfirmUnpaidIn(BaseModel):
    note: str | None = None


# ====================================================================
# 装桶批次与召回（桶数一律为非负整数，由各字段 gt=0/ge=0 约束）
# ====================================================================
class PackingPlanIn(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=128)
    litres_per_bucket: int = Field(gt=0, description="本计划统一的每桶水量")


class WarehouseIn(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=128)


class ShelterIn(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=128)


class IntakeIn(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    receipt_id: int = Field(description="已有的实际领水回执")
    warehouse_id: int = Field(description="入库仓")
    buckets: int = Field(gt=0)


class TransferRegisterIn(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    from_warehouse_id: int
    to_warehouse_id: int
    buckets: int = Field(gt=0)


class DeliveryRegisterIn(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    warehouse_id: int = Field(description="发出仓")
    shelter_id: int
    buckets: int = Field(gt=0)


class RecallIn(BaseModel):
    batch_id: int
    reason: str = Field(min_length=1, max_length=512)


class CountLineIn(BaseModel):
    warehouse_id: int
    batch_id: int
    buckets: int = Field(ge=0)


class InventoryCountIn(BaseModel):
    after_event_id: int = Field(description="盘点锚定在其后的那笔记账（plan_events.id）")
    counted_at: str = Field(min_length=1, max_length=64,
                            description="盘点时间（业务时间，可晚于后续记账录入）")
    lines: list[CountLineIn] = Field(
        min_length=1,
        description="盘点覆盖的各仓、各装桶批次桶数（含 0；未列出的批次视为 0）",
    )


class NoticeConfirmIn(BaseModel):
    note: str | None = None
