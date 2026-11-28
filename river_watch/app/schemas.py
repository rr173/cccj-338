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
