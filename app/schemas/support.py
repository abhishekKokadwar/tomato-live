"""Pydantic request and response schemas for AI support endpoints (M7)."""

from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field, field_validator


class SupportAskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=500)
    order_id: UUID | None = None

    @field_validator("question")
    @classmethod
    def strip_question(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("question must not be blank")
        return cleaned


class ToolCallTrace(BaseModel):
    tool: str
    result: dict[str, Any]


class SupportAskResponse(BaseModel):
    order_id: str
    status: str
    delay_reason: str
    is_delayed: bool
    answer: str
    eta_seconds: int | None
    tool_calls: list[ToolCallTrace]
    llm_tools_used: list[str]
    grounded_by: str


class OpsOrderDelayItem(BaseModel):
    order_id: str
    status: str
    delay_reason: str
    is_delayed: bool
    age_minutes: float
    expired_offers: int
    slowest_stage: str
    eta_seconds: int | None


class OpsDelaysResponse(BaseModel):
    counts_by_reason: dict[str, int]
    orders: list[OpsOrderDelayItem]
