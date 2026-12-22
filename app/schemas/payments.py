from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, Field


class PaymentWebhookData(BaseModel):
    order_id: UUID
    amount: Decimal = Field(ge=0)


class PaymentWebhookPayload(BaseModel):
    id: str = Field(min_length=1, max_length=128)
    type: str = Field(min_length=1, max_length=64)
    data: PaymentWebhookData


class PaymentWebhookResponse(BaseModel):
    status: str
    event_id: str
    order_id: str
    payment_status: str
