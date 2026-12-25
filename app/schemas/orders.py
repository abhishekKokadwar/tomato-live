from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import AliasChoices, BaseModel, Field, field_validator

from app.models.order import OrderStatus, PaymentStatus
from app.schemas.eval import LatLng


class OrderItemIn(BaseModel):
    # The brief does not fix the item shape, so the common spellings are accepted too.
    name: str = Field(min_length=1, max_length=120)
    qty: int = Field(ge=1, le=100, validation_alias=AliasChoices("qty", "quantity"))
    unit_price: Decimal = Field(
        gt=0,
        max_digits=10,
        decimal_places=2,
        validation_alias=AliasChoices("unit_price", "price"),
    )

    @field_validator("name")
    @classmethod
    def strip_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned or "\x00" in cleaned:
            raise ValueError("item name must not be blank")
        return cleaned


class CreateOrderRequest(BaseModel):
    restaurant_id: UUID
    items: list[OrderItemIn] = Field(min_length=1, max_length=100)
    dropoff: LatLng | None = None


class OrderStatusUpdateRequest(BaseModel):
    status: OrderStatus


class OrderItemOut(BaseModel):
    name: str
    qty: int
    unit_price: float


class OrderOut(BaseModel):
    id: str
    customer_id: str
    restaurant_id: str
    rider_id: str | None
    status: OrderStatus
    payment_status: PaymentStatus
    total: float
    items: list[OrderItemOut]
    dropoff_lat: float
    dropoff_lng: float
    created_at: datetime
    updated_at: datetime
