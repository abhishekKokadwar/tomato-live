from datetime import datetime
from decimal import Decimal
from typing import Annotated
from uuid import UUID

from pydantic import AfterValidator, AliasChoices, BaseModel, Field, model_validator

from app.models.order import OrderStatus, PaymentStatus
from app.schemas.eval import LatLng


def _clean_name(value: str) -> str:
    cleaned = value.strip()
    if not cleaned or "\x00" in cleaned:
        raise ValueError("item name must not be blank")
    return cleaned


ItemName = Annotated[str, Field(min_length=1, max_length=120), AfterValidator(_clean_name)]


class OrderItemIn(BaseModel):
    """Name an item by `menu_item_id` or `name`. The price comes from the restaurant's menu.

    `unit_price` is what the customer was shown: if it no longer matches the menu, the
    order is rejected rather than charged differently.
    """

    # The brief does not fix the item shape, so the common spellings are accepted too.
    menu_item_id: UUID | None = None
    name: ItemName | None = None
    qty: int = Field(ge=1, le=100, validation_alias=AliasChoices("qty", "quantity"))
    unit_price: Decimal | None = Field(
        default=None,
        gt=0,
        max_digits=10,
        decimal_places=2,
        validation_alias=AliasChoices("unit_price", "price"),
    )

    @model_validator(mode="after")
    def needs_id_or_name(self) -> "OrderItemIn":
        if self.menu_item_id is None and self.name is None:
            raise ValueError("each item needs menu_item_id or name")
        return self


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
