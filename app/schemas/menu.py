from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator

from app.schemas.orders import ItemName


class MenuItemIn(BaseModel):
    name: ItemName
    price: Decimal = Field(gt=0, max_digits=10, decimal_places=2)
    available: bool = True


class MenuIn(BaseModel):
    items: list[MenuItemIn] = Field(min_length=1, max_length=200)

    @field_validator("items")
    @classmethod
    def names_are_unique(cls, items: list[MenuItemIn]) -> list[MenuItemIn]:
        if len({item.name for item in items}) != len(items):
            raise ValueError("item names must be unique")
        return items


class MenuItemOut(BaseModel):
    id: UUID
    name: str
    price: float
    available: bool


class MenuOut(BaseModel):
    restaurant_id: UUID
    items: list[MenuItemOut]
