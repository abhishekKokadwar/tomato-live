"""Pydantic request and response schemas for rider endpoints (M3 and M4)."""

from pydantic import BaseModel, Field


class RiderLocationIn(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class RiderLocationOut(BaseModel):
    rider_id: str
    lat: float
    lng: float
    updated_at: float
    online: bool


class RiderOfferSummary(BaseModel):
    offer_id: str
    order_id: str


class RiderOffersOut(BaseModel):
    offers: list[RiderOfferSummary]


class AcceptOfferOut(BaseModel):
    offer_id: str
    order_id: str
    rider_id: str
    status: str
