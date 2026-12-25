"""Pydantic request and response schemas for rider endpoints (M3 and M4)."""

from pydantic import BaseModel

from app.schemas.eval import LatLng


class RiderLocationIn(LatLng):
    pass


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
    assignment_reason: str
