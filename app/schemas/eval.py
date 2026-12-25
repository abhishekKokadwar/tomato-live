from pydantic import BaseModel, Field

# Redis GEO (Web Mercator) rejects latitudes beyond this. Accepting 90 would make
# GEOSEARCH fail for that restaurant's order and jam the dispatch queue behind it.
MAX_LAT = 85.05112878


class LatLng(BaseModel):
    lat: float = Field(ge=-MAX_LAT, le=MAX_LAT)
    lng: float = Field(ge=-180, le=180)


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=1000)
    restaurants: int = Field(default=0, ge=0, le=500)
    customers: int = Field(default=0, ge=0, le=1000)
    near: LatLng
    rider_capacity: int = Field(default=2, ge=1, le=10)


class EvalRiderOut(BaseModel):
    id: str
    token: str
    capacity: int


class EvalActorOut(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderOut]
    restaurants: list[EvalActorOut]
    customers: list[EvalActorOut]
