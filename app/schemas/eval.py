from pydantic import BaseModel, Field


class LatLng(BaseModel):
    lat: float = Field(ge=-90, le=90)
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
