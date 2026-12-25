from typing import Literal
from uuid import UUID

from pydantic import BaseModel, EmailStr, Field, field_validator, model_validator

from app.schemas.eval import MAX_LAT

PublicRole = Literal["customer", "restaurant", "rider"]


class RegisterRequest(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    email: EmailStr
    password: str = Field(min_length=8, max_length=128)
    role: PublicRole
    capacity: int = Field(default=1, ge=1, le=10)
    lat: float | None = Field(default=None, ge=-MAX_LAT, le=MAX_LAT)
    lng: float | None = Field(default=None, ge=-180, le=180)

    @field_validator("email")
    @classmethod
    def normalize_email(cls, value: EmailStr) -> str:
        return str(value).strip().lower()

    @field_validator("name")
    @classmethod
    def strip_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned or "\x00" in cleaned:
            raise ValueError("name must not be blank")
        return cleaned

    @model_validator(mode="after")
    def validate_coordinates_pair(self) -> "RegisterRequest":
        if (self.lat is None) != (self.lng is None):
            raise ValueError("lat and lng must be provided together")
        return self


class LoginRequest(BaseModel):
    email: EmailStr
    password: str = Field(min_length=1, max_length=128)

    @field_validator("email")
    @classmethod
    def normalize_email(cls, value: EmailStr) -> str:
        return str(value).strip().lower()


class ActorOut(BaseModel):
    id: UUID
    role: str
    name: str
    email: str | None
    capacity: int
    active_load: int


class AuthResponse(BaseModel):
    token: str
    token_type: str = "bearer"
    actor: ActorOut
