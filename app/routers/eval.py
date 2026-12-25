import uuid

from fastapi import APIRouter, Depends, status
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.errors import AppError
from app.core.security import ActorRole, create_access_token
from app.infra.db import get_db
from app.infra.redis_client import get_redis
from app.models.actor import Actor
from app.schemas.eval import (
    MAX_LAT,
    EvalActorOut,
    EvalActorsRequest,
    EvalActorsResponse,
    EvalRiderOut,
)
from app.services.location_store import seed_rider_locations

router = APIRouter(prefix="/api/eval", tags=["eval"])


def _offset_coord(base: float, index: int, step: float = 0.0005) -> float:
    ring = (index % 5) - 2
    return max(-MAX_LAT, min(MAX_LAT, base + ring * step))


def _offset_lng(base: float, index: int, step: float = 0.0005) -> float:
    ring = ((index // 5) % 5) - 2
    return max(-180.0, min(180.0, base + ring * step))


@router.post("/actors", response_model=EvalActorsResponse)
async def create_eval_actors(
    payload: EvalActorsRequest,
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> EvalActorsResponse:
    if not settings.enable_eval_hooks:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="NOT_FOUND",
            message="Not found",
        )

    riders: list[Actor] = []
    restaurants: list[Actor] = []
    customers: list[Actor] = []

    for i in range(payload.riders):
        riders.append(
            Actor(
                id=uuid.uuid4(),
                role=ActorRole.RIDER.value,
                name=f"eval-rider-{i + 1}",
                capacity=payload.rider_capacity,
                active_load=0,
                lat=_offset_coord(payload.near.lat, i),
                lng=_offset_lng(payload.near.lng, i),
            )
        )

    for i in range(payload.restaurants):
        restaurants.append(
            Actor(
                id=uuid.uuid4(),
                role=ActorRole.RESTAURANT.value,
                name=f"eval-restaurant-{i + 1}",
                capacity=1,
                active_load=0,
                lat=_offset_coord(payload.near.lat, i),
                lng=_offset_lng(payload.near.lng, i),
            )
        )

    for i in range(payload.customers):
        customers.append(
            Actor(
                id=uuid.uuid4(),
                role=ActorRole.CUSTOMER.value,
                name=f"eval-customer-{i + 1}",
                capacity=1,
                active_load=0,
                lat=_offset_coord(payload.near.lat, i),
                lng=_offset_lng(payload.near.lng, i),
            )
        )

    db.add_all([*riders, *restaurants, *customers])
    await db.commit()

    # Seed eval riders into Redis GEO with a fresh timestamp so they are immediately
    # discoverable for dispatch. Any later ping overwrites their coordinates cleanly.
    await seed_rider_locations(
        redis,
        [
            (rider.id, rider.lat, rider.lng)
            for rider in riders
            if rider.lat is not None and rider.lng is not None
        ],
    )

    return EvalActorsResponse(
        riders=[
            EvalRiderOut(
                id=str(rider.id),
                token=create_access_token(rider.id, ActorRole.RIDER),
                capacity=rider.capacity,
            )
            for rider in riders
        ],
        restaurants=[
            EvalActorOut(
                id=str(restaurant.id),
                token=create_access_token(restaurant.id, ActorRole.RESTAURANT),
            )
            for restaurant in restaurants
        ],
        customers=[
            EvalActorOut(
                id=str(customer.id),
                token=create_access_token(customer.id, ActorRole.CUSTOMER),
            )
            for customer in customers
        ],
    )
