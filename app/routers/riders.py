"""Rider endpoints (M3 and M4): GPS location pings, active offers, and accept."""

from datetime import UTC, datetime
from uuid import UUID

from fastapi import APIRouter, Depends, status
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.core.rate_limit import limit_by_actor
from app.core.security import ActorContext, ActorRole, require_roles
from app.infra.db import get_db
from app.infra.redis_client import get_redis
from app.models.actor import Actor
from app.models.dispatch import DispatchOffer, OfferStatus
from app.models.order import Order
from app.schemas.riders import (
    AcceptOfferOut,
    RiderLocationIn,
    RiderLocationOut,
    RiderOffersOut,
    RiderOfferSummary,
)
from app.services.dispatch import accept_offer
from app.services.location_store import get_rider_location, update_rider_location
from app.services.tracking import (
    build_tracking_payload,
    publish_order_event,
    publish_rider_location_updates,
    sync_active_order_route,
)

router = APIRouter(prefix="/api/riders", tags=["riders"])


def _ensure_rider_access(current: ActorContext, rider_id: UUID) -> None:
    """Allow a rider to access only their own resources (admins can access any)."""
    if current.role == ActorRole.RIDER and current.id != rider_id:
        raise AppError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN",
            message="Riders can only access their own resources",
        )


@router.post(
    "/{rider_id}/location",
    response_model=RiderLocationOut,
    dependencies=[Depends(limit_by_actor("location", "rate_limit_location_per_minute"))],
)
async def post_rider_location(
    rider_id: UUID,
    payload: RiderLocationIn,
    current: ActorContext = Depends(require_roles(ActorRole.RIDER, ActorRole.ADMIN)),
    redis: Redis = Depends(get_redis),
) -> RiderLocationOut:
    """Store a rider's latest GPS coordinates in Redis GEO (pings every ~5 seconds).

    This endpoint intentionally does not touch PostgreSQL so frequent pings stay
    fast and in memory.

    Access rule:
        - A rider can update only their own rider_id.
        - If Rider A sends a valid Rider A token to Rider B's URL, we return
          403 Forbidden (the route exists and the token is valid, but the action
          is not allowed).
    """
    _ensure_rider_access(current, rider_id)

    updated_at = await update_rider_location(
        redis,
        rider_id=rider_id,
        lat=payload.lat,
        lng=payload.lng,
    )

    # Fan out this single GPS ping to every active order this rider carries.
    await publish_rider_location_updates(
        redis,
        rider_id=rider_id,
        lat=payload.lat,
        lng=payload.lng,
        updated_at=updated_at,
    )

    return RiderLocationOut(
        rider_id=str(rider_id),
        lat=payload.lat,
        lng=payload.lng,
        updated_at=updated_at,
        online=True,
    )


@router.get("/{rider_id}/offers", response_model=RiderOffersOut)
async def list_rider_offers(
    rider_id: UUID,
    current: ActorContext = Depends(require_roles(ActorRole.RIDER, ActorRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> RiderOffersOut:
    """Return active, unexpired PENDING offers currently waiting on this rider.

    Filtering by `expires_at > now` prevents showing a stale offer in the tiny
    gap between second 30 and the next background expiry sweep.
    """
    _ensure_rider_access(current, rider_id)

    now = datetime.now(UTC)
    rows = (
        await db.scalars(
            select(DispatchOffer)
            .where(
                DispatchOffer.rider_id == rider_id,
                DispatchOffer.status == OfferStatus.PENDING.value,
                DispatchOffer.expires_at > now,
            )
            .order_by(DispatchOffer.created_at.asc())
        )
    ).all()

    return RiderOffersOut(
        offers=[
            RiderOfferSummary(offer_id=str(offer.id), order_id=str(offer.order_id))
            for offer in rows
        ]
    )


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=AcceptOfferOut)
async def accept_rider_offer(
    rider_id: UUID,
    offer_id: UUID,
    current: ActorContext = Depends(require_roles(ActorRole.RIDER, ActorRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> AcceptOfferOut:
    """Accept an active offer within its 30-second window and assign the order."""
    _ensure_rider_access(current, rider_id)

    offer = await accept_offer(db, rider_id=rider_id, offer_id=offer_id)

    # Sync Redis tracking route cache and notify any watching customer stream.
    order = await db.scalar(select(Order).where(Order.id == offer.order_id))
    if order is not None:
        restaurant = await db.scalar(select(Actor).where(Actor.id == order.restaurant_id))
        rest_lat = restaurant.lat if restaurant else None
        rest_lng = restaurant.lng if restaurant else None
        await sync_active_order_route(
            redis,
            order_id=order.id,
            order_status=order.status,
            rider_id=rider_id,
            restaurant_lat=rest_lat,
            restaurant_lng=rest_lng,
            dropoff_lat=order.dropoff_lat,
            dropoff_lng=order.dropoff_lng,
        )
        rider_loc = await get_rider_location(redis, rider_id)
        payload = build_tracking_payload(
            order_id=order.id,
            order_status=order.status,
            rider_id=rider_id,
            rider_lat=rider_loc.lat if rider_loc else None,
            rider_lng=rider_loc.lng if rider_loc else None,
            restaurant_lat=rest_lat,
            restaurant_lng=rest_lng,
            dropoff_lat=order.dropoff_lat,
            dropoff_lng=order.dropoff_lng,
        )
        await publish_order_event(redis, order.id, "status", payload)

    return AcceptOfferOut(
        offer_id=str(offer.id),
        order_id=str(offer.order_id),
        rider_id=str(offer.rider_id),
        status=offer.status,
        assignment_reason=offer.assignment_reason,
    )
