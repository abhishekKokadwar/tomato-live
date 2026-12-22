"""Async dispatch engine backed by PostgreSQL locks and Redis GEO (M4).

How dispatch works end to end:
1. When an order moves to READY, enqueue_dispatch_job() adds a row to
   `dispatch_jobs` in the SAME database transaction. No dual-write gap.
2. The dispatch worker polls `dispatch_jobs` using `FOR UPDATE SKIP LOCKED`,
   so running multiple workers in parallel never grabs the same job twice.
3. For each ready order, the worker finds the nearest online riders in Redis GEO,
   then locks the candidate rider row in Postgres, checks `active_load < capacity`,
   reserves 1 slot (`active_load += 1`), and creates a 30-second PENDING offer.
4. If the rider accepts within 30 seconds, the order gets `rider_id` and the job
   is marked DONE.
5. If 30 seconds pass without accept (or the rider taps accept at second 31),
   the offer is marked EXPIRED, the reserved slot is released (`active_load -= 1`),
   and the job goes back to PENDING so the next nearest rider gets offered.

Global lock order (prevents deadlocks across worker and HTTP requests):
    dispatch_jobs -> orders -> actors -> dispatch_offers
Every function in this module and in orders.py follows this exact order.
"""

from datetime import UTC, datetime, timedelta
from uuid import UUID

from fastapi import status
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.core.errors import AppError
from app.models.actor import Actor
from app.models.dispatch import DispatchJob, DispatchJobStatus, DispatchOffer, OfferStatus
from app.models.order import Order, OrderStatus
from app.services.location_store import find_nearest_online_riders


def _release_one_slot(rider: Actor | None) -> None:
    """Safely give one capacity slot back to a rider (never drops below 0)."""
    if rider is not None and rider.active_load > 0:
        rider.active_load -= 1


async def enqueue_dispatch_job(
    db: AsyncSession,
    order_id: UUID,
    *,
    now: datetime | None = None,
) -> DispatchJob:
    """Insert a durable dispatch job inside the caller's open transaction.

    Because this shares the transaction that sets order.status = READY, either
    both commit together or both roll back together.
    """
    current = datetime.now(UTC) if now is None else now
    job = DispatchJob(
        order_id=order_id,
        status=DispatchJobStatus.PENDING.value,
        attempts=0,
        next_run_at=current,
        created_at=current,
        updated_at=current,
    )
    db.add(job)
    return job


async def handle_order_terminal_transition(
    db: AsyncSession,
    *,
    order: Order,
    job: DispatchJob | None,
    new_status: OrderStatus,
    now: datetime | None = None,
) -> None:
    """Clean up dispatch state and free rider capacity on CANCELLED or DELIVERED.

    Caller must already hold locks on `job` (if present) and `order`, following
    the global lock order: dispatch_jobs -> orders -> actors -> dispatch_offers.

    Examples:
        - Order cancelled while an offer is PENDING: cancel the offer, free the
          reserved slot on that rider, and mark the job CANCELLED.
        - Order cancelled after rider accepted (before pickup): free the rider's
          slot and clear rider_id? We keep rider_id for audit history and only
          decrement active_load.
        - Order delivered (PICKED_UP -> DELIVERED): free the rider's slot so
          they can take new orders.
    """
    current = datetime.now(UTC) if now is None else now

    if new_status == OrderStatus.DELIVERED:
        if order.rider_id is not None:
            rider = await db.scalar(
                select(Actor).where(Actor.id == order.rider_id).with_for_update()
            )
            _release_one_slot(rider)
        if job is not None and job.status != DispatchJobStatus.DONE.value:
            job.status = DispatchJobStatus.DONE.value
            job.updated_at = current
        return

    if new_status != OrderStatus.CANCELLED:
        return

    if job is not None and job.status in (
        DispatchJobStatus.PENDING.value,
        DispatchJobStatus.WAITING_OFFER.value,
    ):
        job.status = DispatchJobStatus.CANCELLED.value
        job.updated_at = current

    # Case 1: a rider already accepted the order and holds 1 slot.
    if order.rider_id is not None:
        rider = await db.scalar(
            select(Actor).where(Actor.id == order.rider_id).with_for_update()
        )
        _release_one_slot(rider)
        return

    # Case 2: no rider accepted yet, but a PENDING offer may be holding 1 slot.
    offer_preview = await db.scalar(
        select(DispatchOffer).where(
            DispatchOffer.order_id == order.id,
            DispatchOffer.status == OfferStatus.PENDING.value,
        )
    )
    if offer_preview is not None:
        rider = await db.scalar(
            select(Actor).where(Actor.id == offer_preview.rider_id).with_for_update()
        )
        offer = await db.scalar(
            select(DispatchOffer).where(DispatchOffer.id == offer_preview.id).with_for_update()
        )
        if offer is not None and offer.status == OfferStatus.PENDING.value:
            offer.status = OfferStatus.CANCELLED.value
            offer.responded_at = current
            _release_one_slot(rider)


async def expire_one_overdue_offer(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    now: datetime | None = None,
) -> bool:
    """Expire one WAITING_OFFER job whose 30-second offer deadline has passed.

    Returns True if a job was processed, or False when no expired offers remain.
    Processing one job per short transaction keeps database locks brief and lets
    multiple workers split the backlog with SKIP LOCKED.
    """
    current = datetime.now(UTC) if now is None else now

    async with session_factory() as db:
        # Step 1: Claim one overdue job without blocking other workers.
        job = await db.scalar(
            select(DispatchJob)
            .where(
                DispatchJob.status == DispatchJobStatus.WAITING_OFFER.value,
                DispatchJob.next_run_at <= current,
            )
            .order_by(DispatchJob.next_run_at.asc())
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        if job is None:
            return False

        # Step 2: Lock order, then check if an offer is still PENDING.
        order = await db.scalar(
            select(Order).where(Order.id == job.order_id).with_for_update()
        )
        if order is None or order.status != OrderStatus.READY.value or order.rider_id is not None:
            job.status = DispatchJobStatus.DONE.value
            job.updated_at = current
            await db.commit()
            return True

        offer_preview = await db.scalar(
            select(DispatchOffer).where(
                DispatchOffer.order_id == order.id,
                DispatchOffer.status == OfferStatus.PENDING.value,
            )
        )
        if offer_preview is not None:
            # Lock order: actors before dispatch_offers.
            rider = await db.scalar(
                select(Actor).where(Actor.id == offer_preview.rider_id).with_for_update()
            )
            offer = await db.scalar(
                select(DispatchOffer).where(DispatchOffer.id == offer_preview.id).with_for_update()
            )
            if offer is not None and offer.status == OfferStatus.PENDING.value:
                if offer.expires_at > current:
                    # Not actually expired yet; sync job timer to match offer.expires_at.
                    job.next_run_at = offer.expires_at
                    job.updated_at = current
                    await db.commit()
                    return True

                offer.status = OfferStatus.EXPIRED.value
                offer.responded_at = current
                _release_one_slot(rider)

        # Step 3: Put the job back in the queue so the next closest rider gets offered.
        job.status = DispatchJobStatus.PENDING.value
        job.next_run_at = current
        job.updated_at = current
        await db.commit()
        return True


async def dispatch_one_pending_job(
    session_factory: async_sessionmaker[AsyncSession],
    redis: Redis,
    *,
    now: datetime | None = None,
    radius_km: float | None = None,
    offer_timeout_seconds: int | None = None,
    retry_delay_seconds: float | None = None,
    offline_seconds: int | None = None,
) -> bool:
    """Claim one PENDING dispatch job and send a 30s offer to the nearest free rider.

    Returns True if a job was claimed (whether an offer was created or rescheduled),
    or False when the queue is currently empty.
    """
    current = datetime.now(UTC) if now is None else now
    search_radius = settings.dispatch_search_radius_km if radius_km is None else radius_km
    timeout_s = settings.offer_timeout_seconds if offer_timeout_seconds is None else offer_timeout_seconds
    retry_s = settings.dispatch_retry_delay_seconds if retry_delay_seconds is None else retry_delay_seconds
    stale_s = settings.rider_offline_seconds if offline_seconds is None else offline_seconds

    async with session_factory() as db:
        # Step 1: Grab the oldest ready job that no other worker has locked (FIFO).
        job = await db.scalar(
            select(DispatchJob)
            .where(
                DispatchJob.status == DispatchJobStatus.PENDING.value,
                DispatchJob.next_run_at <= current,
            )
            .order_by(DispatchJob.created_at.asc(), DispatchJob.next_run_at.asc())
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        if job is None:
            return False

        # Step 2: Lock the order row and verify it still needs a rider.
        order = await db.scalar(
            select(Order).where(Order.id == job.order_id).with_for_update()
        )
        if order is None or order.status != OrderStatus.READY.value:
            job.status = DispatchJobStatus.CANCELLED.value
            job.updated_at = current
            await db.commit()
            return True
        if order.rider_id is not None:
            job.status = DispatchJobStatus.DONE.value
            job.updated_at = current
            await db.commit()
            return True

        # Look up the restaurant's coordinates (fallback to dropoff if missing).
        restaurant = await db.scalar(select(Actor).where(Actor.id == order.restaurant_id))
        pickup_lat = restaurant.lat if (restaurant and restaurant.lat is not None) else order.dropoff_lat
        pickup_lng = restaurant.lng if (restaurant and restaurant.lng is not None) else order.dropoff_lng

        # Step 3: Ask Redis GEO for the closest online riders within the radius.
        candidates = await find_nearest_online_riders(
            redis,
            lat=pickup_lat,
            lng=pickup_lng,
            radius_km=search_radius,
            limit=50,
            offline_seconds=stale_s,
            now_ts=current.timestamp(),
        )

        # Skip riders who already received an offer for this order so timeouts move
        # on to the next closest rider instead of looping on the same rider forever.
        tried_ids = set(
            (
                await db.scalars(
                    select(DispatchOffer.rider_id).where(DispatchOffer.order_id == order.id)
                )
            ).all()
        )
        unseen_candidates = [c for c in candidates if c.rider_id not in tried_ids]
        ordered_candidates = unseen_candidates if unseen_candidates else candidates

        # Step 4: Try each candidate closest-first; lock the rider row in Postgres
        # before trusting capacity because Redis only knows location, not load.
        chosen_rider: Actor | None = None
        for candidate in ordered_candidates:
            rider = await db.scalar(
                select(Actor)
                .where(Actor.id == candidate.rider_id, Actor.role == "rider")
                .with_for_update(skip_locked=True)
            )
            if rider is not None and rider.active_load < rider.capacity:
                chosen_rider = rider
                break

        if chosen_rider is None:
            # No free rider right now. Retry soon instead of dropping the job.
            job.next_run_at = current + timedelta(seconds=retry_s)
            job.updated_at = current
            await db.commit()
            return True

        # Step 5: Reserve 1 slot, create the 30s offer, and wait in ONE transaction.
        # If the worker crashes before commit, Postgres rolls back all three writes.
        expires_at = current + timedelta(seconds=timeout_s)
        chosen_rider.active_load += 1
        db.add(
            DispatchOffer(
                order_id=order.id,
                rider_id=chosen_rider.id,
                status=OfferStatus.PENDING.value,
                expires_at=expires_at,
                created_at=current,
            )
        )
        job.status = DispatchJobStatus.WAITING_OFFER.value
        job.attempts += 1
        job.next_run_at = expires_at
        job.updated_at = current
        await db.commit()
        return True


async def run_dispatch_tick(
    session_factory: async_sessionmaker[AsyncSession],
    redis: Redis,
    *,
    now: datetime | None = None,
    max_items: int = 50,
    radius_km: float | None = None,
    offer_timeout_seconds: int | None = None,
    retry_delay_seconds: float | None = None,
    offline_seconds: int | None = None,
) -> tuple[int, int]:
    """Expire overdue offers first, then dispatch pending jobs.

    Returns (expired_count, dispatched_count).
    """
    expired = 0
    while expired < max_items and await expire_one_overdue_offer(session_factory, now=now):
        expired += 1

    dispatched = 0
    while dispatched < max_items and await dispatch_one_pending_job(
        session_factory,
        redis,
        now=now,
        radius_km=radius_km,
        offer_timeout_seconds=offer_timeout_seconds,
        retry_delay_seconds=retry_delay_seconds,
        offline_seconds=offline_seconds,
    ):
        dispatched += 1

    return expired, dispatched


async def accept_offer(
    db: AsyncSession,
    *,
    rider_id: UUID,
    offer_id: UUID,
    now: datetime | None = None,
) -> DispatchOffer:
    """Accept a PENDING offer before its 30-second deadline expires.

    What happens if the rider taps accept at second 31 (even before the background
    sweep runs):
        We check `now > offer.expires_at` right inside this transaction, mark the
        offer EXPIRED, release the reserved capacity slot, move the job back to
        PENDING, commit those cleanup changes, and return 409 OFFER_EXPIRED.

    Raises:
        AppError(404): Offer does not exist.
        AppError(403): Offer belongs to a different rider.
        AppError(409): Offer already expired, cancelled, already accepted, or order
            is no longer READY / unassigned.
    """
    current = datetime.now(UTC) if now is None else now

    # Read IDs without locking so we can acquire locks in the exact global order.
    preview = await db.scalar(select(DispatchOffer).where(DispatchOffer.id == offer_id))
    if preview is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="OFFER_NOT_FOUND",
            message="Offer not found",
        )
    if preview.rider_id != rider_id:
        raise AppError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN",
            message="Offer belongs to another rider",
        )

    # Lock order: dispatch_jobs -> orders -> actors -> dispatch_offers.
    job = await db.scalar(
        select(DispatchJob).where(DispatchJob.order_id == preview.order_id).with_for_update()
    )
    order = await db.scalar(
        select(Order).where(Order.id == preview.order_id).with_for_update()
    )
    rider = await db.scalar(
        select(Actor).where(Actor.id == rider_id).with_for_update()
    )
    offer = await db.scalar(
        select(DispatchOffer).where(DispatchOffer.id == offer_id).with_for_update()
    )

    if offer is None or order is None or rider is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="OFFER_NOT_FOUND",
            message="Offer not found",
        )

    if offer.status != OfferStatus.PENDING.value:
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="OFFER_NOT_ACTIVE",
            message=f"Offer is already {offer.status}",
        )

    if current > offer.expires_at:
        # Clean up the expired offer immediately so the slot is not stuck waiting.
        offer.status = OfferStatus.EXPIRED.value
        offer.responded_at = current
        _release_one_slot(rider)
        if job is not None and job.status == DispatchJobStatus.WAITING_OFFER.value:
            job.status = DispatchJobStatus.PENDING.value
            job.next_run_at = current
            job.updated_at = current
        await db.commit()
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="OFFER_EXPIRED",
            message="Offer expired after 30 seconds",
        )

    if order.status != OrderStatus.READY.value or order.rider_id is not None:
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="ORDER_ALREADY_ASSIGNED",
            message="Order is no longer available for assignment",
        )

    # Rider already holds +1 reserved slot from when this offer was created,
    # so we assign the order without incrementing active_load a second time.
    offer.status = OfferStatus.ACCEPTED.value
    offer.responded_at = current
    order.rider_id = rider.id
    order.updated_at = current
    if job is not None:
        job.status = DispatchJobStatus.DONE.value
        job.updated_at = current

    await db.commit()
    await db.refresh(offer)
    return offer
