"""Unit and live Postgres+Redis tests for M4 (async dispatch, timeouts, concurrency)."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import settings
from app.core.security import ActorRole, create_access_token
from app.infra.db import get_db
from app.infra.redis_client import create_redis_client
from app.main import app, lifespan
from app.models.actor import Actor
from app.models.dispatch import DispatchJob, DispatchJobStatus, DispatchOffer, OfferStatus
from app.models.order import Order, OrderStatus, PaymentStatus
from app.services.dispatch import accept_offer, enqueue_dispatch_job, run_dispatch_tick
from app.services.location_store import remove_rider_locations, update_rider_location


async def test_offers_endpoint_blocks_cross_rider_and_wrong_role_unit() -> None:
    """Unit test: 401 without token, 403 for wrong role or another rider's offers."""
    rider_a = uuid.uuid4()
    rider_b = uuid.uuid4()
    customer_id = uuid.uuid4()
    token_a = create_access_token(rider_a, ActorRole.RIDER)
    token_customer = create_access_token(customer_id, ActorRole.CUSTOMER)

    async def _unused_db():
        yield None

    app.dependency_overrides[get_db] = _unused_db
    try:
        async with lifespan(app):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                missing = await client.get(f"/api/riders/{rider_a}/offers")
                other_rider = await client.get(
                    f"/api/riders/{rider_b}/offers",
                    headers={"Authorization": f"Bearer {token_a}"},
                )
                customer_call = await client.get(
                    f"/api/riders/{rider_a}/offers",
                    headers={"Authorization": f"Bearer {token_customer}"},
                )
    finally:
        app.dependency_overrides.clear()

    assert missing.status_code == 401
    assert other_rider.status_code == 403
    assert customer_call.status_code == 403


@pytest.fixture
async def live_env():
    """Provide isolated Postgres session factory + Redis client and clean up test rows."""
    test_engine = create_async_engine(settings.database_url, poolclass=NullPool)
    session_factory = async_sessionmaker(
        bind=test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    redis = create_redis_client()
    actor_ids: list[uuid.UUID] = []
    order_ids: list[uuid.UUID] = []
    rider_redis_ids: list[str] = []

    async def override_get_db():
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_db] = override_get_db
    try:
        yield session_factory, redis, actor_ids, order_ids, rider_redis_ids
    finally:
        app.dependency_overrides.clear()
        if rider_redis_ids:
            await remove_rider_locations(redis, rider_redis_ids)
        async with session_factory() as cleanup:
            if order_ids:
                await cleanup.execute(
                    delete(DispatchOffer).where(DispatchOffer.order_id.in_(order_ids))
                )
                await cleanup.execute(
                    delete(DispatchJob).where(DispatchJob.order_id.in_(order_ids))
                )
                await cleanup.execute(delete(Order).where(Order.id.in_(order_ids)))
            if actor_ids:
                await cleanup.execute(delete(Actor).where(Actor.id.in_(actor_ids)))
            await cleanup.commit()
        await redis.aclose()
        await test_engine.dispose()


async def _make_order(session, customer_id, restaurant_id, lat=0.2, lng=0.2, status_val="ACCEPTED"):
    order = Order(
        id=uuid.uuid4(),
        customer_id=customer_id,
        restaurant_id=restaurant_id,
        status=status_val,
        payment_status=PaymentStatus.SUCCEEDED.value,
        total=Decimal("300.00"),
        items=[{"name": "Biryani", "qty": 1, "unit_price": "300.00"}],
        dropoff_lat=lat,
        dropoff_lng=lng,
        idempotency_key=f"disp-{uuid.uuid4()}",
        request_hash="hash",
    )
    session.add(order)
    return order


async def test_ready_to_offer_accept_and_delivered_frees_slot_live(live_env) -> None:
    """Integration test: READY queues a job, closest rider gets offer, DELIVERED frees slot."""
    session_factory, redis, actor_ids, order_ids, rider_redis_ids = live_env
    now = datetime.now(UTC)

    customer = Actor(id=uuid.uuid4(), role="customer", name="c1", lat=0.2, lng=0.2)
    restaurant = Actor(id=uuid.uuid4(), role="restaurant", name="r1", lat=0.2, lng=0.2)
    rider_near = Actor(id=uuid.uuid4(), role="rider", name="near", capacity=2, active_load=0)
    rider_far = Actor(id=uuid.uuid4(), role="rider", name="far", capacity=2, active_load=0)
    actor_ids.extend([customer.id, restaurant.id, rider_near.id, rider_far.id])
    rider_redis_ids.extend([str(rider_near.id), str(rider_far.id)])

    async with session_factory() as session:
        session.add_all([customer, restaurant, rider_near, rider_far])
        order = await _make_order(session, customer.id, restaurant.id)
        order_ids.append(order.id)
        await session.commit()

    await update_rider_location(
        redis, rider_id=rider_near.id, lat=0.2, lng=0.205, now_ts=now.timestamp()
    )
    await update_rider_location(
        redis, rider_id=rider_far.id, lat=0.2, lng=0.22, now_ts=now.timestamp()
    )

    rest_token = create_access_token(restaurant.id, ActorRole.RESTAURANT)
    near_token = create_access_token(rider_near.id, ActorRole.RIDER)

    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            ready = await client.post(
                f"/api/orders/{order.id}/status",
                json={"status": "READY"},
                headers={"Authorization": f"Bearer {rest_token}"},
            )
            assert ready.status_code == 200

            expired, dispatched = await run_dispatch_tick(session_factory, redis)
            assert (expired, dispatched) == (0, 1)

            offers_resp = await client.get(
                f"/api/riders/{rider_near.id}/offers",
                headers={"Authorization": f"Bearer {near_token}"},
            )
            assert offers_resp.status_code == 200
            offers = offers_resp.json()["offers"]
            assert len(offers) == 1
            assert set(offers[0].keys()) == {"offer_id", "order_id"}
            assert offers[0]["order_id"] == str(order.id)

            offer_id = offers[0]["offer_id"]
            accept_resp = await client.post(
                f"/api/riders/{rider_near.id}/offers/{offer_id}/accept",
                headers={"Authorization": f"Bearer {near_token}"},
            )
            assert accept_resp.status_code == 200
            assert accept_resp.json()["status"] == "ACCEPTED"

            # Rider picks up and delivers; active_load must return to 0.
            picked = await client.post(
                f"/api/orders/{order.id}/status",
                json={"status": "PICKED_UP"},
                headers={"Authorization": f"Bearer {near_token}"},
            )
            delivered = await client.post(
                f"/api/orders/{order.id}/status",
                json={"status": "DELIVERED"},
                headers={"Authorization": f"Bearer {near_token}"},
            )
            assert picked.status_code == 200
            assert delivered.status_code == 200

    async with session_factory() as check:
        rider_row = await check.scalar(select(Actor).where(Actor.id == rider_near.id))
        order_row = await check.scalar(select(Order).where(Order.id == order.id))
        assert rider_row is not None and rider_row.active_load == 0
        assert order_row is not None and order_row.rider_id == rider_near.id


async def test_accept_at_second_31_expires_releases_slot_and_moves_to_next_rider_live(
    live_env,
) -> None:
    """Integration test: post-timeout accept fails 409, frees slot, and next rider gets offer."""
    session_factory, redis, actor_ids, order_ids, rider_redis_ids = live_env
    t0 = datetime.now(UTC)

    customer = Actor(id=uuid.uuid4(), role="customer", name="c2", lat=0.3, lng=0.3)
    restaurant = Actor(id=uuid.uuid4(), role="restaurant", name="r2", lat=0.3, lng=0.3)
    rider_1 = Actor(id=uuid.uuid4(), role="rider", name="r1", capacity=1, active_load=0)
    rider_2 = Actor(id=uuid.uuid4(), role="rider", name="r2", capacity=1, active_load=0)
    actor_ids.extend([customer.id, restaurant.id, rider_1.id, rider_2.id])
    rider_redis_ids.extend([str(rider_1.id), str(rider_2.id)])

    async with session_factory() as session:
        session.add_all([customer, restaurant, rider_1, rider_2])
        order = await _make_order(session, customer.id, restaurant.id, 0.3, 0.3, "READY")
        order_ids.append(order.id)
        # Flush actors and order first so Postgres sees orders.id before inserting dispatch_jobs.
        await session.flush()
        await enqueue_dispatch_job(session, order.id, now=t0)
        await session.commit()

    t31 = t0 + timedelta(seconds=31)
    await update_rider_location(
        redis, rider_id=rider_1.id, lat=0.3, lng=0.305, now_ts=t31.timestamp()
    )
    await update_rider_location(
        redis, rider_id=rider_2.id, lat=0.3, lng=0.315, now_ts=t31.timestamp()
    )

    await run_dispatch_tick(session_factory, redis, now=t0)

    async with session_factory() as session:
        first_offer = await session.scalar(
            select(DispatchOffer).where(DispatchOffer.order_id == order.id)
        )
        assert first_offer is not None and first_offer.rider_id == rider_1.id

        # Rider 1 tries to accept at second 31 (before any background sweep ran).
        from app.core.errors import AppError

        with pytest.raises(AppError) as exc_info:
            await accept_offer(session, rider_id=rider_1.id, offer_id=first_offer.id, now=t31)
        assert exc_info.value.status_code == 409
        assert exc_info.value.code == "OFFER_EXPIRED"

    # Rider 1's slot must already be released, and the next tick offers to rider_2.
    await run_dispatch_tick(session_factory, redis, now=t31)

    async with session_factory() as check:
        r1_row = await check.scalar(select(Actor).where(Actor.id == rider_1.id))
        r2_row = await check.scalar(select(Actor).where(Actor.id == rider_2.id))
        pending_offer = await check.scalar(
            select(DispatchOffer).where(
                DispatchOffer.order_id == order.id,
                DispatchOffer.status == OfferStatus.PENDING.value,
            )
        )
        assert r1_row is not None and r1_row.active_load == 0
        assert r2_row is not None and r2_row.active_load == 1
        assert pending_offer is not None and pending_offer.rider_id == rider_2.id


async def test_parallel_workers_never_double_assign_or_overload_riders_live(live_env) -> None:
    """Concurrency test: 2 workers dispatch 10 orders across 4 riders (capacity 2 = 8 slots)."""
    session_factory, redis, actor_ids, order_ids, rider_redis_ids = live_env
    now = datetime.now(UTC)

    customer = Actor(id=uuid.uuid4(), role="customer", name="cc", lat=0.4, lng=0.4)
    restaurant = Actor(id=uuid.uuid4(), role="restaurant", name="rc", lat=0.4, lng=0.4)
    riders = [
        Actor(id=uuid.uuid4(), role="rider", name=f"rider-{i}", capacity=2, active_load=0)
        for i in range(4)
    ]
    actor_ids.extend([customer.id, restaurant.id, *(r.id for r in riders)])
    rider_redis_ids.extend(str(r.id) for r in riders)

    async with session_factory() as session:
        session.add_all([customer, restaurant, *riders])
        new_orders = []
        for _ in range(10):
            order = await _make_order(session, customer.id, restaurant.id, 0.4, 0.4, "READY")
            order_ids.append(order.id)
            new_orders.append(order)
        await session.flush()
        for order in new_orders:
            await enqueue_dispatch_job(session, order.id, now=now)
        await session.commit()

    for idx, rider in enumerate(riders):
        await update_rider_location(
            redis,
            rider_id=rider.id,
            lat=0.4,
            lng=0.4 + 0.002 * (idx + 1),
            now_ts=now.timestamp(),
        )

    # Fire two dispatch workers simultaneously against the exact same queue.
    await asyncio.gather(
        run_dispatch_tick(session_factory, redis, now=now, max_items=20),
        run_dispatch_tick(session_factory, redis, now=now, max_items=20),
    )

    async with session_factory() as check:
        pending_offers = (
            await check.scalars(
                select(DispatchOffer).where(
                    DispatchOffer.order_id.in_(order_ids),
                    DispatchOffer.status == OfferStatus.PENDING.value,
                )
            )
        ).all()
        rider_rows = (
            await check.scalars(select(Actor).where(Actor.id.in_([r.id for r in riders])))
        ).all()
        pending_jobs = (
            await check.scalars(
                select(DispatchJob).where(
                    DispatchJob.order_id.in_(order_ids),
                    DispatchJob.status == DispatchJobStatus.PENDING.value,
                )
            )
        ).all()

    # 4 riders * capacity 2 = 8 total slots, so exactly 8 offers and 2 orders still waiting.
    assert len(pending_offers) == 8
    assert len({o.order_id for o in pending_offers}) == 8  # Zero double offers for one order.
    assert all(r.active_load <= r.capacity for r in rider_rows)
    assert sum(r.active_load for r in rider_rows) == 8
    assert len(pending_jobs) == 2


async def test_cancel_ready_order_releases_reserved_rider_slot_live(live_env) -> None:
    """Integration test: restaurant cancelling READY cancels pending offer and frees slot."""
    session_factory, redis, actor_ids, order_ids, rider_redis_ids = live_env
    now = datetime.now(UTC)

    customer = Actor(id=uuid.uuid4(), role="customer", name="cx", lat=0.5, lng=0.5)
    restaurant = Actor(id=uuid.uuid4(), role="restaurant", name="rx", lat=0.5, lng=0.5)
    rider = Actor(id=uuid.uuid4(), role="rider", name="rider-x", capacity=1, active_load=0)
    actor_ids.extend([customer.id, restaurant.id, rider.id])
    rider_redis_ids.append(str(rider.id))

    async with session_factory() as session:
        session.add_all([customer, restaurant, rider])
        order = await _make_order(session, customer.id, restaurant.id, 0.5, 0.5, "READY")
        order_ids.append(order.id)
        await session.flush()
        await enqueue_dispatch_job(session, order.id, now=now)
        await session.commit()

    await update_rider_location(
        redis, rider_id=rider.id, lat=0.5, lng=0.502, now_ts=now.timestamp()
    )
    await run_dispatch_tick(session_factory, redis, now=now)

    rest_token = create_access_token(restaurant.id, ActorRole.RESTAURANT)
    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            cancelled = await client.post(
                f"/api/orders/{order.id}/status",
                json={"status": "CANCELLED"},
                headers={"Authorization": f"Bearer {rest_token}"},
            )
    assert cancelled.status_code == 200

    async with session_factory() as check:
        rider_row = await check.scalar(select(Actor).where(Actor.id == rider.id))
        offer_row = await check.scalar(
            select(DispatchOffer).where(DispatchOffer.order_id == order.id)
        )
        job_row = await check.scalar(select(DispatchJob).where(DispatchJob.order_id == order.id))
        assert rider_row is not None and rider_row.active_load == 0
        assert offer_row is not None and offer_row.status == OfferStatus.CANCELLED.value
        assert job_row is not None and job_row.status == DispatchJobStatus.CANCELLED.value
