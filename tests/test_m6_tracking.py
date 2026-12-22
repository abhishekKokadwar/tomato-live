"""Unit and live Redis+SSE integration tests for M5 (tracking and ETA)."""

import asyncio
import json
import uuid
from decimal import Decimal

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import settings
from app.core.security import ActorRole, create_access_token
from app.infra.db import get_db
from app.infra.redis_client import create_redis_client
from app.main import app, lifespan
from app.models.actor import Actor
from app.models.order import Order, PaymentStatus
from app.services.location_store import remove_rider_locations
from app.services.tracking import (
    estimate_eta_seconds,
    format_sse,
    haversine_km,
    order_channel,
    order_route_key,
    publish_rider_location_updates,
    rider_orders_key,
    sync_active_order_route,
)


def test_haversine_eta_and_sse_formatting_unit() -> None:
    """Unit test: distance, leg-aware ETA countdown, terminal None, and SSE wire format."""
    # ~1 degree latitude is ~111.2 km.
    dist = haversine_km(0.0, 0.0, 1.0, 0.0)
    assert 110.5 <= dist <= 112.0

    # READY: rider -> restaurant -> customer (2 legs, pickup_then_dropoff).
    eta_ready, km_ready, target_ready = estimate_eta_seconds(
        order_status="READY",
        rider_lat=12.96,
        rider_lng=77.59,
        restaurant_lat=12.97,
        restaurant_lng=77.59,
        dropoff_lat=12.99,
        dropoff_lng=77.59,
        speed_kmh=25.0,
        road_factor=1.25,
    )
    assert target_ready == "pickup_then_dropoff"
    assert eta_ready is not None and km_ready is not None and eta_ready > 0

    # PICKED_UP: rider -> customer only (dropoff); ETA drops as rider moves closer.
    eta_far, _, target_far = estimate_eta_seconds(
        order_status="PICKED_UP",
        rider_lat=12.97,
        rider_lng=77.59,
        restaurant_lat=12.97,
        restaurant_lng=77.59,
        dropoff_lat=12.99,
        dropoff_lng=77.59,
        speed_kmh=25.0,
        road_factor=1.25,
    )
    eta_close, _, target_close = estimate_eta_seconds(
        order_status="PICKED_UP",
        rider_lat=12.985,
        rider_lng=77.59,
        restaurant_lat=12.97,
        restaurant_lng=77.59,
        dropoff_lat=12.99,
        dropoff_lng=77.59,
        speed_kmh=25.0,
        road_factor=1.25,
    )
    assert target_far == target_close == "dropoff"
    assert eta_ready > eta_far > eta_close > 0

    # Terminal state has no ETA.
    assert estimate_eta_seconds(
        order_status="DELIVERED",
        rider_lat=12.99,
        rider_lng=77.59,
        restaurant_lat=12.97,
        restaurant_lng=77.59,
        dropoff_lat=12.99,
        dropoff_lng=77.59,
    ) == (None, None, None)

    frame = format_sse("location", {"order_id": "abc", "eta_seconds": 120})
    assert frame.startswith("event: location\ndata: ")
    assert frame.endswith("\n\n")
    data_line = frame.split("\n")[1].removeprefix("data: ")
    assert json.loads(data_line) == {"order_id": "abc", "eta_seconds": 120}


async def test_single_rider_ping_fans_out_to_two_active_orders_live() -> None:
    """Integration test: capacity=2 rider ping publishes tailored ETA to both orders."""
    redis = create_redis_client()
    rider_id = uuid.uuid4()
    order_a = uuid.uuid4()
    order_b = uuid.uuid4()
    sub = redis.pubsub()

    try:
        await sync_active_order_route(
            redis,
            order_id=order_a,
            order_status="PICKED_UP",
            rider_id=rider_id,
            restaurant_lat=12.97,
            restaurant_lng=77.59,
            dropoff_lat=12.975,  # Close dropoff.
            dropoff_lng=77.59,
        )
        await sync_active_order_route(
            redis,
            order_id=order_b,
            order_status="PICKED_UP",
            rider_id=rider_id,
            restaurant_lat=12.97,
            restaurant_lng=77.59,
            dropoff_lat=13.02,  # Much farther dropoff.
            dropoff_lng=77.59,
        )

        await sub.subscribe(order_channel(order_a), order_channel(order_b))
        count = await publish_rider_location_updates(
            redis,
            rider_id=rider_id,
            lat=12.97,
            lng=77.59,
        )
        assert count == 2

        received: dict[str, dict] = {}
        for _ in range(10):
            msg = await sub.get_message(ignore_subscribe_messages=True, timeout=0.5)
            if msg and msg["type"] == "message":
                env = json.loads(msg["data"])
                received[env["data"]["order_id"]] = env["data"]
            if len(received) == 2:
                break

        assert set(received.keys()) == {str(order_a), str(order_b)}
        assert received[str(order_a)]["eta_seconds"] < received[str(order_b)]["eta_seconds"]
    finally:
        await sub.unsubscribe(order_channel(order_a), order_channel(order_b))
        await sub.aclose()
        await redis.delete(
            order_route_key(order_a),
            order_route_key(order_b),
            rider_orders_key(rider_id),
        )
        await redis.aclose()


async def test_sse_track_snapshot_live_delivery_and_terminal_close_live() -> None:
    """Integration test: SSE enforces 403, emits snapshot first, then closes on DELIVERED."""
    test_engine = create_async_engine(settings.database_url, poolclass=NullPool)
    session_factory = async_sessionmaker(
        bind=test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    redis = create_redis_client()

    customer = Actor(id=uuid.uuid4(), role="customer", name="ct", lat=12.99, lng=77.59)
    stranger = Actor(id=uuid.uuid4(), role="customer", name="cs", lat=12.99, lng=77.59)
    restaurant = Actor(id=uuid.uuid4(), role="restaurant", name="rt", lat=12.97, lng=77.59)
    rider = Actor(id=uuid.uuid4(), role="rider", name="r1", capacity=2, active_load=1)
    order = Order(
        id=uuid.uuid4(),
        customer_id=customer.id,
        restaurant_id=restaurant.id,
        rider_id=rider.id,
        status="PICKED_UP",
        payment_status=PaymentStatus.SUCCEEDED.value,
        total=Decimal("180.00"),
        items=[{"name": "Idli", "qty": 2, "unit_price": "90.00"}],
        dropoff_lat=12.99,
        dropoff_lng=77.59,
        idempotency_key=f"track-{uuid.uuid4()}",
        request_hash="hash",
    )

    async def override_get_db():
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_db] = override_get_db
    try:
        async with session_factory() as session:
            session.add_all([customer, stranger, restaurant, rider, order])
            await session.commit()

        cust_token = create_access_token(customer.id, ActorRole.CUSTOMER)
        stranger_token = create_access_token(stranger.id, ActorRole.CUSTOMER)
        rider_token = create_access_token(rider.id, ActorRole.RIDER)

        async with lifespan(app):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                forbidden = await client.get(
                    f"/api/orders/{order.id}/track",
                    headers={"Authorization": f"Bearer {stranger_token}"},
                )
                assert forbidden.status_code == 403

                events: list[tuple[str, dict]] = []

                async def trigger_updates():
                    await asyncio.sleep(0.15)
                    await client.post(
                        f"/api/riders/{rider.id}/location",
                        json={"lat": 12.98, "lng": 77.59},
                        headers={"Authorization": f"Bearer {rider_token}"},
                    )
                    await asyncio.sleep(0.15)
                    await client.post(
                        f"/api/orders/{order.id}/status",
                        json={"status": "DELIVERED"},
                        headers={"Authorization": f"Bearer {rider_token}"},
                    )

                updater = asyncio.create_task(trigger_updates())
                async with client.stream(
                    "GET",
                    f"/api/orders/{order.id}/track",
                    headers={"Authorization": f"Bearer {cust_token}"},
                ) as resp:
                    assert resp.status_code == 200
                    assert resp.headers["content-type"].startswith("text/event-stream")
                    current_event = ""
                    async for line in resp.aiter_lines():
                        if line.startswith("event: "):
                            current_event = line.removeprefix("event: ")
                        elif line.startswith("data: "):
                            events.append((current_event, json.loads(line.removeprefix("data: "))))
                await updater

        event_names = [name for name, _ in events]
        assert event_names[0] == "snapshot"
        assert "location" in event_names
        assert events[-1][0] == "status"
        assert events[-1][1]["status"] == "DELIVERED"
    finally:
        app.dependency_overrides.clear()
        await remove_rider_locations(redis, [str(rider.id)])
        await redis.delete(order_route_key(order.id), rider_orders_key(rider.id))
        async with session_factory() as cleanup:
            await cleanup.execute(delete(Order).where(Order.id == order.id))
            await cleanup.execute(
                delete(Actor).where(
                    Actor.id.in_([customer.id, stranger.id, restaurant.id, rider.id])
                )
            )
            await cleanup.commit()
        await redis.aclose()
        await test_engine.dispose()
