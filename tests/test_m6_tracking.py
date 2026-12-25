"""Unit and live Redis+SSE integration tests for M5 (tracking and ETA)."""

import asyncio
import json
import time
import uuid
from decimal import Decimal
from itertools import pairwise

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
from app.services.location_store import remove_rider_locations, update_rider_location
from app.services.tracking import (
    format_sse,
    haversine_km,
    order_channel,
    order_route_key,
    plan_route,
    publish_rider_location_updates,
    rider_orders_key,
    sync_order_tracking,
    traffic_factor,
)


def _route(status, rest_lat, drop_lat):
    """One cached order on the same meridian, so distances are easy to follow."""
    return {
        "status": status,
        "restaurant_lat": str(rest_lat),
        "restaurant_lng": "77.59",
        "dropoff_lat": str(drop_lat),
        "dropoff_lng": "77.59",
    }


def _ist(hour: float) -> float:
    """A Unix timestamp that falls on this hour of the day in India."""
    return 10 * 86400 + (hour - 5.5) * 3600


def test_eta_falls_as_the_rider_approaches_unit(monkeypatch) -> None:
    """Unit test: leg-aware ETA countdown, and no ETA once the order is over."""
    monkeypatch.setattr(settings, "traffic_enabled", False)
    # ~1 degree latitude is ~111.2 km.
    assert 110.5 <= haversine_km(0.0, 0.0, 1.0, 0.0) <= 112.0

    def eta(status, rider_lat):
        routes = {"a": _route(status, 12.97, 12.99)}
        return plan_route((rider_lat, 77.59), routes, now_ts=0.0).get("a")

    # READY: rider -> restaurant -> customer, plus two minutes at the restaurant.
    ready = eta("READY", 12.96)
    assert (ready.target, ready.stops_before) == ("pickup_then_dropoff", 1)
    km = haversine_km(12.96, 77.59, 12.99, 77.59) * 1.25
    assert ready.seconds == pytest.approx(km / 25 * 3600 + 120, abs=1)

    far, close = eta("PICKED_UP", 12.97), eta("PICKED_UP", 12.985)
    assert (far.target, far.stops_before) == ("dropoff", 0)
    assert ready.seconds > far.seconds > close.seconds > 0
    assert eta("DELIVERED", 12.98) is None


def test_eta_counts_the_other_stops_on_the_route_unit(monkeypatch) -> None:
    """Unit test: a batched customer's ETA includes the stop before theirs."""
    monkeypatch.setattr(settings, "traffic_enabled", False)
    start = (12.97, 77.59)
    south, north = _route("PICKED_UP", 12.97, 12.96), _route("PICKED_UP", 12.97, 12.99)

    alone = plan_route(start, {"n": north}, now_ts=0.0)["n"]
    both = plan_route(start, {"n": north, "s": south}, now_ts=0.0)
    # South is nearer, so the rider goes there, hands over, and comes back for north.
    assert (both["s"].stops_before, both["n"].stops_before) == (0, 1)
    detour = 2 * haversine_km(12.97, 77.59, 12.96, 77.59) * 1.25 / 25 * 3600
    assert both["n"].seconds == pytest.approx(alone.seconds + detour + 120, abs=1)

    # Two orders from one restaurant are collected in a single stop.
    pair = {"a": _route("READY", 12.98, 12.985), "b": _route("READY", 12.98, 12.99)}
    planned = plan_route(start, pair, now_ts=0.0)
    assert (planned["a"].stops_before, planned["b"].stops_before) == (1, 2)


def test_eta_follows_the_traffic_of_the_hour_unit() -> None:
    """Unit test: rush hour is slower than midday, night is faster, and nothing jumps."""
    routes = {"a": _route("PICKED_UP", 12.97, 12.99)}
    night, midday, rush = (
        plan_route((12.97, 77.59), routes, now_ts=_ist(h))["a"].seconds for h in (3, 14, 19)
    )
    assert night < midday < rush
    assert rush / night == pytest.approx(1.7 / 0.8, rel=0.02)

    minutes = [traffic_factor(_ist(m / 60)) for m in range(24 * 60 + 1)]
    assert max(abs(b - a) for a, b in pairwise(minutes)) < 0.01


def test_sse_frame_format_unit() -> None:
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
        restaurant = Actor(lat=12.97, lng=77.59)
        for oid, dropoff_lat in ((order_a, 12.975), (order_b, 13.02)):  # Close and far.
            order = Order(
                id=oid, status="PICKED_UP", rider_id=rider_id,
                dropoff_lat=dropoff_lat, dropoff_lng=77.59,
            )
            await sync_order_tracking(redis, order, restaurant)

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
        assert received[str(order_b)]["stops_before_yours"] == 1

        # Opening the page must show the same ETA the live stream shows.
        await update_rider_location(redis, rider_id=rider_id, lat=12.97, lng=77.59)
        snapshot = await sync_order_tracking(redis, order, restaurant)
        assert snapshot["eta_seconds"] == pytest.approx(
            received[str(order_b)]["eta_seconds"], abs=5
        )

        # A rider silent for over a minute has no trustworthy ETA.
        await update_rider_location(
            redis, rider_id=rider_id, lat=12.97, lng=77.59, now_ts=time.time() - 61
        )
        assert (await sync_order_tracking(redis, order, restaurant))["eta_seconds"] is None
    finally:
        await sub.unsubscribe(order_channel(order_a), order_channel(order_b))
        await sub.aclose()
        await remove_rider_locations(redis, [str(rider_id)])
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
