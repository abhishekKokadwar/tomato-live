"""Unit and live Redis integration tests for M3 (rider locations and offline cutoff)."""

import uuid

import pytest
from httpx import ASGITransport, AsyncClient

from app.core.security import ActorRole, create_access_token
from app.infra.redis_client import create_redis_client, get_redis
from app.main import app, lifespan
from app.services.location_store import (
    find_nearest_online_riders,
    get_rider_location,
    prune_offline_riders,
    remove_rider_locations,
    update_rider_location,
)


class _DummyPipe:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def geoadd(self, *args, **kwargs):
        return self

    def zadd(self, *args, **kwargs):
        return self

    async def execute(self):
        return []


class _DummyRedis:
    def pipeline(self, transaction: bool = True) -> _DummyPipe:
        return _DummyPipe()

    async def smembers(self, *args, **kwargs):
        return set()


async def test_location_endpoint_auth_and_validation_unit() -> None:
    """Unit test: verify 401, 403 cross-rider spoofing block, 403 customer block, and 422."""
    rider_a = uuid.uuid4()
    rider_b = uuid.uuid4()
    customer_id = uuid.uuid4()

    token_a = create_access_token(rider_a, ActorRole.RIDER)
    token_customer = create_access_token(customer_id, ActorRole.CUSTOMER)

    app.dependency_overrides[get_redis] = lambda: _DummyRedis()
    try:
        async with lifespan(app):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                missing = await client.post(
                    f"/api/riders/{rider_a}/location",
                    json={"lat": 12.9716, "lng": 77.5946},
                )
                spoof = await client.post(
                    f"/api/riders/{rider_b}/location",
                    json={"lat": 12.9716, "lng": 77.5946},
                    headers={"Authorization": f"Bearer {token_a}"},
                )
                wrong_role = await client.post(
                    f"/api/riders/{rider_a}/location",
                    json={"lat": 12.9716, "lng": 77.5946},
                    headers={"Authorization": f"Bearer {token_customer}"},
                )
                bad_lat = await client.post(
                    f"/api/riders/{rider_a}/location",
                    json={"lat": 120.0, "lng": 77.5946},
                    headers={"Authorization": f"Bearer {token_a}"},
                )
                ok = await client.post(
                    f"/api/riders/{rider_a}/location",
                    json={"lat": 12.9716, "lng": 77.5946},
                    headers={"Authorization": f"Bearer {token_a}"},
                )
    finally:
        app.dependency_overrides.clear()

    assert missing.status_code == 401
    assert spoof.status_code == 403
    assert wrong_role.status_code == 403
    assert bad_lat.status_code == 422
    assert ok.status_code == 200
    assert ok.json()["online"] is True
    assert ok.json()["rider_id"] == str(rider_a)


async def test_redis_geo_nearest_ordering_and_radius_live() -> None:
    """Integration test: nearest online rider comes first and far riders are excluded."""
    redis = create_redis_client()
    near_id = uuid.uuid4()
    mid_id = uuid.uuid4()
    far_id = uuid.uuid4()
    created = [str(near_id), str(mid_id), str(far_id)]

    # Pick an isolated spot in the ocean so unrelated local data cannot interfere.
    origin_lat, origin_lng = 0.0, 0.0
    now = 1_000_000.0

    try:
        # ~0.55 km east, ~2.2 km east, and ~11.1 km east of (0, 0).
        await update_rider_location(redis, rider_id=near_id, lat=0.0, lng=0.005, now_ts=now)
        await update_rider_location(redis, rider_id=mid_id, lat=0.0, lng=0.02, now_ts=now)
        await update_rider_location(redis, rider_id=far_id, lat=0.0, lng=0.10, now_ts=now)

        # Verify (lat, lng) round-trips without swapping longitude and latitude.
        loc = await get_rider_location(redis, near_id, offline_seconds=60, now_ts=now)
        assert loc is not None
        assert abs(loc.lat - 0.0) < 0.0001
        assert abs(loc.lng - 0.005) < 0.0001
        assert loc.online is True

        matches = await find_nearest_online_riders(
            redis,
            lat=origin_lat,
            lng=origin_lng,
            radius_km=5.0,
            offline_seconds=60,
            now_ts=now,
        )
        matched = [m for m in matches if str(m.rider_id) in created]
        assert [m.rider_id for m in matched] == [near_id, mid_id]
        assert matched[0].distance_km < matched[1].distance_km
    finally:
        await remove_rider_locations(redis, created)
        await redis.aclose()


async def test_silent_rider_goes_offline_after_60s_and_recovers_on_new_ping_live() -> None:
    """Integration test: riders silent > 60s are pruned, active riders stay online."""
    redis = create_redis_client()
    active_id = uuid.uuid4()
    stale_id = uuid.uuid4()
    created = [str(active_id), str(stale_id)]
    now = 2_000_000.0

    try:
        # Stale rider last pinged 61s ago; active rider pinged 10s ago.
        await update_rider_location(redis, rider_id=stale_id, lat=0.1, lng=0.1, now_ts=now - 61)
        await update_rider_location(redis, rider_id=active_id, lat=0.1, lng=0.105, now_ts=now - 10)

        removed = await prune_offline_riders(redis, offline_seconds=60, now_ts=now)
        assert str(stale_id) in removed
        assert str(active_id) not in removed

        # Confirm stale rider was removed from BOTH Redis keys while active remains.
        assert await get_rider_location(redis, stale_id, offline_seconds=60, now_ts=now) is None
        active_loc = await get_rider_location(redis, active_id, offline_seconds=60, now_ts=now)
        assert active_loc is not None and active_loc.online is True

        # New ping brings the silent rider right back online.
        await update_rider_location(redis, rider_id=stale_id, lat=0.1, lng=0.101, now_ts=now)
        matches = await find_nearest_online_riders(
            redis,
            lat=0.1,
            lng=0.1,
            radius_km=5.0,
            offline_seconds=60,
            now_ts=now,
        )
        matched_ids = [m.rider_id for m in matches if str(m.rider_id) in created]
        assert matched_ids == [stale_id, active_id]
    finally:
        await remove_rider_locations(redis, created)
        await redis.aclose()


async def test_http_location_ping_writes_live_redis() -> None:
    """Integration test: POST /api/riders/:id/location persists straight into live Redis."""
    rider_id = uuid.uuid4()
    token = create_access_token(rider_id, ActorRole.RIDER)
    redis = create_redis_client()

    try:
        async with lifespan(app):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                resp = await client.post(
                    f"/api/riders/{rider_id}/location",
                    json={"lat": 12.9716, "lng": 77.5946},
                    headers={"Authorization": f"Bearer {token}"},
                )
        assert resp.status_code == 200
        loc = await get_rider_location(redis, rider_id, offline_seconds=60)
        assert loc is not None
        assert abs(loc.lat - 12.9716) < 0.0001
        assert abs(loc.lng - 77.5946) < 0.0001
        assert loc.online is True
    finally:
        await remove_rider_locations(redis, [str(rider_id)])
        await redis.aclose()
