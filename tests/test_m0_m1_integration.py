"""Integration tests for M0 (/health) and M1 (auth, eval, DB constraints).

These tests talk to the real Docker PostgreSQL (localhost:5433) and Redis
(localhost:6379) containers. They clean up only the rows they create.
"""

import asyncio
import uuid

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import settings
from app.core.security import ActorRole
from app.infra.db import get_db
from app.infra.redis_client import create_redis_client
from app.main import app, lifespan
from app.models.actor import Actor
from app.services.location_store import remove_rider_locations


@pytest.fixture
async def live_db():
    """Provide a fresh database session factory per test and delete test actors afterward."""
    test_engine = create_async_engine(settings.database_url, poolclass=NullPool)
    session_factory = async_sessionmaker(
        bind=test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    created_actor_ids: list[uuid.UUID] = []

    async def override_get_db():
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_db] = override_get_db
    try:
        yield session_factory, created_actor_ids
    finally:
        app.dependency_overrides.clear()
        if created_actor_ids:
            async with session_factory() as cleanup:
                await cleanup.execute(delete(Actor).where(Actor.id.in_(created_actor_ids)))
                await cleanup.commit()
        await test_engine.dispose()


async def test_health_live_postgres_and_redis() -> None:
    """Confirm /health returns 200 when both Docker Postgres and Redis are up."""
    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            resp = await client.get("/health")

    assert resp.status_code == 200
    assert resp.json() == {
        "status": "ok",
        "dependencies": {"postgres": "up", "redis": "up"},
    }


async def test_register_login_me_and_concurrent_duplicate_email_live(live_db) -> None:
    """Verify full auth flow and that Postgres blocks two simultaneous duplicate signups."""
    _, created_actor_ids = live_db
    unique_email = f"race-{uuid.uuid4().hex[:8]}@example.com"
    payload = {
        "name": "Meera",
        "email": unique_email,
        "password": "strongpassword123",
        "role": "customer",
    }

    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # Fire two identical signups at the same time.
            # Postgres UNIQUE index on actors.email allows exactly one insert.
            responses = await asyncio.gather(
                client.post("/api/auth/register", json=payload),
                client.post("/api/auth/register", json=payload),
            )
            codes = sorted(r.status_code for r in responses)
            assert codes == [201, 409]

            winner = next(r for r in responses if r.status_code == 201).json()
            created_actor_ids.append(uuid.UUID(winner["actor"]["id"]))

            # Log in with the real password stored as an Argon2 hash in Postgres.
            login = await client.post(
                "/api/auth/login",
                json={"email": unique_email, "password": "strongpassword123"},
            )
            assert login.status_code == 200
            token = login.json()["token"]

            # Fetch /api/auth/me and confirm the actor row exists in Postgres.
            me = await client.get("/api/auth/me", headers={"Authorization": f"Bearer {token}"})
            assert me.status_code == 200
            assert me.json()["id"] == winner["actor"]["id"]
            assert me.json()["email"] == unique_email


async def test_eval_actors_persists_to_live_postgres(
    live_db,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify POST /api/eval/actors creates real rows in Postgres with working tokens."""
    _, created_actor_ids = live_db
    monkeypatch.setattr(settings, "enable_eval_hooks", True)

    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            resp = await client.post(
                "/api/eval/actors",
                json={
                    "riders": 2,
                    "restaurants": 1,
                    "customers": 1,
                    "near": {"lat": 12.9716, "lng": 77.5946},
                    "rider_capacity": 2,
                },
            )
            assert resp.status_code == 200
            data = resp.json()

            for group in ("riders", "restaurants", "customers"):
                for actor in data[group]:
                    created_actor_ids.append(uuid.UUID(actor["id"]))

            rider_token = data["riders"][0]["token"]
            me = await client.get(
                "/api/auth/me",
                headers={"Authorization": f"Bearer {rider_token}"},
            )
            assert me.status_code == 200
            assert me.json()["capacity"] == 2

            # Clean up seeded eval riders from Redis GEO too.
            redis = create_redis_client()
            try:
                await remove_rider_locations(redis, [r["id"] for r in data["riders"]])
            finally:
                await redis.aclose()


async def test_postgres_check_constraint_blocks_over_capacity_rider(live_db) -> None:
    """Prove Postgres itself rejects active_load > capacity even if Python code has a bug."""
    session_factory, created_actor_ids = live_db
    bad_rider = Actor(
        id=uuid.uuid4(),
        role=ActorRole.RIDER.value,
        name="overloaded-rider",
        capacity=2,
        active_load=3,  # Violates ck_actors_active_load_bounds.
    )
    created_actor_ids.append(bad_rider.id)

    async with session_factory() as session:
        session.add(bad_rider)
        with pytest.raises(IntegrityError):
            await session.commit()
        await session.rollback()
