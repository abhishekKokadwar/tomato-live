from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID

import jwt
import pytest
from fastapi import Depends
from httpx import ASGITransport, AsyncClient
from sqlalchemy.exc import IntegrityError

from app.core.config import settings
from app.core.security import ActorContext, ActorRole, create_access_token, require_roles
from app.infra.db import get_db
from app.infra.redis_client import get_redis
from app.main import app, lifespan
from app.models.actor import Actor


class FakeResult:
    def __init__(self, actor: Actor | None) -> None:
        self._actor = actor

    def scalar_one_or_none(self) -> Actor | None:
        return self._actor


class FakeAsyncSession:
    """In-memory stand-in for AsyncSession to unit test M1 routes without Docker."""

    def __init__(self) -> None:
        self.actors: dict[UUID, Actor] = {}
        self.pending: list[Actor] = []

    def add(self, obj: Actor) -> None:
        self.pending.append(obj)

    def add_all(self, objs: list[Actor]) -> None:
        self.pending.extend(objs)

    async def commit(self) -> None:
        existing_emails = {a.email for a in self.actors.values() if a.email is not None}
        for actor in self.pending:
            if actor.email is not None and actor.email in existing_emails:
                raise IntegrityError("INSERT", {}, Exception("duplicate key value"))
            if actor.email is not None:
                existing_emails.add(actor.email)
        for actor in self.pending:
            if actor.id is None:
                import uuid

                actor.id = uuid.uuid4()
            self.actors[actor.id] = actor
        self.pending.clear()

    async def rollback(self) -> None:
        self.pending.clear()

    async def refresh(self, obj: Actor) -> None:
        return None

    async def execute(self, statement):
        params = statement.compile().params
        for value in params.values():
            if isinstance(value, str):
                for actor in self.actors.values():
                    if actor.email == value:
                        return FakeResult(actor)
                return FakeResult(None)
            if isinstance(value, UUID):
                return FakeResult(self.actors.get(value))
        return FakeResult(None)


class FakePipeline:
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


class FakeRedis:
    def pipeline(self, transaction: bool = True) -> FakePipeline:
        return FakePipeline()


@pytest.fixture
def fake_db() -> FakeAsyncSession:
    db = FakeAsyncSession()
    redis = FakeRedis()

    async def override_get_db():
        yield db

    def override_get_redis():
        return redis

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_redis] = override_get_redis
    yield db
    app.dependency_overrides.clear()


@app.get("/api/_test/rider-only")
async def _rider_only(actor: ActorContext = Depends(require_roles(ActorRole.RIDER))):
    return {"ok": True, "actor_id": str(actor.id)}


async def test_register_login_and_me_happy_path(fake_db: FakeAsyncSession) -> None:
    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            reg = await client.post(
                "/api/auth/register",
                json={
                    "name": "Asha",
                    "email": "Asha@Example.COM",
                    "password": "strongpassword123",
                    "role": "customer",
                },
            )
            assert reg.status_code == 201
            reg_body = reg.json()
            assert reg_body["actor"]["email"] == "asha@example.com"
            assert reg_body["actor"]["role"] == "customer"
            assert "password" not in reg_body["actor"]
            assert "password_hash" not in reg_body["actor"]

            login = await client.post(
                "/api/auth/login",
                json={"email": "asha@example.com", "password": "strongpassword123"},
            )
            assert login.status_code == 200
            token = login.json()["token"]

            me = await client.get(
                "/api/auth/me",
                headers={"Authorization": f"Bearer {token}"},
            )
            assert me.status_code == 200
            assert me.json()["id"] == reg_body["actor"]["id"]


async def test_duplicate_email_returns_409_uniform_error(fake_db: FakeAsyncSession) -> None:
    payload = {
        "name": "Asha",
        "email": "dup@example.com",
        "password": "strongpassword123",
        "role": "customer",
    }
    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            first = await client.post("/api/auth/register", json=payload)
            second = await client.post("/api/auth/register", json=payload)

    assert first.status_code == 201
    assert second.status_code == 409
    assert second.json()["error"]["code"] == "EMAIL_EXISTS"


async def test_login_returns_same_401_for_unknown_email_and_wrong_password(
    fake_db: FakeAsyncSession,
) -> None:
    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            await client.post(
                "/api/auth/register",
                json={
                    "name": "Ravi",
                    "email": "ravi@example.com",
                    "password": "correcthorsebattery",
                    "role": "rider",
                    "capacity": 2,
                },
            )
            unknown = await client.post(
                "/api/auth/login",
                json={"email": "nobody@example.com", "password": "correcthorsebattery"},
            )
            wrong_pw = await client.post(
                "/api/auth/login",
                json={"email": "ravi@example.com", "password": "wrongpassword"},
            )

    assert unknown.status_code == 401
    assert wrong_pw.status_code == 401
    assert unknown.json() == wrong_pw.json()


async def test_self_register_as_admin_and_partial_coords_rejected_422(
    fake_db: FakeAsyncSession,
) -> None:
    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            admin_try = await client.post(
                "/api/auth/register",
                json={
                    "name": "Mallory",
                    "email": "mallory@example.com",
                    "password": "strongpassword123",
                    "role": "admin",
                },
            )
            bad_coords = await client.post(
                "/api/auth/register",
                json={
                    "name": "Cafe",
                    "email": "cafe@example.com",
                    "password": "strongpassword123",
                    "role": "restaurant",
                    "lat": 12.97,
                },
            )

    assert admin_try.status_code == 422
    assert admin_try.json()["error"]["code"] == "VALIDATION_ERROR"
    assert isinstance(admin_try.json()["error"]["details"], list)
    assert bad_coords.status_code == 422
    assert bad_coords.json()["error"]["code"] == "VALIDATION_ERROR"


async def test_401_missing_forged_expired_and_403_wrong_role(fake_db: FakeAsyncSession) -> None:
    import uuid

    customer_id = uuid.uuid4()
    customer_token = create_access_token(customer_id, ActorRole.CUSTOMER)
    forged_token = jwt.encode(
        {
            "sub": str(customer_id),
            "role": "rider",
            "exp": int((datetime.now(UTC) + timedelta(minutes=5)).timestamp()),
        },
        "wrong-secret-key-that-does-not-match-server",
        algorithm="HS256",
    )
    expired_token = jwt.encode(
        {
            "sub": str(customer_id),
            "role": "rider",
            "exp": int((datetime.now(UTC) - timedelta(minutes=5)).timestamp()),
        },
        settings.jwt_secret,
        algorithm=settings.jwt_algorithm,
    )

    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            missing = await client.get("/api/_test/rider-only")
            forged = await client.get(
                "/api/_test/rider-only",
                headers={"Authorization": f"Bearer {forged_token}"},
            )
            expired = await client.get(
                "/api/_test/rider-only",
                headers={"Authorization": f"Bearer {expired_token}"},
            )
            wrong_role = await client.get(
                "/api/_test/rider-only",
                headers={"Authorization": f"Bearer {customer_token}"},
            )

    assert missing.status_code == 401
    assert forged.status_code == 401
    assert expired.status_code == 401
    assert wrong_role.status_code == 403
    assert wrong_role.json()["error"]["code"] == "FORBIDDEN"


async def test_eval_actors_disabled_returns_404_and_enabled_matches_contract(
    fake_db: FakeAsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    body = {
        "riders": 2,
        "restaurants": 1,
        "customers": 1,
        "near": {"lat": 12.9716, "lng": 77.5946},
        "rider_capacity": 2,
    }
    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            monkeypatch.setattr(settings, "enable_eval_hooks", False)
            disabled = await client.post("/api/eval/actors", json=body)

            monkeypatch.setattr(settings, "enable_eval_hooks", True)
            enabled = await client.post("/api/eval/actors", json=body)

            assert enabled.status_code == 200
            data = enabled.json()
            rider_token = data["riders"][0]["token"]
            me = await client.get(
                "/api/auth/me",
                headers={"Authorization": f"Bearer {rider_token}"},
            )

    assert disabled.status_code == 404
    assert disabled.json()["error"]["code"] == "NOT_FOUND"
    assert len(data["riders"]) == 2
    assert set(data["riders"][0].keys()) == {"id", "token", "capacity"}
    assert data["riders"][0]["capacity"] == 2
    assert len(data["restaurants"]) == 1
    assert set(data["restaurants"][0].keys()) == {"id", "token"}
    assert len(data["customers"]) == 1
    assert set(data["customers"][0].keys()) == {"id", "token"}
    assert me.status_code == 200
    assert me.json()["role"] == "rider"


def test_production_rejects_default_jwt_secret() -> None:
    prod_settings = SimpleNamespace(
        app_env="production",
        jwt_secret=settings.jwt_secret,
    )
    from app.core.config import Settings

    with pytest.raises(RuntimeError, match="JWT_SECRET"):
        Settings.validate_for_env(prod_settings)
