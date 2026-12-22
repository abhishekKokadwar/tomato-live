import asyncio
import json
import time
import uuid
from decimal import Decimal

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import settings
from app.core.security import ActorRole, create_access_token
from app.infra.db import get_db
from app.main import app, lifespan
from app.models.actor import Actor
from app.models.order import Order, OrderStatus, PaymentStatus
from app.models.payment_event import PaymentEvent
from app.services.webhook_signature import sign_payload

TEST_WEBHOOK_SECRET = "whsec_unit_test_only_not_a_real_secret"


def _signed_headers(raw_body: bytes, secret: str = TEST_WEBHOOK_SECRET, ts: int | None = None):
    timestamp = int(time.time()) if ts is None else ts
    sig = sign_payload(secret, timestamp, raw_body)
    return {"Content-Type": "application/json", "X-Signature": f"t={timestamp},v1={sig}"}


@pytest.fixture
async def live_db(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(settings, "payment_webhook_secret", TEST_WEBHOOK_SECRET)
    test_engine = create_async_engine(settings.database_url, poolclass=NullPool)
    session_factory = async_sessionmaker(
        bind=test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    created_actor_ids: list[uuid.UUID] = []
    created_order_ids: list[uuid.UUID] = []

    async def override_get_db():
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_db] = override_get_db
    try:
        yield session_factory, created_actor_ids, created_order_ids
    finally:
        app.dependency_overrides.clear()
        async with session_factory() as cleanup:
            if created_order_ids:
                await cleanup.execute(
                    delete(PaymentEvent).where(PaymentEvent.order_id.in_(created_order_ids))
                )
                await cleanup.execute(delete(Order).where(Order.id.in_(created_order_ids)))
            if created_actor_ids:
                await cleanup.execute(delete(Actor).where(Actor.id.in_(created_actor_ids)))
            await cleanup.commit()
        await test_engine.dispose()


async def _seed_order(session_factory, created_actor_ids, created_order_ids, total="250.00"):
    customer = Actor(
        id=uuid.uuid4(),
        role=ActorRole.CUSTOMER.value,
        name="cust",
        lat=12.97,
        lng=77.59,
    )
    restaurant = Actor(
        id=uuid.uuid4(),
        role=ActorRole.RESTAURANT.value,
        name="rest",
        lat=12.97,
        lng=77.59,
    )
    order = Order(
        id=uuid.uuid4(),
        customer_id=customer.id,
        restaurant_id=restaurant.id,
        status=OrderStatus.PLACED.value,
        payment_status=PaymentStatus.PENDING.value,
        total=Decimal(total),
        items=[{"name": "Thali", "qty": 1, "unit_price": total}],
        dropoff_lat=12.97,
        dropoff_lng=77.59,
        idempotency_key=f"pay-test-{uuid.uuid4()}",
        request_hash="hash",
    )
    created_actor_ids.extend([customer.id, restaurant.id])
    created_order_ids.append(order.id)
    async with session_factory() as session:
        session.add_all([customer, restaurant, order])
        await session.commit()
    return customer, restaurant, order


async def test_webhook_rejects_forged_tampered_replayed_and_missing_secret(
    live_db,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session_factory, actor_ids, order_ids = live_db
    _, _, order = await _seed_order(session_factory, actor_ids, order_ids)
    body = json.dumps(
        {
            "id": f"evt_{uuid.uuid4()}",
            "type": "payment.succeeded",
            "data": {"order_id": str(order.id), "amount": 250.00},
        }
    ).encode("utf-8")

    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            missing_hdr = await client.post("/api/payments/webhook", content=body)
            forged = await client.post(
                "/api/payments/webhook",
                content=body,
                headers=_signed_headers(body, secret="wrong_secret"),
            )
            # Valid signature for original bytes, then mutate one space in body
            tampered_headers = _signed_headers(body)
            tampered = await client.post(
                "/api/payments/webhook",
                content=body + b" ",
                headers=tampered_headers,
            )
            expired = await client.post(
                "/api/payments/webhook",
                content=body,
                headers=_signed_headers(body, ts=int(time.time()) - 600),
            )
            future = await client.post(
                "/api/payments/webhook",
                content=body,
                headers=_signed_headers(body, ts=int(time.time()) + 600),
            )
            monkeypatch.setattr(settings, "payment_webhook_secret", "")
            no_secret = await client.post(
                "/api/payments/webhook",
                content=body,
                headers=_signed_headers(body),
            )

    assert missing_hdr.status_code == 401
    assert forged.status_code == 401
    assert tampered.status_code == 401
    assert expired.status_code == 401
    assert expired.json()["error"]["code"] == "WEBHOOK_TIMESTAMP_OUT_OF_RANGE"
    assert future.status_code == 401
    assert no_secret.status_code == 500
    assert no_secret.json()["error"]["code"] == "WEBHOOK_SECRET_NOT_CONFIGURED"


async def test_webhook_amount_mismatch_rejected_and_paid_unlocks_accept(live_db) -> None:
    session_factory, actor_ids, order_ids = live_db
    _, restaurant, order = await _seed_order(session_factory, actor_ids, order_ids, total="250.00")
    rest_token = create_access_token(restaurant.id, ActorRole.RESTAURANT)

    bad_amount_body = json.dumps(
        {
            "id": f"evt_bad_{uuid.uuid4()}",
            "type": "payment.succeeded",
            "data": {"order_id": str(order.id), "amount": 100.00},
        }
    ).encode("utf-8")
    good_body = json.dumps(
        {
            "id": f"evt_ok_{uuid.uuid4()}",
            "type": "payment.succeeded",
            "data": {"order_id": str(order.id), "amount": 250.00},
        }
    ).encode("utf-8")
    late_fail_body = json.dumps(
        {
            "id": f"evt_fail_{uuid.uuid4()}",
            "type": "payment.failed",
            "data": {"order_id": str(order.id), "amount": 250.00},
        }
    ).encode("utf-8")

    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # Accept before payment -> 409 PAYMENT_REQUIRED
            early_accept = await client.post(
                f"/api/orders/{order.id}/status",
                json={"status": "ACCEPTED"},
                headers={"Authorization": f"Bearer {rest_token}"},
            )
            assert early_accept.status_code == 409
            assert early_accept.json()["error"]["code"] == "PAYMENT_REQUIRED"

            # Wrong amount -> 400 AMOUNT_MISMATCH
            bad = await client.post(
                "/api/payments/webhook",
                content=bad_amount_body,
                headers=_signed_headers(bad_amount_body),
            )
            assert bad.status_code == 400
            assert bad.json()["error"]["code"] == "AMOUNT_MISMATCH"

            # Valid payment webhook -> 200 processed
            ok = await client.post(
                "/api/payments/webhook",
                content=good_body,
                headers=_signed_headers(good_body),
            )
            assert ok.status_code == 200
            assert ok.json()["status"] == "processed"
            assert ok.json()["payment_status"] == "SUCCEEDED"

            # Duplicate replay inside window -> 200 duplicate (NOT 409)
            dup = await client.post(
                "/api/payments/webhook",
                content=good_body,
                headers=_signed_headers(good_body),
            )
            assert dup.status_code == 200
            assert dup.json()["status"] == "duplicate"

            # Late payment.failed must not downgrade SUCCEEDED
            late_fail = await client.post(
                "/api/payments/webhook",
                content=late_fail_body,
                headers=_signed_headers(late_fail_body),
            )
            assert late_fail.status_code == 200
            assert late_fail.json()["status"] == "ignored"
            assert late_fail.json()["payment_status"] == "SUCCEEDED"

            # Now restaurant can ACCEPT the order
            accepted = await client.post(
                f"/api/orders/{order.id}/status",
                json={"status": "ACCEPTED"},
                headers={"Authorization": f"Bearer {rest_token}"},
            )
            assert accepted.status_code == 200
            assert accepted.json()["status"] == "ACCEPTED"


async def test_concurrent_duplicate_webhooks_process_once(live_db) -> None:
    session_factory, actor_ids, order_ids = live_db
    _, _, order = await _seed_order(session_factory, actor_ids, order_ids, total="199.50")
    event_id = f"evt_race_{uuid.uuid4()}"
    body = json.dumps(
        {
            "id": event_id,
            "type": "payment.succeeded",
            "data": {"order_id": str(order.id), "amount": 199.50},
        }
    ).encode("utf-8")
    headers = _signed_headers(body)

    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            responses = await asyncio.gather(
                *[
                    client.post("/api/payments/webhook", content=body, headers=headers)
                    for _ in range(5)
                ]
            )

    assert all(r.status_code == 200 for r in responses)
    statuses = sorted(r.json()["status"] for r in responses)
    assert statuses == ["duplicate", "duplicate", "duplicate", "duplicate", "processed"]

    async with session_factory() as session:
        events = (
            await session.scalars(select(PaymentEvent).where(PaymentEvent.order_id == order.id))
        ).all()
        assert len(events) == 1
