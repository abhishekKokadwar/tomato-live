"""Unit and live Postgres+Redis tests for M7 (grounded AI support + ops delays)."""

import uuid
from datetime import UTC, datetime, timedelta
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
from app.models.dispatch import DispatchJob, DispatchJobStatus, DispatchOffer, OfferStatus
from app.models.order import Order, PaymentStatus
from app.services.location_store import remove_rider_locations, update_rider_location
from app.services.support import (
    _try_llm_answer,
    compose_grounded_answer,
    tool_classify_delay_reason,
)


def test_delay_classifier_and_answer_composer_unit() -> None:
    """Unit test: deterministic ops labels match real status/payment/dispatch/GPS facts."""
    base_order = {
        "order_id": "ord-1",
        "status": "PLACED",
        "payment_status": "PENDING",
        "minutes_in_current_status": 2.0,
    }
    empty_dispatch = {
        "job_status": None,
        "attempts": 0,
        "total_offers": 0,
        "pending_offers": 0,
        "expired_offers": 0,
        "accepted_offers": 0,
    }
    no_rider = {
        "rider_assigned": False,
        "rider_online": None,
        "eta_seconds": None,
        "remaining_km": None,
        "eta_target": None,
    }

    assert tool_classify_delay_reason(
        order_info=base_order,
        dispatch_info=empty_dispatch,
        rider_info=no_rider,
    ) == {"delay_reason": "PAYMENT_PENDING", "is_delayed": True}

    ready_expired = tool_classify_delay_reason(
        order_info={**base_order, "status": "READY", "payment_status": "SUCCEEDED"},
        dispatch_info={**empty_dispatch, "attempts": 2, "expired_offers": 2},
        rider_info=no_rider,
    )
    assert ready_expired == {"delay_reason": "OFFER_TIMED_OUT", "is_delayed": True}

    answer = compose_grounded_answer(
        order_info={**base_order, "status": "READY", "payment_status": "SUCCEEDED"},
        dispatch_info={**empty_dispatch, "attempts": 2, "expired_offers": 2},
        rider_info=no_rider,
        delay_info=ready_expired,
    )
    assert "READY" in answer
    assert "2 offer(s) timed out" in answer

    # Assigned rider silent > 60s -> RIDER_SIGNAL_LOST.
    assert tool_classify_delay_reason(
        order_info={**base_order, "status": "PICKED_UP", "payment_status": "SUCCEEDED"},
        dispatch_info={**empty_dispatch, "accepted_offers": 1},
        rider_info={**no_rider, "rider_assigned": True, "rider_online": False},
    ) == {"delay_reason": "RIDER_SIGNAL_LOST", "is_delayed": True}

    # Kitchen prep past threshold -> KITCHEN_PREP_DELAY.
    assert tool_classify_delay_reason(
        order_info={
            **base_order,
            "status": "ACCEPTED",
            "payment_status": "SUCCEEDED",
            "minutes_in_current_status": 20.0,
        },
        dispatch_info=empty_dispatch,
        rider_info=no_rider,
        prep_delay_minutes=15,
    ) == {"delay_reason": "KITCHEN_PREP_DELAY", "is_delayed": True}


async def test_llm_guard_rejects_hallucinated_status_unit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unit test: LLM output that drops/invents status falls back to None (deterministic)."""
    monkeypatch.setattr(settings, "openai_api_key", "sk-test-fake-key")

    class _FakeResp:
        def raise_for_status(self):
            return None

        def json(self):
            return {"choices": [{"message": {"content": "Your food is DELIVERED and at your door."}}]}

    class _FakeClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def post(self, *args, **kwargs):
            return _FakeResp()

    monkeypatch.setattr("app.services.support.httpx.AsyncClient", _FakeClient)

    result = await _try_llm_answer(
        question="Where is my order?",
        tool_outputs={"get_order_status": {"status": "READY"}},
        real_status="READY",
    )
    assert result is None


@pytest.fixture
async def live_env(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(settings, "openai_api_key", "")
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


async def test_support_ask_grounded_tools_idor_and_ops_delays_live(live_env) -> None:
    """Integration test: real DB/Redis tool traces, 403 cross-customer guard, and ops endpoint."""
    session_factory, redis, actor_ids, order_ids, rider_redis_ids = live_env
    now = datetime.now(UTC)

    cust_a = Actor(id=uuid.uuid4(), role="customer", name="ca", lat=12.99, lng=77.59)
    cust_b = Actor(id=uuid.uuid4(), role="customer", name="cb", lat=12.99, lng=77.59)
    restaurant = Actor(id=uuid.uuid4(), role="restaurant", name="r1", lat=12.97, lng=77.59)
    rider_1 = Actor(id=uuid.uuid4(), role="rider", name="r1", capacity=2, active_load=0)
    rider_2 = Actor(id=uuid.uuid4(), role="rider", name="r2", capacity=2, active_load=1)
    admin = Actor(id=uuid.uuid4(), role="admin", name="adm")
    actor_ids.extend([cust_a.id, cust_b.id, restaurant.id, rider_1.id, rider_2.id, admin.id])
    rider_redis_ids.extend([str(rider_1.id), str(rider_2.id)])

    # Order A: READY, unassigned, 2 expired offers -> OFFER_TIMED_OUT.
    order_a = Order(
        id=uuid.uuid4(),
        customer_id=cust_a.id,
        restaurant_id=restaurant.id,
        rider_id=None,
        status="READY",
        payment_status=PaymentStatus.SUCCEEDED.value,
        total=Decimal("220.00"),
        items=[{"name": "Dosa", "qty": 2, "unit_price": "110.00"}],
        dropoff_lat=12.99,
        dropoff_lng=77.59,
        idempotency_key=f"sup-a-{uuid.uuid4()}",
        request_hash="h1",
        created_at=now - timedelta(minutes=10),
        updated_at=now - timedelta(minutes=4),
    )
    # Order B: PICKED_UP with rider silent > 60s -> RIDER_SIGNAL_LOST.
    order_b = Order(
        id=uuid.uuid4(),
        customer_id=cust_b.id,
        restaurant_id=restaurant.id,
        rider_id=rider_2.id,
        status="PICKED_UP",
        payment_status=PaymentStatus.SUCCEEDED.value,
        total=Decimal("150.00"),
        items=[{"name": "Idli", "qty": 3, "unit_price": "50.00"}],
        dropoff_lat=12.99,
        dropoff_lng=77.59,
        idempotency_key=f"sup-b-{uuid.uuid4()}",
        request_hash="h2",
        created_at=now - timedelta(minutes=15),
        updated_at=now - timedelta(minutes=5),
    )
    order_ids.extend([order_a.id, order_b.id])

    async with session_factory() as session:
        session.add_all([cust_a, cust_b, restaurant, rider_1, rider_2, admin])
        session.add_all([order_a, order_b])
        await session.flush()
        session.add(
            DispatchJob(
                order_id=order_a.id,
                status=DispatchJobStatus.PENDING.value,
                attempts=2,
                next_run_at=now,
            )
        )
        session.add_all(
            [
                DispatchOffer(
                    order_id=order_a.id,
                    rider_id=rider_1.id,
                    status=OfferStatus.EXPIRED.value,
                    expires_at=now - timedelta(minutes=2),
                ),
                DispatchOffer(
                    order_id=order_a.id,
                    rider_id=rider_2.id,
                    status=OfferStatus.EXPIRED.value,
                    expires_at=now - timedelta(minutes=1),
                ),
            ]
        )
        await session.commit()

    # Rider 2 last pinged 120s ago -> offline -> RIDER_SIGNAL_LOST.
    await update_rider_location(
        redis, rider_id=rider_2.id, lat=12.98, lng=77.59, now_ts=(now - timedelta(seconds=120)).timestamp()
    )

    token_a = create_access_token(cust_a.id, ActorRole.CUSTOMER)
    token_b = create_access_token(cust_b.id, ActorRole.CUSTOMER)
    token_admin = create_access_token(admin.id, ActorRole.ADMIN)

    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # Customer A omits order_id -> resolves Order A automatically.
            ask_a = await client.post(
                "/api/support/ask",
                json={"question": "Why is my order late?"},
                headers={"Authorization": f"Bearer {token_a}"},
            )
            assert ask_a.status_code == 200
            body_a = ask_a.json()
            assert body_a["order_id"] == str(order_a.id)
            assert body_a["status"] == "READY"
            assert body_a["delay_reason"] == "OFFER_TIMED_OUT"
            assert body_a["is_delayed"] is True
            assert body_a["grounded_by"] == "deterministic_tools"
            assert "2 offer(s) timed out" in body_a["answer"]
            assert [t["tool"] for t in body_a["tool_calls"]] == [
                "get_order_status",
                "get_dispatch_history",
                "get_rider_eta",
                "classify_delay_reason",
            ]

            # Cross-customer guard: Customer A cannot query Customer B's order.
            spy = await client.post(
                "/api/support/ask",
                json={"question": "Where is this order?", "order_id": str(order_b.id)},
                headers={"Authorization": f"Bearer {token_a}"},
            )
            assert spy.status_code == 403

            # Customer B sees RIDER_SIGNAL_LOST from real Redis freshness check.
            ask_b = await client.post(
                "/api/support/ask",
                json={"question": "Where is my order?", "order_id": str(order_b.id)},
                headers={"Authorization": f"Bearer {token_b}"},
            )
            assert ask_b.status_code == 200
            assert ask_b.json()["delay_reason"] == "RIDER_SIGNAL_LOST"

            # Non-admin blocked from ops delays dashboard.
            non_admin = await client.get(
                "/api/support/ops/delays",
                headers={"Authorization": f"Bearer {token_a}"},
            )
            assert non_admin.status_code == 403

            # Admin sees both classified orders in ops summary.
            ops = await client.get(
                "/api/support/ops/delays",
                headers={"Authorization": f"Bearer {token_admin}"},
            )
            assert ops.status_code == 200
            ops_orders = {o["order_id"]: o["delay_reason"] for o in ops.json()["orders"]}
            assert ops_orders[str(order_a.id)] == "OFFER_TIMED_OUT"
            assert ops_orders[str(order_b.id)] == "RIDER_SIGNAL_LOST"
