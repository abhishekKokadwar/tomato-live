import asyncio
import uuid
from decimal import Decimal

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import settings
from app.core.errors import AppError
from app.core.security import ActorRole, create_access_token
from app.infra.db import get_db
from app.main import app, lifespan
from app.models.actor import Actor
from app.models.order import Order, OrderStatus, PaymentStatus
from app.services.order_state import validate_transition


def test_state_machine_legal_and_illegal_transitions() -> None:
    # Unpaid ACCEPTED -> 409 PAYMENT_REQUIRED
    with pytest.raises(AppError) as exc_info:
        validate_transition(
            current_status=OrderStatus.PLACED,
            target_status=OrderStatus.ACCEPTED,
            payment_status=PaymentStatus.PENDING,
            actor_role=ActorRole.RESTAURANT,
            is_owner_customer=False,
            is_owner_restaurant=True,
            is_assigned_rider=False,
        )
    assert exc_info.value.status_code == 409
    assert exc_info.value.code == "PAYMENT_REQUIRED"

    # Paid ACCEPTED -> allowed
    validate_transition(
        current_status=OrderStatus.PLACED,
        target_status=OrderStatus.ACCEPTED,
        payment_status=PaymentStatus.SUCCEEDED,
        actor_role=ActorRole.RESTAURANT,
        is_owner_customer=False,
        is_owner_restaurant=True,
        is_assigned_rider=False,
    )

    # Skipping states (PLACED -> DELIVERED) by admin -> 409 INVALID_TRANSITION
    with pytest.raises(AppError) as exc_info:
        validate_transition(
            current_status=OrderStatus.PLACED,
            target_status=OrderStatus.DELIVERED,
            payment_status=PaymentStatus.SUCCEEDED,
            actor_role=ActorRole.ADMIN,
            is_owner_customer=False,
            is_owner_restaurant=False,
            is_assigned_rider=False,
        )
    assert exc_info.value.status_code == 409
    assert exc_info.value.code == "INVALID_TRANSITION"

    # Customer trying to mark DELIVERED -> 403 FORBIDDEN (auth checked before state)
    with pytest.raises(AppError) as exc_info:
        validate_transition(
            current_status=OrderStatus.PLACED,
            target_status=OrderStatus.DELIVERED,
            payment_status=PaymentStatus.PENDING,
            actor_role=ActorRole.CUSTOMER,
            is_owner_customer=True,
            is_owner_restaurant=False,
            is_assigned_rider=False,
        )
    assert exc_info.value.status_code == 403

    # Option B: customer cannot cancel READY (409), restaurant can cancel READY
    with pytest.raises(AppError) as exc_info:
        validate_transition(
            current_status=OrderStatus.READY,
            target_status=OrderStatus.CANCELLED,
            payment_status=PaymentStatus.SUCCEEDED,
            actor_role=ActorRole.CUSTOMER,
            is_owner_customer=True,
            is_owner_restaurant=False,
            is_assigned_rider=False,
        )
    assert exc_info.value.status_code == 409
    assert exc_info.value.code == "CANNOT_CANCEL_READY"

    validate_transition(
        current_status=OrderStatus.ACCEPTED,
        target_status=OrderStatus.CANCELLED,
        payment_status=PaymentStatus.SUCCEEDED,
        actor_role=ActorRole.CUSTOMER,
        is_owner_customer=True,
        is_owner_restaurant=False,
        is_assigned_rider=False,
    )
    validate_transition(
        current_status=OrderStatus.READY,
        target_status=OrderStatus.CANCELLED,
        payment_status=PaymentStatus.SUCCEEDED,
        actor_role=ActorRole.RESTAURANT,
        is_owner_customer=False,
        is_owner_restaurant=True,
        is_assigned_rider=False,
    )
    with pytest.raises(AppError) as exc_info:
        validate_transition(
            current_status=OrderStatus.PICKED_UP,
            target_status=OrderStatus.CANCELLED,
            payment_status=PaymentStatus.SUCCEEDED,
            actor_role=ActorRole.RESTAURANT,
            is_owner_customer=False,
            is_owner_restaurant=True,
            is_assigned_rider=False,
        )
    assert exc_info.value.status_code == 409


@pytest.fixture
async def live_db():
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
                await cleanup.execute(
                    delete(Order).where(
                        (Order.customer_id.in_(created_actor_ids))
                        | (Order.restaurant_id.in_(created_actor_ids))
                    )
                )
                await cleanup.execute(delete(Actor).where(Actor.id.in_(created_actor_ids)))
                await cleanup.commit()
        await test_engine.dispose()


async def _seed_actors(session_factory, created_actor_ids: list[uuid.UUID]):
    customer_a = Actor(
        id=uuid.uuid4(),
        role=ActorRole.CUSTOMER.value,
        name="customer-a",
        lat=12.9716,
        lng=77.5946,
    )
    customer_b = Actor(
        id=uuid.uuid4(),
        role=ActorRole.CUSTOMER.value,
        name="customer-b",
        lat=12.9720,
        lng=77.5950,
    )
    restaurant = Actor(
        id=uuid.uuid4(),
        role=ActorRole.RESTAURANT.value,
        name="restaurant-1",
        lat=12.9700,
        lng=77.5900,
    )
    rider = Actor(
        id=uuid.uuid4(),
        role=ActorRole.RIDER.value,
        name="rider-1",
        capacity=2,
        active_load=0,
        lat=12.9705,
        lng=77.5905,
    )
    actors = [customer_a, customer_b, restaurant, rider]
    created_actor_ids.extend(a.id for a in actors)
    async with session_factory() as session:
        session.add_all(actors)
        await session.commit()
    return customer_a, customer_b, restaurant, rider


async def test_order_creation_decimal_total_idempotency_and_idor(live_db) -> None:
    session_factory, created_actor_ids = live_db
    customer_a, customer_b, restaurant, _ = await _seed_actors(session_factory, created_actor_ids)
    token_a = create_access_token(customer_a.id, ActorRole.CUSTOMER)
    token_b = create_access_token(customer_b.id, ActorRole.CUSTOMER)

    payload = {
        "restaurant_id": str(restaurant.id),
        "items": [
            {"name": "Chai", "qty": 1, "unit_price": "0.10"},
            {"name": "Biscuit", "qty": 1, "unit_price": "0.20"},
        ],
    }

    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # Missing Idempotency-Key -> 400
            missing_key = await client.post(
                "/api/orders",
                json=payload,
                headers={"Authorization": f"Bearer {token_a}"},
            )
            assert missing_key.status_code == 400
            assert missing_key.json()["error"]["code"] == "MISSING_IDEMPOTENCY_KEY"

            # First create -> 201 and exact 0.30 (not 0.30000000000000004)
            created = await client.post(
                "/api/orders",
                json=payload,
                headers={"Authorization": f"Bearer {token_a}", "Idempotency-Key": "order-key-1"},
            )
            assert created.status_code == 201
            order_data = created.json()
            assert order_data["status"] == "PLACED"
            assert order_data["payment_status"] == "PENDING"
            assert order_data["total"] == 0.3

            # Same customer, same key, same body -> 200 with identical order ID
            replay = await client.post(
                "/api/orders",
                json=payload,
                headers={"Authorization": f"Bearer {token_a}", "Idempotency-Key": "order-key-1"},
            )
            assert replay.status_code == 200
            assert replay.json()["id"] == order_data["id"]

            # Same key, different body -> 409 IDEMPOTENCY_KEY_REUSED
            modified_payload = {
                "restaurant_id": str(restaurant.id),
                "items": [{"name": "Biryani", "qty": 2, "unit_price": "250.00"}],
            }
            reused = await client.post(
                "/api/orders",
                json=modified_payload,
                headers={"Authorization": f"Bearer {token_a}", "Idempotency-Key": "order-key-1"},
            )
            assert reused.status_code == 409
            assert reused.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"

            # Different customer can use the same key independently
            other = await client.post(
                "/api/orders",
                json=payload,
                headers={"Authorization": f"Bearer {token_b}", "Idempotency-Key": "order-key-1"},
            )
            assert other.status_code == 201
            assert other.json()["id"] != order_data["id"]

            # IDOR check: customer B cannot read customer A's order
            spy = await client.get(
                f"/api/orders/{order_data['id']}",
                headers={"Authorization": f"Bearer {token_b}"},
            )
            assert spy.status_code == 403

    # Verify PostgreSQL stored exact Decimal("0.30")
    async with session_factory() as session:
        stored = await session.scalar(select(Order).where(Order.id == uuid.UUID(order_data["id"])))
        assert stored is not None
        assert stored.total == Decimal("0.30")


async def test_concurrent_idempotent_order_creation_creates_exactly_one_row(live_db) -> None:
    session_factory, created_actor_ids = live_db
    customer_a, _, restaurant, _ = await _seed_actors(session_factory, created_actor_ids)
    token_a = create_access_token(customer_a.id, ActorRole.CUSTOMER)
    payload = {
        "restaurant_id": str(restaurant.id),
        "items": [{"name": "Masala Dosa", "qty": 2, "unit_price": "120.50"}],
    }
    headers = {"Authorization": f"Bearer {token_a}", "Idempotency-Key": "race-key-99"}

    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            responses = await asyncio.gather(
                *[client.post("/api/orders", json=payload, headers=headers) for _ in range(5)]
            )

    codes = sorted(r.status_code for r in responses)
    order_ids = {r.json()["id"] for r in responses}
    assert codes == [200, 200, 200, 200, 201]
    assert len(order_ids) == 1

    async with session_factory() as session:
        rows = (
            await session.scalars(select(Order).where(Order.customer_id == customer_a.id))
        ).all()
        assert len(rows) == 1


async def test_concurrent_cancel_vs_pickup_serializes_with_row_lock(live_db) -> None:
    session_factory, created_actor_ids = live_db
    customer_a, _, restaurant, rider = await _seed_actors(session_factory, created_actor_ids)
    token_restaurant = create_access_token(restaurant.id, ActorRole.RESTAURANT)
    token_rider = create_access_token(rider.id, ActorRole.RIDER)

    order = Order(
        id=uuid.uuid4(),
        customer_id=customer_a.id,
        restaurant_id=restaurant.id,
        rider_id=rider.id,
        status=OrderStatus.READY.value,
        payment_status=PaymentStatus.SUCCEEDED.value,
        total=Decimal("240.00"),
        items=[{"name": "Paneer Roll", "qty": 2, "unit_price": "120.00"}],
        dropoff_lat=12.9716,
        dropoff_lng=77.5946,
        idempotency_key="lock-race-1",
        request_hash="abc",
    )
    async with session_factory() as session:
        session.add(order)
        await session.commit()

    async with lifespan(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            cancel_resp, pickup_resp = await asyncio.gather(
                client.post(
                    f"/api/orders/{order.id}/status",
                    json={"status": "CANCELLED"},
                    headers={"Authorization": f"Bearer {token_restaurant}"},
                ),
                client.post(
                    f"/api/orders/{order.id}/status",
                    json={"status": "PICKED_UP"},
                    headers={"Authorization": f"Bearer {token_rider}"},
                ),
            )

    codes = sorted([cancel_resp.status_code, pickup_resp.status_code])
    assert codes == [200, 409]

    async with session_factory() as session:
        final_order = await session.scalar(select(Order).where(Order.id == order.id))
        assert final_order is not None
        assert final_order.status in (OrderStatus.CANCELLED.value, OrderStatus.PICKED_UP.value)
