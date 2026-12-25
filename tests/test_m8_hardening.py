"""Tests for batching, surge, dispatch give-up, rate limiting, and edge-case fixes."""

import asyncio
import json
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from redis.asyncio.client import PubSub
from sqlalchemy import select, update

from app.core.config import settings
from app.core.errors import AppError
from app.core.security import ActorRole, create_access_token
from app.infra.redis_client import create_redis_client
from app.main import app, lifespan
from app.models.actor import Actor
from app.models.dispatch import DispatchJob, DispatchJobStatus, DispatchOffer
from app.models.order import Order
from app.services import support
from app.services.dispatch import (
    accept_offer,
    enqueue_dispatch_job,
    requeue_exhausted_job,
    run_dispatch_tick,
)
from app.services.location_store import update_rider_location
from tests.test_m5_dispatch import _make_order, live_env  # noqa: F401


def _client() -> AsyncClient:
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


def _auth(actor_id: uuid.UUID, role: ActorRole) -> dict[str, str]:
    return {"Authorization": f"Bearer {create_access_token(actor_id, role)}"}


async def _seed(env, *, lat, rider_lngs, orders, capacity=2, now, dropoffs=None):
    """One restaurant at (lat, 0), riders at (lat, lng), and N queued READY orders."""
    session_factory, redis, actor_ids, order_ids, rider_redis_ids = env
    customer = Actor(id=uuid.uuid4(), role="customer", name="c", lat=lat, lng=0.0)
    restaurant = Actor(id=uuid.uuid4(), role="restaurant", name="r", lat=lat, lng=0.0)
    riders = [
        Actor(id=uuid.uuid4(), role="rider", name=f"r{i}", capacity=capacity, active_load=0)
        for i in range(len(rider_lngs))
    ]
    actor_ids.extend([customer.id, restaurant.id, *(r.id for r in riders)])
    rider_redis_ids.extend(str(r.id) for r in riders)
    made = []
    async with session_factory() as session:
        session.add_all([customer, restaurant, *riders])
        await session.flush()
        for i in range(orders):
            drop_lat, drop_lng = dropoffs[i] if dropoffs else (lat, 0.0)
            order = await _make_order(
                session, customer.id, restaurant.id, drop_lat, drop_lng, "READY"
            )
            order_ids.append(order.id)
            await session.flush()
            await enqueue_dispatch_job(session, order.id, now=now + timedelta(milliseconds=i))
            made.append(order)
        await session.commit()
    for rider, lng in zip(riders, rider_lngs, strict=True):
        await update_rider_location(
            redis, rider_id=rider.id, lat=lat, lng=lng, now_ts=now.timestamp()
        )
    return restaurant, riders, made


async def _offer_for(session_factory, order_id) -> DispatchOffer | None:
    async with session_factory() as session:
        return await session.scalar(
            select(DispatchOffer)
            .where(DispatchOffer.order_id == order_id)
            .order_by(DispatchOffer.created_at.desc())
        )


@pytest.mark.parametrize(("second_dropoff", "expect_batched"), [((10.005, 0.0), True), ((10.04, 0.0), False)])
async def test_batching_prefers_rider_already_going_there_live(
    live_env, second_dropoff, expect_batched  # noqa: F811
) -> None:
    """A rider holding a nearby-dropoff order wins over a closer rider; a far dropoff does not."""
    session_factory, redis, *_ = live_env
    now = datetime.now(UTC)
    _, (rider_a, rider_b), (first, second) = await _seed(
        live_env, lat=10.0, rider_lngs=[0.002, 0.004], orders=2, now=now,
        dropoffs=[(10.0, 0.0), second_dropoff],
    )
    await run_dispatch_tick(session_factory, redis, now=now, max_items=1)
    offer = await _offer_for(session_factory, first.id)
    assert offer.rider_id == rider_a.id and offer.assignment_reason == "NEAREST"
    async with session_factory() as session:
        await accept_offer(session, rider_id=rider_a.id, offer_id=offer.id, now=now)

    # rider_a drifts away, so rider_b is now the nearest one.
    await update_rider_location(
        redis, rider_id=rider_a.id, lat=10.0, lng=0.01, now_ts=now.timestamp()
    )
    await run_dispatch_tick(session_factory, redis, now=now + timedelta(seconds=1))
    offer = await _offer_for(session_factory, second.id)
    if expect_batched:
        assert (offer.rider_id, offer.assignment_reason) == (rider_a.id, "BATCHED")
    else:
        assert (offer.rider_id, offer.assignment_reason) == (rider_b.id, "NEAREST")


@pytest.mark.parametrize(("orders", "expect_offer"), [(1, False), (3, True)])
async def test_surge_widens_radius_only_when_orders_pile_up_live(
    live_env, orders, expect_offer  # noqa: F811
) -> None:
    """A rider ~7.7 km away is out of the 5 km radius until 3 orders are waiting."""
    session_factory, redis, *_ = live_env
    now = datetime.now(UTC)
    _, _, made = await _seed(live_env, lat=20.0, rider_lngs=[0.074], orders=orders, now=now)
    await run_dispatch_tick(session_factory, redis, now=now + timedelta(seconds=1), max_items=1)
    offer = await _offer_for(session_factory, made[0].id)
    if expect_offer:
        assert offer is not None and offer.assignment_reason == "SURGE"
    else:
        assert offer is None


async def test_unclaimed_order_is_parked_then_requeued_live(live_env) -> None:  # noqa: F811
    """After the max age a job stops taking riders until ops requeues it."""
    session_factory, redis, *_ = live_env
    now = datetime.now(UTC)
    old = now - timedelta(minutes=settings.dispatch_max_age_minutes + 1)
    _, (rider,), (order,) = await _seed(live_env, lat=30.0, rider_lngs=[0.001], orders=1, now=old)
    await update_rider_location(
        redis, rider_id=rider.id, lat=30.0, lng=0.001, now_ts=now.timestamp()
    )
    await run_dispatch_tick(session_factory, redis, now=now)
    assert await _offer_for(session_factory, order.id) is None

    async with session_factory() as session:
        job = await session.scalar(select(DispatchJob).where(DispatchJob.order_id == order.id))
        assert job.status == DispatchJobStatus.EXHAUSTED.value
        history = await support.tool_get_dispatch_history(session, order_id=order.id)
        delay = support.tool_classify_delay_reason(
            order_info={"status": "READY", "payment_status": "SUCCEEDED", "minutes_in_current_status": 11},
            dispatch_info=history,
            rider_info={"rider_assigned": False, "rider_online": None},
        )
        assert delay == {"delay_reason": "DISPATCH_EXHAUSTED", "is_delayed": True}
        await session.rollback()
        await requeue_exhausted_job(session, order.id)
        with pytest.raises(AppError):
            await requeue_exhausted_job(session, order.id)

    await run_dispatch_tick(session_factory, redis)
    offer = await _offer_for(session_factory, order.id)
    assert offer is not None and offer.rider_id == rider.id


async def test_track_sees_status_change_during_connect_live(
    live_env, monkeypatch  # noqa: F811
) -> None:
    """Regression: a change between the first read and SUBSCRIBE must not be lost."""
    session_factory, *_ = live_env
    restaurant, _, (order,) = await _seed(
        live_env, lat=40.0, rider_lngs=[], orders=1, now=datetime.now(UTC)
    )
    real_subscribe = PubSub.subscribe

    async def cancel_then_subscribe(self, *args, **kwargs):
        async with session_factory() as session:
            await session.execute(
                update(Order).where(Order.id == order.id).values(status="CANCELLED")
            )
            await session.commit()
        return await real_subscribe(self, *args, **kwargs)

    monkeypatch.setattr(PubSub, "subscribe", cancel_then_subscribe)
    async with lifespan(app), _client() as client:
        # Without the re-read the stream says READY and never ends.
        resp = await asyncio.wait_for(
            client.get(
                f"/api/orders/{order.id}/track",
                headers=_auth(restaurant.id, ActorRole.RESTAURANT),
            ),
            timeout=5,
        )
    data = json.loads(resp.text.split("data: ", 1)[1].split("\n", 1)[0])
    assert data["status"] == "CANCELLED"


async def test_admin_cannot_force_pickup_without_a_rider_live(live_env) -> None:  # noqa: F811
    """Forcing PICKED_UP would strand the reserved slot on the pending offer."""
    _, _, (order,) = await _seed(
        live_env, lat=50.0, rider_lngs=[], orders=1, now=datetime.now(UTC)
    )
    async with lifespan(app), _client() as client:
        resp = await client.post(
            f"/api/orders/{order.id}/status",
            json={"status": "PICKED_UP"},
            headers=_auth(uuid.uuid4(), ActorRole.ADMIN),
        )
    assert resp.status_code == 409 and resp.json()["error"]["code"] == "NO_RIDER_ASSIGNED"


async def test_inputs_the_datastores_cannot_hold_are_422_live(live_env) -> None:  # noqa: F811
    restaurant, _, (order,) = await _seed(
        live_env, lat=60.0, rider_lngs=[], orders=1, now=datetime.now(UTC)
    )
    customer = _auth(order.customer_id, ActorRole.CUSTOMER)
    rider_id = uuid.uuid4()

    async def create(client, **item):
        return await client.post(
            "/api/orders",
            json={"restaurant_id": str(restaurant.id), "items": [{"name": "Dosa", **item}]},
            headers={**customer, "Idempotency-Key": uuid.uuid4().hex},
        )

    async with lifespan(app), _client() as client:
        polar = await client.post(
            f"/api/riders/{rider_id}/location",
            json={"lat": 89, "lng": 0},
            headers=_auth(rider_id, ActorRole.RIDER),
        )
        overflow = await create(client, qty=100, unit_price="99999999.99")
        nul = await create(client, name="a\x00b", qty=1, unit_price="1.00")
    assert [polar.status_code, overflow.status_code, nul.status_code] == [422, 422, 422]


async def test_rate_limit_returns_429_with_retry_after_live(monkeypatch) -> None:
    monkeypatch.setattr(settings, "rate_limit_enabled", True)
    monkeypatch.setattr(settings, "rate_limit_location_per_minute", 3)
    rider_id, other_id = uuid.uuid4(), uuid.uuid4()
    async with lifespan(app), _client() as client:

        async def ping(rid):
            return await client.post(
                f"/api/riders/{rid}/location",
                json={"lat": 1, "lng": 1},
                headers=_auth(rid, ActorRole.RIDER),
            )

        # 7 calls beat a limit of 3 even if the minute rolls over halfway through.
        responses = [await ping(rider_id) for _ in range(7)]
        other = await ping(other_id)
    limited = [r for r in responses if r.status_code == 429]
    assert limited and responses[0].status_code == 200
    assert limited[0].json()["error"]["code"] == "RATE_LIMITED"
    assert int(limited[0].headers["retry-after"]) > 0
    assert other.status_code == 200  # Limits are per actor.

    redis = create_redis_client()
    await redis.zrem("riders:geo", str(rider_id), str(other_id))
    await redis.zrem("riders:last_seen", str(rider_id), str(other_id))
    await redis.aclose()


async def test_llm_reply_naming_two_statuses_is_rejected_unit(monkeypatch) -> None:
    """Containing the real status is not enough if the reply also claims another one."""
    monkeypatch.setattr(settings, "llm_api_key", "sk-test-fake-key")
    replies = iter(["It is READY, in fact already DELIVERED.", "It is READY, delivered soon."])

    class FakeResponse:
        def raise_for_status(self):
            return None

        def json(self):
            return {"choices": [{"message": {"content": next(replies)}}]}

    async def fake_post(self, *args, **kwargs):
        return FakeResponse()

    monkeypatch.setattr(support.httpx.AsyncClient, "post", fake_post)

    async def ask():
        return await support._try_llm_answer(
            question="where?", tool_outputs={}, real_status="READY"
        )

    assert await ask() is None
    assert await ask() == "It is READY, delivered soon."


async def test_prices_come_from_the_menu_live(live_env, monkeypatch) -> None:  # noqa: F811
    """The menu decides the price; tampered, sold-out, and unknown items are refused."""
    restaurant, _, (order,) = await _seed(
        live_env, lat=70.0, rider_lngs=[], orders=1, now=datetime.now(UTC)
    )
    *_, order_ids, _ = live_env
    customer = _auth(order.customer_id, ActorRole.CUSTOMER)
    owner = _auth(restaurant.id, ActorRole.RESTAURANT)
    menu_url = f"/api/restaurants/{restaurant.id}/menu"

    async with lifespan(app), _client() as client:

        async def put_menu(headers, *items):
            return await client.put(menu_url, json={"items": list(items)}, headers=headers)

        async def buy(key=None, **item):
            resp = await client.post(
                "/api/orders",
                json={"restaurant_id": str(restaurant.id), "items": [{"qty": 2, **item}]},
                headers={**customer, "Idempotency-Key": key or uuid.uuid4().hex},
            )
            if resp.status_code == 201:
                order_ids.append(uuid.UUID(resp.json()["id"]))
            return resp

        # No menu yet: refused unless the evaluation hooks are on.
        monkeypatch.setattr(settings, "enable_eval_hooks", False)
        assert (await buy(name="Dosa", unit_price="1.00")).status_code == 409
        monkeypatch.setattr(settings, "enable_eval_hooks", True)
        assert (await buy(name="Dosa", unit_price="1.00")).status_code == 201

        dosa = {"name": "Dosa", "price": "120.50"}
        stranger = _auth(uuid.uuid4(), ActorRole.RESTAURANT)
        assert (await put_menu(customer, dosa)).status_code == 403
        assert (await put_menu(stranger, dosa)).status_code == 403
        assert (await put_menu(owner, dosa, dosa)).status_code == 422
        created = await put_menu(owner, dosa, {"name": "Vada", "price": "40", "available": False})
        assert created.status_code == 200
        dosa_id = created.json()["items"][0]["id"]

        first = await buy(key="menu-key", name="dosa")
        assert (first.status_code, first.json()["total"]) == (201, 241.0)
        assert (await buy(menu_item_id=dosa_id, unit_price="120.50")).status_code == 201
        tampered = await buy(name="Dosa", unit_price="1.00")
        assert tampered.json()["error"]["code"] == "PRICE_MISMATCH"
        for name in ("Vada", "Pizza"):
            refused = await buy(name=name, unit_price="40.00")
            assert refused.json()["error"]["code"] == "ITEM_UNAVAILABLE"
        assert (await buy()).status_code == 422  # Neither an id nor a name.

        # After a price change, the item keeps its id and a retry still finds its order.
        changed = await put_menu(owner, {"name": "Dosa", "price": "130"})
        assert [(i["id"], i["price"]) for i in changed.json()["items"]] == [(dosa_id, 130.0)]
        retry = await buy(key="menu-key", name="dosa")
        assert (retry.status_code, retry.json()["id"]) == (200, first.json()["id"])
        assert retry.json()["total"] == 241.0


def test_docs_describe_the_real_errors_and_webhook_body_unit() -> None:
    spec = app.openapi()
    for path in spec["paths"].values():
        for operation in path.values():
            schema = operation["responses"]["422"]["content"]["application/json"]["schema"]
            assert schema["$ref"].endswith("/ErrorResponse")
    webhook = spec["paths"]["/api/payments/webhook"]["post"]["requestBody"]["content"]
    assert set(webhook["application/json"]["schema"]["properties"]) == {"id", "type", "data"}
