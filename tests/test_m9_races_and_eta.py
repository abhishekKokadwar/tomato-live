"""Regression tests for two races: accept vs the expiry sweep, and ping vs the offline prune."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select

from app.core.errors import AppError
from app.infra.redis_client import create_redis_client
from app.models.actor import Actor
from app.models.dispatch import DispatchJob, DispatchJobStatus, DispatchOffer, OfferStatus
from app.models.order import Order
from app.services.dispatch import accept_offer, expire_one_overdue_offer, run_dispatch_tick
from app.services.location_store import (
    find_nearest_online_riders,
    prune_offline_riders,
    remove_rider_locations,
    update_rider_location,
)
from app.workers import dispatch_worker
from tests.test_m5_dispatch import live_env  # noqa: F401
from tests.test_m8_hardening import _offer_for, _seed


async def test_accept_that_waited_behind_the_expiry_sweep_is_rejected_live(
    live_env,  # noqa: F811
) -> None:
    """Accept starts just before the deadline but gets its locks after the sweep expired it.

    It must act on the row as it is now, not on the copy it read before waiting.
    """
    session_factory, redis, *_ = live_env
    now = datetime.now(UTC)
    _, (rider,), (order,) = await _seed(live_env, lat=50.0, rider_lngs=[0.001], orders=1, now=now)
    await run_dispatch_tick(session_factory, redis, now=now, max_items=1)
    offer = await _offer_for(session_factory, order.id)

    async with session_factory() as sweep, session_factory() as accepting:
        # The sweep holds the job lock, so the accept reads the offer and then waits.
        job = await sweep.scalar(
            select(DispatchJob).where(DispatchJob.order_id == order.id).with_for_update()
        )
        accept = asyncio.create_task(
            accept_offer(
                accepting,
                rider_id=rider.id,
                offer_id=offer.id,
                now=offer.expires_at - timedelta(milliseconds=5),
            )
        )
        await asyncio.sleep(0.3)
        assert not accept.done()

        (await sweep.get(DispatchOffer, offer.id)).status = OfferStatus.EXPIRED.value
        (await sweep.get(Actor, rider.id)).active_load = 0
        job.status = DispatchJobStatus.PENDING.value
        await sweep.commit()

        with pytest.raises(AppError) as rejected:
            await accept
        assert rejected.value.code == "OFFER_NOT_ACTIVE"

    async with session_factory() as session:
        assert (await session.get(Order, order.id)).rider_id is None
        assert (await session.get(Actor, rider.id)).active_load == 0


async def test_rider_who_pings_during_a_prune_stays_online_live(monkeypatch) -> None:
    """A silent rider's new ping must not be deleted by a prune that already began."""
    redis = create_redis_client()
    rider_id = "00000000-0000-4000-8000-000000000050"
    now = 3_000_000.0
    real_read, pinged = redis.zrangebyscore, False

    async def ping():
        nonlocal pinged
        pinged = True
        await update_rider_location(redis, rider_id=rider_id, lat=51.0, lng=0.0, now_ts=now)

    async def read_then_ping(*args, **kwargs):
        stale = await real_read(*args, **kwargs)
        if not pinged:
            await ping()
        return stale

    monkeypatch.setattr(redis, "zrangebyscore", read_then_ping)
    try:
        await update_rider_location(redis, rider_id=rider_id, lat=51.0, lng=0.0, now_ts=now - 61)
        assert await prune_offline_riders(redis, now_ts=now) == [rider_id]
        if not pinged:  # An atomic prune has no gap, so the ping can only land after it.
            await ping()
        found = await find_nearest_online_riders(redis, lat=51.0, lng=0.0, radius_km=1, now_ts=now)
        assert [str(r.rider_id) for r in found] == [rider_id]
    finally:
        await remove_rider_locations(redis, [rider_id])
        await redis.aclose()


async def test_ignored_offer_moves_on_and_parallel_sweeps_free_the_slot_once_live(
    live_env,  # noqa: F811
) -> None:
    """Nobody answers: after 30 seconds the sweep alone hands the order to the next rider."""
    session_factory, redis, *_ = live_env
    now = datetime.now(UTC)
    _, (near, far), (order, other) = await _seed(
        live_env, lat=52.0, rider_lngs=[0.001, 0.01], orders=2, now=now
    )
    # The near rider also holds a second order, so freeing a slot twice would show.
    async with session_factory() as session:
        for held in (order, other):
            job = await session.scalar(select(DispatchJob).where(DispatchJob.order_id == held.id))
            job.status = DispatchJobStatus.WAITING_OFFER.value
            expires = now + timedelta(seconds=30 if held is order else 300)
            job.next_run_at = expires
            session.add(DispatchOffer(order_id=held.id, rider_id=near.id, expires_at=expires))
        (await session.get(Actor, near.id)).active_load = 2
        await session.commit()

    early = now + timedelta(seconds=29)
    assert not await expire_one_overdue_offer(session_factory, now=early)

    late = now + timedelta(seconds=31)
    swept = await asyncio.gather(
        *(expire_one_overdue_offer(session_factory, now=late) for _ in range(4))
    )
    assert sorted(swept) == [False, False, False, True]
    async with session_factory() as session:
        assert (await session.get(Actor, near.id)).active_load == 1

    await run_dispatch_tick(session_factory, redis, now=late)
    assert (await _offer_for(session_factory, order.id)).rider_id == far.id


async def test_dispatch_worker_survives_a_failed_tick_unit(monkeypatch) -> None:
    """One database hiccup must not stop dispatch for good."""
    stop, ticks = asyncio.Event(), 0

    async def flaky_tick(*_args):
        nonlocal ticks
        ticks += 1
        if ticks == 1:
            raise ConnectionError("database went away")
        stop.set()

    monkeypatch.setattr(dispatch_worker, "run_dispatch_tick", flaky_tick)
    loop = dispatch_worker.run_dispatch_loop(None, None, poll_interval=0, stop_event=stop)
    await asyncio.wait_for(loop, timeout=2)
    assert ticks > 1
