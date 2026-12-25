"""End-to-end load simulator for Tomato Live (G2).

Spawns moving riders and concurrent orders against a running API server to
verify dispatch throughput and hard invariants under real HTTP load:
- Zero double assignment (no order accepted by two riders).
- Zero rider overload (no rider holds more active orders than capacity).

Example (local Docker stack):
    $env:ENABLE_EVAL_HOOKS="true"
    $env:PAYMENT_WEBHOOK_SECRET="whsec_sim_local"
    uv run uvicorn app.main:app --port 8000

    # In a second terminal:
    uv run python scripts/simulate.py --riders 100 --orders 200 --webhook-secret whsec_sim_local
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import os
import random
import time
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass, field

import httpx


@dataclass
class SimStats:
    orders_created: int = 0
    orders_ready: int = 0
    orders_picked_up: int = 0
    orders_delivered: int = 0
    location_pings: int = 0
    accept_200: int = 0
    accept_409: int = 0
    errors: list[str] = field(default_factory=list)
    order_ready_at: dict[str, float] = field(default_factory=dict)
    order_accepted_at: dict[str, float] = field(default_factory=dict)
    order_acceptors: dict[str, list[str]] = field(default_factory=lambda: defaultdict(list))
    rider_active_orders: dict[str, set[str]] = field(default_factory=lambda: defaultdict(set))
    rider_peak_load: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    over_capacity_events: int = 0


def _sign_webhook(secret: str, timestamp: int, raw_body: bytes) -> str:
    signed = f"{timestamp}.".encode("utf-8") + raw_body
    return hmac.new(secret.encode("utf-8"), signed, hashlib.sha256).hexdigest()


async def _request(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    method: str,
    url: str,
    **kwargs,
) -> httpx.Response:
    async with sem:
        return await client.request(method, url, **kwargs)


async def _run_order_lifecycle(
    index: int,
    *,
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    customer: dict,
    restaurant: dict,
    webhook_secret: str,
    spread_seconds: float,
    stats: SimStats,
    order_meta: dict[str, dict],
) -> None:
    """Create one order, send signed payment webhook, accept, and mark READY."""
    if spread_seconds > 0:
        await asyncio.sleep(random.uniform(0, spread_seconds))

    cust_headers = {"Authorization": f"Bearer {customer['token']}"}
    rest_headers = {"Authorization": f"Bearer {restaurant['token']}"}
    idem_key = f"sim-order-{index}-{uuid.uuid4().hex[:8]}"

    payload = {
        "restaurant_id": restaurant["id"],
        "items": [{"name": "Sim Biryani", "qty": 1, "unit_price": "250.00"}],
        "dropoff": {
            "lat": 12.9716 + random.uniform(-0.015, 0.015),
            "lng": 77.5946 + random.uniform(-0.015, 0.015),
        },
    }

    try:
        create_resp = await _request(
            client,
            sem,
            "POST",
            "/api/orders",
            json=payload,
            headers={**cust_headers, "Idempotency-Key": idem_key},
        )
        if create_resp.status_code not in (200, 201):
            stats.errors.append(f"create_order {create_resp.status_code}: {create_resp.text[:160]}")
            return
        order = create_resp.json()
        order_id = order["id"]
        stats.orders_created += 1
        order_meta[order_id] = {"customer_token": customer["token"], "status": "PLACED"}

        # Send a properly signed payment.succeeded webhook matching the order total.
        webhook_body = json.dumps(
            {
                "id": f"evt_sim_{uuid.uuid4().hex}",
                "type": "payment.succeeded",
                "data": {"order_id": order_id, "amount": order["total"]},
            }
        ).encode("utf-8")
        ts = int(time.time())
        sig = _sign_webhook(webhook_secret, ts, webhook_body)
        wh_resp = await _request(
            client,
            sem,
            "POST",
            "/api/payments/webhook",
            content=webhook_body,
            headers={"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"},
        )
        if wh_resp.status_code != 200:
            stats.errors.append(f"webhook {wh_resp.status_code}: {wh_resp.text[:160]}")
            return

        # Restaurant accepts the paid order, then marks it READY (enqueues dispatch job).
        acc_resp = await _request(
            client,
            sem,
            "POST",
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=rest_headers,
        )
        if acc_resp.status_code != 200:
            stats.errors.append(f"accept_order {acc_resp.status_code}: {acc_resp.text[:160]}")
            return

        ready_resp = await _request(
            client,
            sem,
            "POST",
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=rest_headers,
        )
        if ready_resp.status_code != 200:
            stats.errors.append(f"ready_order {ready_resp.status_code}: {ready_resp.text[:160]}")
            return

        stats.orders_ready += 1
        stats.order_ready_at[order_id] = time.monotonic()
        order_meta[order_id]["status"] = "READY"
    except Exception as exc:
        stats.errors.append(f"order_flow_exc: {exc!r}")


async def _deliver_order(
    *,
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    rider_id: str,
    rider_headers: dict[str, str],
    order_id: str,
    stats: SimStats,
    order_meta: dict[str, dict],
) -> None:
    """Simulate rider travelling to restaurant (PICKED_UP) and customer (DELIVERED)."""
    try:
        await asyncio.sleep(random.uniform(0.3, 0.8))
        pick_resp = await _request(
            client,
            sem,
            "POST",
            f"/api/orders/{order_id}/status",
            json={"status": "PICKED_UP"},
            headers=rider_headers,
        )
        if pick_resp.status_code != 200:
            stats.errors.append(f"pickup {pick_resp.status_code}: {pick_resp.text[:160]}")
            return
        stats.orders_picked_up += 1
        if order_id in order_meta:
            order_meta[order_id]["status"] = "PICKED_UP"

        await asyncio.sleep(random.uniform(0.4, 1.0))
        deliv_resp = await _request(
            client,
            sem,
            "POST",
            f"/api/orders/{order_id}/status",
            json={"status": "DELIVERED"},
            headers=rider_headers,
        )
        if deliv_resp.status_code != 200:
            stats.errors.append(f"deliver {deliv_resp.status_code}: {deliv_resp.text[:160]}")
            return
        stats.orders_delivered += 1
        if order_id in order_meta:
            order_meta[order_id]["status"] = "DELIVERED"
        stats.rider_active_orders[rider_id].discard(order_id)
    except Exception as exc:
        stats.errors.append(f"deliver_exc: {exc!r}")


async def _run_rider_loop(
    rider: dict,
    *,
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    stop_event: asyncio.Event,
    stats: SimStats,
    order_meta: dict[str, dict],
    delivery_tasks: list[asyncio.Task],
    lat_start: float,
    lng_start: float,
) -> None:
    """Continuously move this rider, ping GPS, poll offers, and accept assignments."""
    rider_id = rider["id"]
    capacity = int(rider["capacity"])
    headers = {"Authorization": f"Bearer {rider['token']}"}
    lat, lng = lat_start, lng_start

    # Stagger initial pings so 100 riders do not spike at the exact same millisecond.
    await asyncio.sleep(random.uniform(0, 1.0))
    last_ping = 0.0

    while not stop_event.is_set():
        now = time.monotonic()
        try:
            # Send GPS ping roughly every 5 seconds with small random movement.
            if now - last_ping >= 5.0:
                lat = max(-89.9, min(89.9, lat + random.uniform(-0.001, 0.001)))
                lng = max(-179.9, min(179.9, lng + random.uniform(-0.001, 0.001)))
                ping_resp = await _request(
                    client,
                    sem,
                    "POST",
                    f"/api/riders/{rider_id}/location",
                    json={"lat": lat, "lng": lng},
                    headers=headers,
                )
                if ping_resp.status_code == 200:
                    stats.location_pings += 1
                else:
                    stats.errors.append(f"ping {ping_resp.status_code}: {ping_resp.text[:120]}")
                last_ping = now

            offers_resp = await _request(
                client,
                sem,
                "GET",
                f"/api/riders/{rider_id}/offers",
                headers=headers,
            )
            if offers_resp.status_code == 200:
                for offer in offers_resp.json().get("offers", []):
                    offer_id = offer["offer_id"]
                    order_id = offer["order_id"]
                    acc_resp = await _request(
                        client,
                        sem,
                        "POST",
                        f"/api/riders/{rider_id}/offers/{offer_id}/accept",
                        headers=headers,
                    )
                    if acc_resp.status_code == 200:
                        stats.accept_200 += 1
                        stats.order_accepted_at.setdefault(order_id, time.monotonic())
                        stats.order_acceptors[order_id].append(rider_id)

                        active = stats.rider_active_orders[rider_id]
                        active.add(order_id)
                        current_load = len(active)
                        if current_load > stats.rider_peak_load[rider_id]:
                            stats.rider_peak_load[rider_id] = current_load
                        if current_load > capacity:
                            stats.over_capacity_events += 1

                        delivery_tasks.append(
                            asyncio.create_task(
                                _deliver_order(
                                    client=client,
                                    sem=sem,
                                    rider_id=rider_id,
                                    rider_headers=headers,
                                    order_id=order_id,
                                    stats=stats,
                                    order_meta=order_meta,
                                )
                            )
                        )
                    elif acc_resp.status_code == 409:
                        stats.accept_409 += 1
                    else:
                        stats.errors.append(
                            f"accept_offer {acc_resp.status_code}: {acc_resp.text[:160]}"
                        )
            else:
                stats.errors.append(
                    f"list_offers {offers_resp.status_code}: {offers_resp.text[:120]}"
                )
        except Exception as exc:
            stats.errors.append(f"rider_loop_exc: {exc!r}")

        await asyncio.sleep(random.uniform(0.4, 0.9))


async def run_simulation(args: argparse.Namespace) -> int:
    stats = SimStats()
    order_meta: dict[str, dict] = {}
    delivery_tasks: list[asyncio.Task] = []
    sem = asyncio.Semaphore(args.concurrency)
    stop_event = asyncio.Event()
    started_at = time.monotonic()

    limits = httpx.Limits(max_connections=args.concurrency)  # Reuse them all: TLS is slow.
    async with httpx.AsyncClient(base_url=args.base_url, timeout=30.0, limits=limits) as client:
        health = await client.get("/health")
        if health.status_code != 200:
            print(f"FAIL: /health returned {health.status_code}: {health.text}")
            return 1

        # Create all actors via the eval hook.
        actors_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": args.riders,
                "restaurants": args.restaurants,
                "customers": args.customers,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": args.rider_capacity,
            },
        )
        if actors_resp.status_code == 404:
            print("FAIL: POST /api/eval/actors returned 404. Set ENABLE_EVAL_HOOKS=true.")
            return 1
        if actors_resp.status_code != 200:
            print(f"FAIL: /api/eval/actors returned {actors_resp.status_code}: {actors_resp.text}")
            return 1

        actors = actors_resp.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]
        print(
            f"Seeded {len(riders)} riders (cap={args.rider_capacity}), "
            f"{len(restaurants)} restaurants, {len(customers)} customers."
        )

        # Start moving rider loops before orders turn READY.
        rider_tasks = [
            asyncio.create_task(
                _run_rider_loop(
                    rider,
                    client=client,
                    sem=sem,
                    stop_event=stop_event,
                    stats=stats,
                    order_meta=order_meta,
                    delivery_tasks=delivery_tasks,
                    lat_start=12.9716 + random.uniform(-0.015, 0.015),
                    lng_start=77.5946 + random.uniform(-0.015, 0.015),
                )
            )
            for rider in riders
        ]

        # Submit the order wave spread across --spread-seconds.
        order_tasks = [
            asyncio.create_task(
                _run_order_lifecycle(
                    i,
                    client=client,
                    sem=sem,
                    customer=customers[i % len(customers)],
                    restaurant=restaurants[i % len(restaurants)],
                    webhook_secret=args.webhook_secret,
                    spread_seconds=args.spread_seconds,
                    stats=stats,
                    order_meta=order_meta,
                )
            )
            for i in range(args.orders)
        ]
        await asyncio.gather(*order_tasks)

        # Wait for riders to pick up and deliver all ready orders (up to --timeout-seconds).
        deadline = time.monotonic() + args.timeout_seconds
        while time.monotonic() < deadline:
            if stats.orders_delivered >= stats.orders_ready and stats.orders_ready > 0:
                break
            await asyncio.sleep(0.5)

        stop_event.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)
        if delivery_tasks:
            await asyncio.gather(*delivery_tasks, return_exceptions=True)

        # Cross-check final statuses from the real API for every created order.
        final_statuses: Counter[str] = Counter()
        assigned_riders: dict[str, str | None] = {}
        checks = await asyncio.gather(
            *(
                _request(
                    client,
                    sem,
                    "GET",
                    f"/api/orders/{oid}",
                    headers={"Authorization": f"Bearer {meta['customer_token']}"},
                )
                for oid, meta in order_meta.items()
            )
        )
        for oid, resp in zip(order_meta, checks, strict=True):
            if resp.status_code == 200:
                data = resp.json()
                final_statuses[data["status"]] += 1
                assigned_riders[oid] = data["rider_id"]
            else:
                stats.errors.append(f"verify_order {resp.status_code}: {resp.text[:120]}")

    elapsed = time.monotonic() - started_at
    double_assignments = sum(1 for acceptors in stats.order_acceptors.values() if len(acceptors) > 1)
    latencies = [
        max(0.0, stats.order_accepted_at[oid] - stats.order_ready_at[oid])
        for oid in stats.order_accepted_at
        if oid in stats.order_ready_at
    ]
    avg_dispatch_s = sum(latencies) / len(latencies) if latencies else 0.0
    max_dispatch_s = max(latencies) if latencies else 0.0
    peak_rider_load = max(stats.rider_peak_load.values(), default=0)

    print("\n=== Tomato Live Simulation Report ===")
    print(f"Elapsed:                 {elapsed:.2f}s")
    print(f"Orders created / ready:  {stats.orders_created} / {stats.orders_ready}")
    print(f"Orders picked / deliv:   {stats.orders_picked_up} / {stats.orders_delivered}")
    print(f"Final API statuses:      {dict(final_statuses)}")
    print(f"Location pings sent:     {stats.location_pings}")
    print(f"Offer accepts (200/409): {stats.accept_200} / {stats.accept_409}")
    print(f"Avg / Max READY->accept: {avg_dispatch_s:.2f}s / {max_dispatch_s:.2f}s")
    print(f"Peak rider load seen:    {peak_rider_load} (limit={args.rider_capacity})")
    print(f"Double assignments:      {double_assignments}")
    print(f"Over-capacity events:    {stats.over_capacity_events}")
    print(f"Errors:                  {len(stats.errors)}")
    if stats.errors:
        for sample in stats.errors[:5]:
            print(f"  - {sample}")

    passed = (
        double_assignments == 0
        and stats.over_capacity_events == 0
        and len(stats.errors) == 0
        and stats.orders_delivered == args.orders
    )
    print(f"Result:                  {'PASS' if passed else 'FAIL'}")
    return 0 if passed else 1


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Tomato Live load and concurrency simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=10)
    parser.add_argument("--customers", type=int, default=50)
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--rider-capacity", type=int, default=2)
    parser.add_argument(
        "--webhook-secret",
        default=os.getenv("PAYMENT_WEBHOOK_SECRET", ""),
        help="Webhook HMAC secret (defaults to PAYMENT_WEBHOOK_SECRET env var)",
    )
    parser.add_argument("--spread-seconds", type=float, default=15.0)
    parser.add_argument("--timeout-seconds", type=float, default=120.0)
    parser.add_argument("--concurrency", type=int, default=25)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if not args.webhook_secret:
        raise SystemExit(
            "Error: set PAYMENT_WEBHOOK_SECRET or pass --webhook-secret."
        )
    raise SystemExit(asyncio.run(run_simulation(args)))


if __name__ == "__main__":
    main()
