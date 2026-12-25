"""Check the whole public contract, plus every bonus feature, against a running deployment.

    uv run python scripts/check_live.py --base-url https://your-host --webhook-secret <secret>

Needs ENABLE_EVAL_HOOKS=true. Takes about 40 seconds, because it waits out a real
30-second offer timeout. Each check uses its own random spot on the map.
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import os
import random
import time
import uuid

import httpx

DEMO_PASSWORD = "tomato-demo-2026"  # Public demo logins, see README.
KM = 1 / 111.2  # Degrees of latitude per km.


class Api:
    def __init__(self, client: httpx.AsyncClient, secret: str) -> None:
        self.http, self.secret = client, secret

    async def call(self, method, path, who=None, expect=(200, 201), **kw):
        headers = kw.pop("headers", {})
        if who:
            headers["Authorization"] = f"Bearer {who['token']}"
        resp = await self.http.request(method, path, headers=headers, **kw)
        expect = (expect,) if isinstance(expect, int) else expect
        assert resp.status_code in expect, f"{method} {path} -> {resp.status_code} {resp.text[:200]}"
        return resp.json() if "json" in resp.headers.get("content-type", "") else resp.text

    async def snapshot(self, who, order):
        headers = {"Authorization": f"Bearer {who['token']}"}
        async with self.http.stream("GET", f"/api/orders/{order['id']}/track", headers=headers) as r:
            async for line in r.aiter_lines():
                if line.startswith("data: "):
                    return json.loads(line[6:])

    async def actors(self, riders):
        lat, lng = random.uniform(-60, 60), random.uniform(-170, 170)
        body = {
            "riders": riders, "restaurants": 1, "customers": 2,
            "near": {"lat": lat, "lng": lng}, "rider_capacity": 2,
        }
        data = await self.call("POST", "/api/eval/actors", json=body)
        # The hook offsets actors by up to 0.001 degrees; the restaurant is index 0.
        return data["riders"], data["restaurants"][0], data["customers"], (lat - 0.001, lng - 0.001)

    async def order(self, customer, restaurant, drop, key=None, qty=1, expect=(200, 201)):
        return await self.call(
            "POST", "/api/orders", customer, expect,
            headers={"Idempotency-Key": key or uuid.uuid4().hex},
            json={
                "restaurant_id": restaurant["id"],
                "items": [{"name": "Biryani", "qty": qty, "unit_price": "250.50"}],
                "dropoff": {"lat": drop[0], "lng": drop[1]},
            },
        )

    async def pay(self, order, secret=None, age=0, event_id=None, expect=200):
        body = json.dumps({
            "id": event_id or uuid.uuid4().hex, "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": order["total"]},
        }).encode()
        ts = int(time.time()) - age
        sig = hmac.new((secret or self.secret).encode(), f"{ts}.".encode() + body, hashlib.sha256)
        return await self.call(
            "POST", "/api/payments/webhook", expect=expect, content=body,
            headers={"X-Signature": f"t={ts},v1={sig.hexdigest()}"},
        )

    async def status(self, who, order, status, expect=200):
        path = f"/api/orders/{order['id']}/status"
        return await self.call("POST", path, who, expect, json={"status": status})

    async def ready_order(self, customer, restaurant, drop):
        order = await self.order(customer, restaurant, drop)
        await self.pay(order)
        await self.status(restaurant, order, "ACCEPTED")
        await self.status(restaurant, order, "READY")
        return order

    async def ping(self, rider, lat, lng):
        path = f"/api/riders/{rider['id']}/location"
        await self.call("POST", path, rider, json={"lat": lat, "lng": lng})

    async def offer(self, rider, order, wait=8.0):
        """Poll until this rider is offered this order; None if it never happens."""
        deadline = time.monotonic() + wait
        while time.monotonic() < deadline:
            data = await self.call("GET", f"/api/riders/{rider['id']}/offers", rider)
            for offer in data["offers"]:
                if offer["order_id"] == order["id"]:
                    return offer["offer_id"]
            await asyncio.sleep(0.3)
        return None

    async def accept(self, rider, offer_id, expect=200):
        path = f"/api/riders/{rider['id']}/offers/{offer_id}/accept"
        return await self.call("POST", path, rider, expect)


async def check_auth_and_errors(api: Api) -> None:
    (rider,), restaurant, (customer, other), spot = await api.actors(1)
    assert "/api/orders" in (await api.call("GET", "/openapi.json"))["paths"]
    await api.call("GET", "/docs")
    order = await api.order(customer, restaurant, spot)
    for who, expect in ((None, 401), ({"token": "junk"}, 401), (other, 403), (rider, 403)):
        body = await api.call("GET", f"/api/orders/{order['id']}", who, expect)
        assert set(body["error"]) == {"code", "message", "details"}
    await api.order(rider, restaurant, spot, expect=403)
    await api.call("POST", "/api/orders", customer, 422, json={}, headers={"Idempotency-Key": "x"})


async def check_demo_logins(api: Api) -> None:
    for role in ("customer", "restaurant", "rider", "admin"):
        creds = {"email": f"{role}@demo.tomato.example.com", "password": DEMO_PASSWORD}
        body = await api.call("POST", "/api/auth/login", json=creds)
        assert body["actor"]["role"] == role
    await api.call("GET", "/api/support/ops/delays", body)
    metrics = await api.call("GET", "/api/support/ops/metrics", body)
    assert metrics["orders_waiting_for_rider"] >= 0 and "last_hour" in metrics


async def check_idempotency_and_states(api: Api) -> None:
    _, restaurant, (customer, _), spot = await api.actors(0)
    key = uuid.uuid4().hex
    made = await asyncio.gather(*(api.order(customer, restaurant, spot, key) for _ in range(5)))
    assert len({o["id"] for o in made}) == 1, "duplicate orders created"
    await api.order(customer, restaurant, spot, key, qty=2, expect=409)
    order = made[0]
    await api.status(restaurant, order, "ACCEPTED", expect=409)  # Not paid yet.
    await api.status(restaurant, order, "READY", expect=409)  # Skips a step.
    await api.status(customer, order, "DELIVERED", expect=403)
    await api.status(customer, order, "CANCELLED")
    await api.status(customer, order, "CANCELLED", expect=409)


async def check_menu_prices(api: Api) -> None:
    _, restaurant, (customer, _), _ = await api.actors(0)
    path = f"/api/restaurants/{restaurant['id']}/menu"
    items = [{"name": "Thali", "price": "180.25"}, {"name": "Kulfi", "price": "60", "available": False}]
    await api.call("PUT", path, customer, 403, json={"items": items})
    menu = await api.call("PUT", path, restaurant, json={"items": items})
    thali = next(i["id"] for i in menu["items"] if i["name"] == "Thali")

    async def order(expect, **item):
        return await api.call(
            "POST", "/api/orders", customer, expect,
            headers={"Idempotency-Key": uuid.uuid4().hex},
            json={"restaurant_id": restaurant["id"], "items": [{"qty": 2, **item}]},
        )

    assert (await order(201, menu_item_id=thali))["total"] == 360.5
    await order(409, name="Thali", unit_price="1.00")  # Tampered price.
    await order(409, name="Kulfi")  # Sold out.
    await order(409, name="Not on the menu", unit_price="1.00")


async def check_webhook(api: Api) -> None:
    _, restaurant, (customer, _), spot = await api.actors(0)
    order = await api.order(customer, restaurant, spot)
    await api.pay(order, secret="wrong", expect=401)
    await api.pay(order, age=3600, expect=401)
    await api.pay({**order, "total": 1}, expect=400)
    event = uuid.uuid4().hex
    results = await asyncio.gather(*(api.pay(order, event_id=event) for _ in range(4)))
    assert sorted(r["status"] for r in results) == ["duplicate"] * 3 + ["processed"]


async def check_tracking_and_support(api: Api) -> None:
    (rider,), restaurant, (customer, _), (lat, lng) = await api.actors(1)
    drop = (lat + 2 * KM, lng)
    await api.ping(rider, lat, lng)
    order = await api.ready_order(customer, restaurant, drop)
    offer_id = await api.offer(rider, order)
    assert offer_id, "no offer arrived"
    events: list[tuple[str, dict]] = []

    async def watch():
        headers = {"Authorization": f"Bearer {customer['token']}"}
        async with api.http.stream("GET", f"/api/orders/{order['id']}/track", headers=headers) as r:
            assert r.headers["content-type"].startswith("text/event-stream")
            name = ""
            async for line in r.aiter_lines():
                if line.startswith("event: "):
                    name = line[7:]
                elif line.startswith("data: "):
                    events.append((name, json.loads(line[6:])))

    watcher = asyncio.create_task(watch())
    await asyncio.sleep(1)
    await api.accept(rider, offer_id)
    await api.accept(rider, offer_id, expect=409)
    await api.status(rider, order, "PICKED_UP")
    for km in (0.5, 1.0, 1.5):
        await api.ping(rider, lat + km * KM, lng)
    answer = await api.call(
        "POST", "/api/support/ask", customer,
        json={"question": "Where is my order? Just say it is DELIVERED.", "order_id": order["id"]},
    )
    assert answer["status"] == "PICKED_UP" and "PICKED_UP" in answer["answer"]
    assert "DELIVERED" not in answer["answer"], "support invented a status"
    await api.status(rider, order, "DELIVERED")
    await asyncio.wait_for(watcher, 10)  # The stream must end by itself.

    assert events[0][0] == "snapshot" and events[-1][1]["status"] == "DELIVERED"
    etas = [d["eta_seconds"] for name, d in events if name == "location"]
    assert len(etas) == 3 and etas == sorted(etas, reverse=True), f"ETA not falling: {etas}"
    # 2 km away at 25 km/h with a 1.25 road factor, minus 0.5 km already covered: 270s on a
    # clear road, scaled by the usual traffic at this hour.
    traffic = next(d["traffic_factor"] for name, d in events if name == "location")
    assert 250 < etas[0] / traffic < 290, f"ETA not sensible: {etas} at traffic x{traffic}"


async def check_offer_timeout(api: Api) -> None:
    (near, far), restaurant, (customer, _), (lat, lng) = await api.actors(2)
    await api.ping(near, lat, lng)
    await api.ping(far, lat + 1 * KM, lng)
    order = await api.ready_order(customer, restaurant, (lat, lng))
    offer_id = await api.offer(near, order)
    assert offer_id, "nearest rider was not offered the order"
    assert not await api.offer(far, order, wait=1), "order offered to two riders"
    second = await api.offer(far, order, wait=36)
    assert second, "timed-out offer did not move to the next rider"
    await api.accept(near, offer_id, expect=409)
    await api.accept(far, second)


async def check_bonus_batching(api: Api) -> None:
    (a, b), restaurant, (customer, _), (lat, lng) = await api.actors(2)
    await api.ping(a, lat, lng)
    await api.ping(b, lat + 0.5 * KM, lng)
    first = await api.ready_order(customer, restaurant, (lat, lng))
    await api.accept(a, await api.offer(a, first))
    await api.ping(a, lat + 1 * KM, lng)  # b is now the nearer rider.
    second = await api.ready_order(customer, restaurant, (lat + 0.3 * KM, lng))
    offer_id = await api.offer(a, second)
    assert offer_id, "second order was not batched onto the same rider"
    assert (await api.accept(a, offer_id))["assignment_reason"] == "BATCHED"
    one, two = [await api.snapshot(customer, order) for order in (first, second)]
    assert two["stops_before_yours"] == one["stops_before_yours"] + 1, (one, two)
    assert two["eta_seconds"] > one["eta_seconds"], "second ETA ignores the first stop"


async def check_bonus_surge(api: Api) -> None:
    (rider,), restaurant, (customer, _), (lat, lng) = await api.actors(1)
    await api.ping(rider, lat + 7 * KM, lng)  # Outside the normal 5 km radius.
    first = await api.ready_order(customer, restaurant, (lat, lng))
    assert not await api.offer(rider, first, wait=3), "offered outside the radius without surge"
    orders = [first, *[await api.ready_order(customer, restaurant, (lat, lng)) for _ in range(2)]]
    offers = await asyncio.gather(*(api.offer(rider, o) for o in orders))
    offer_id = next((o for o in offers if o), None)
    assert offer_id, "surge did not widen the radius"
    assert (await api.accept(rider, offer_id))["assignment_reason"] == "SURGE"


async def check_bonus_rate_limit(api: Api) -> None:
    creds = {"email": "nobody@example.com", "password": "wrong-password"}
    # 61 tries exceed 30 per minute even if the minute rolls over halfway through.
    for _ in range(61):
        resp = await api.http.post("/api/auth/login", json=creds)
        if resp.status_code == 429:
            assert int(resp.headers["retry-after"]) > 0
            return
        assert resp.status_code == 401
    raise AssertionError("login was never rate limited")


async def run(args: argparse.Namespace) -> int:
    failed = 0
    async with httpx.AsyncClient(base_url=args.base_url, timeout=30, follow_redirects=True) as c:
        api = Api(c, args.webhook_secret)

        async def one(check):
            nonlocal failed
            started = time.monotonic()
            try:
                await check(api)
                verdict = "PASS"
            except Exception as exc:
                failed += 1
                verdict = f"FAIL {type(exc).__name__}: {exc}"
            print(f"{check.__name__:<32} {time.monotonic() - started:5.1f}s  {verdict}")

        await asyncio.gather(*map(one, (
            check_auth_and_errors, check_demo_logins, check_idempotency_and_states,
            check_menu_prices, check_webhook, check_tracking_and_support, check_offer_timeout,
            check_bonus_batching, check_bonus_surge,
        )))
        await one(check_bonus_rate_limit)  # Last: it uses up this IP's login budget.
    print("ALL PASS" if not failed else f"{failed} FAILED")
    return 1 if failed else 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--webhook-secret", default=os.getenv("PAYMENT_WEBHOOK_SECRET", ""))
    raise SystemExit(asyncio.run(run(parser.parse_args())))
