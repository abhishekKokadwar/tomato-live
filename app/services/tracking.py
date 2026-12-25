"""Live tracking helpers: ETA math, Redis route cache, and SSE Pub/Sub (M5).

How a live rider ping reaches every customer watching their order:
1. When a rider accepts an order (or order status changes), we cache two small
   entries in Redis:
   - `order:{order_id}:route` (hash): status, restaurant coords, dropoff coords.
   - `rider:{rider_id}:active_orders` (set): all active order IDs this rider carries.
2. When the rider pings POST /api/riders/:id/location every 5 seconds, we read
   that Redis set, plan one route through every stop the rider still has to
   make, and publish each order's own ETA to `order:{order_id}:events`.
3. GET /api/orders/:id/track subscribes to `order:{order_id}:events` FIRST,
   sends a current snapshot built from Postgres + Redis, and then streams live
   updates as SSE frames until the client disconnects or the order finishes.
"""

import json
import math
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from redis.asyncio import Redis

from app.core.config import settings
from app.models.actor import Actor
from app.models.order import Order, OrderStatus
from app.services.location_store import RiderLocation, get_rider_location

EARTH_RADIUS_KM = 6371.0
TERMINAL_STATUSES = frozenset({OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value})
ROUTE_TTL_SECONDS = 6 * 3600

# Typical slowdown for each hour of the day, starting at midnight local time.
# ponytail: assumed rush hours, not measured ones. Swap in averages from our own completed
# trips, or a live traffic API, once there is real data; plan_route() stays the same.
TRAFFIC_BY_HOUR = (
    0.8, 0.8, 0.8, 0.8, 0.8, 0.85, 0.9, 1.1, 1.4, 1.5, 1.4, 1.2,
    1.2, 1.2, 1.1, 1.1, 1.2, 1.4, 1.6, 1.7, 1.5, 1.3, 1.1, 0.9,
)  # fmt: skip


def order_channel(order_id: UUID | str) -> str:
    """Redis Pub/Sub channel name for one order's live tracking stream."""
    return f"order:{order_id}:events"


def rider_orders_key(rider_id: UUID | str) -> str:
    """Redis set holding all active order IDs currently assigned to one rider."""
    return f"rider:{rider_id}:active_orders"


def order_route_key(order_id: UUID | str) -> str:
    """Redis hash storing an active order's status and pickup/dropoff coordinates."""
    return f"order:{order_id}:route"


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Compute straight-line great-circle distance in km between two GPS points."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)

    a = (
        math.sin(d_phi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2) ** 2
    )
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return EARTH_RADIUS_KM * c


def traffic_factor(ts: float) -> float:
    """How much slower than a clear road the city is at this moment (1.0 = clear).

    Slides between hours, so an ETA never jumps when the clock strikes.
    """
    if not settings.traffic_enabled:
        return 1.0
    hour = (ts / 3600 + settings.city_utc_offset_hours) % 24
    before = TRAFFIC_BY_HOUR[int(hour)]
    after = TRAFFIC_BY_HOUR[(int(hour) + 1) % 24]
    return before + (after - before) * (hour % 1)


@dataclass(frozen=True)
class Eta:
    seconds: int
    remaining_km: float
    target: str
    stops_before: int


def plan_route(
    rider: tuple[float, float],
    routes: dict[str, dict[str, str]],
    *,
    now_ts: float,
) -> dict[str, Eta]:
    """Walk one rider through every stop still ahead and time each order's dropoff.

    `routes` maps order ID to its cached `order:{id}:route` hash. The rider is assumed to
    go to the nearest stop next, collecting each order before delivering it. Orders that
    share a restaurant share that stop.

    Each stop before yours adds its driving time plus a short handover, so the second
    customer of a batched pair is told about the stop at the first.
    """
    pickups: dict[str, tuple[float, float]] = {}
    dropoffs: dict[str, tuple[float, float]] = {}
    for oid, route in routes.items():
        if route["status"] not in (OrderStatus.READY.value, OrderStatus.PICKED_UP.value):
            continue
        dropoffs[oid] = (float(route["dropoff_lat"]), float(route["dropoff_lng"]))
        if route["status"] == OrderStatus.READY.value and route["restaurant_lat"]:
            pickups[oid] = (float(route["restaurant_lat"]), float(route["restaurant_lng"]))

    seconds_per_km = 3600 / settings.avg_rider_speed_kmh * traffic_factor(now_ts)
    here, km, stops = rider, 0.0, 0
    etas: dict[str, Eta] = {}
    while dropoffs:
        # ponytail: nearest stop first, not the optimal tour; fine at 2 orders per rider.
        next_stops = {pickups.get(oid, drop) for oid, drop in dropoffs.items()}
        stop = min(next_stops, key=lambda s: (haversine_km(*here, *s), s))
        km += haversine_km(*here, *stop) * settings.road_distance_factor
        here = stop

        for oid in [o for o, drop in dropoffs.items() if o not in pickups and drop == stop]:
            etas[oid] = Eta(
                seconds=round(km * seconds_per_km + stops * settings.stop_handover_seconds),
                remaining_km=round(km, 2),
                target=(
                    "pickup_then_dropoff"
                    if routes[oid]["status"] == OrderStatus.READY.value
                    else "dropoff"
                ),
                stops_before=stops,
            )
            del dropoffs[oid]
        pickups = {oid: place for oid, place in pickups.items() if place != stop}
        stops += 1
    return etas


def format_sse(event_name: str, data: dict[str, Any]) -> str:
    """Format one Server-Sent Event frame (`event:` + `data:` + blank line)."""
    payload = json.dumps(data, separators=(",", ":"))
    return f"event: {event_name}\ndata: {payload}\n\n"


def _tracking_payload(
    order_id: str,
    order_status: str,
    rider_id: str | None,
    rider: tuple[float, float] | None,
    eta: Eta | None,
    ts: float,
) -> dict[str, Any]:
    """The JSON shared by snapshot, status, and location SSE events."""
    return {
        "order_id": order_id,
        "status": order_status,
        "rider_id": rider_id,
        "rider_location": {"lat": rider[0], "lng": rider[1]} if rider else None,
        "eta_seconds": eta.seconds if eta else None,
        "remaining_km": eta.remaining_km if eta else None,
        "eta_target": eta.target if eta else None,
        "stops_before_yours": eta.stops_before if eta else None,
        "traffic_factor": round(traffic_factor(ts), 2) if eta else None,
        "timestamp": datetime.fromtimestamp(ts, tz=UTC).isoformat(),
    }


def _route_hash(order: Order, restaurant: Actor | None) -> dict[str, str]:
    has_place = restaurant is not None and restaurant.lat is not None and restaurant.lng is not None
    return {
        "status": order.status,
        "rider_id": str(order.rider_id),
        "restaurant_lat": str(restaurant.lat) if has_place else "",
        "restaurant_lng": str(restaurant.lng) if has_place else "",
        "dropoff_lat": str(order.dropoff_lat),
        "dropoff_lng": str(order.dropoff_lng),
    }


async def _load_routes(redis: Redis, rider_id: UUID | str) -> dict[str, dict[str, str]]:
    """Cached routes of every order this rider is carrying."""
    order_ids = list(await redis.smembers(rider_orders_key(rider_id)))
    if not order_ids:
        return {}
    async with redis.pipeline(transaction=False) as pipe:
        for oid in order_ids:
            pipe.hgetall(order_route_key(oid))
        hashes = await pipe.execute()
    routes = {oid: route for oid, route in zip(order_ids, hashes, strict=True) if route}
    if len(routes) < len(order_ids):
        # The hash expired or was deleted, so the set entry is a leftover.
        await redis.srem(rider_orders_key(rider_id), *(set(order_ids) - set(routes)))
    return routes


async def order_eta(
    redis: Redis,
    order: Order,
    restaurant: Actor | None,
    rider: RiderLocation | None,
    *,
    now_ts: float,
) -> Eta | None:
    """ETA for one order, counting the other stops its rider has to make first.

    None when nobody is assigned or the rider has gone silent: an old position would give
    a confident but wrong answer.
    """
    if rider is None or not rider.online:
        return None
    routes = await _load_routes(redis, rider.rider_id)
    # Postgres is the truth for this order, whatever the cache says.
    routes[str(order.id)] = _route_hash(order, restaurant)
    return plan_route((rider.lat, rider.lng), routes, now_ts=now_ts).get(str(order.id))


async def sync_order_tracking(
    redis: Redis,
    order: Order,
    restaurant: Actor | None,
) -> dict[str, Any]:
    """Bring the Redis route cache in line with Postgres and return the order's live state."""
    oid, now = str(order.id), time.time()
    if order.rider_id is None:
        return _tracking_payload(oid, order.status, None, None, None, now)

    async with redis.pipeline(transaction=True) as pipe:
        if order.status in TERMINAL_STATUSES:
            pipe.delete(order_route_key(oid))
            pipe.srem(rider_orders_key(order.rider_id), oid)
        else:
            pipe.hset(order_route_key(oid), mapping=_route_hash(order, restaurant))
            # A lost cleanup must not add a phantom stop to this rider's ETAs for ever.
            pipe.expire(order_route_key(oid), ROUTE_TTL_SECONDS)
            pipe.sadd(rider_orders_key(order.rider_id), oid)
        await pipe.execute()

    rider = await get_rider_location(
        redis, order.rider_id, offline_seconds=settings.rider_offline_seconds, now_ts=now
    )
    eta = await order_eta(redis, order, restaurant, rider, now_ts=now)
    return _tracking_payload(
        oid, order.status, str(order.rider_id), (rider.lat, rider.lng) if rider else None, eta, now
    )


def _envelope(event_name: str, data: dict[str, Any]) -> str:
    return json.dumps({"event": event_name, "data": data}, separators=(",", ":"))


async def publish_order_event(
    redis: Redis,
    order_id: UUID | str,
    event_name: str,
    payload: dict[str, Any],
) -> None:
    """Publish one JSON tracking event onto the order's Redis Pub/Sub channel."""
    await redis.publish(order_channel(order_id), _envelope(event_name, payload))


async def publish_rider_location_updates(
    redis: Redis,
    *,
    rider_id: UUID | str,
    lat: float,
    lng: float,
    updated_at: float | None = None,
) -> int:
    """Fan out one rider GPS ping to every active order that rider is carrying.

    Example:
        A rider with capacity=2 carrying Order A and Order B sends one ping.
        This plans one route through both, then tells each customer when the rider
        reaches them on `order:A:events` and `order:B:events`.

    Returns:
        Number of active order channels that received a location event.
    """
    routes = await _load_routes(redis, rider_id)
    if not routes:
        return 0

    ts = time.time() if updated_at is None else updated_at
    etas = plan_route((lat, lng), routes, now_ts=ts)
    async with redis.pipeline(transaction=False) as pipe:
        for oid, route in routes.items():
            data = _tracking_payload(
                oid, route["status"], str(rider_id), (lat, lng), etas.get(oid), ts
            )
            pipe.publish(order_channel(oid), _envelope("location", data))
        await pipe.execute()
    return len(routes)
