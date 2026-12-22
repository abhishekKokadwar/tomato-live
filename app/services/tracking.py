"""Live tracking helpers: ETA math, Redis route cache, and SSE Pub/Sub (M5).

How a live rider ping reaches every customer watching their order:
1. When a rider accepts an order (or order status changes), we cache two small
   entries in Redis:
   - `order:{order_id}:route` (hash): status, restaurant coords, dropoff coords.
   - `rider:{rider_id}:active_orders` (set): all active order IDs this rider carries.
2. When the rider pings POST /api/riders/:id/location every 5 seconds, we read
   that Redis set (even if the rider carries 2 orders), compute a separate ETA
   for each order, and publish to `order:{order_id}:events`.
3. GET /api/orders/:id/track subscribes to `order:{order_id}:events` FIRST,
   sends a current snapshot built from Postgres + Redis, and then streams live
   updates as SSE frames until the client disconnects or the order finishes.
"""

import json
import math
import time
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from redis.asyncio import Redis

from app.core.config import settings
from app.models.order import OrderStatus

EARTH_RADIUS_KM = 6371.0
TERMINAL_STATUSES = frozenset({OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value})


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


def estimate_eta_seconds(
    *,
    order_status: str,
    rider_lat: float | None,
    rider_lng: float | None,
    restaurant_lat: float | None,
    restaurant_lng: float | None,
    dropoff_lat: float,
    dropoff_lng: float,
    speed_kmh: float | None = None,
    road_factor: float | None = None,
) -> tuple[int | None, float | None, str | None]:
    """Estimate remaining ETA, remaining km, and what leg the ETA covers.

    Legs by status:
        - READY (rider assigned and location known):
          rider -> restaurant -> customer (`pickup_then_dropoff`)
        - PICKED_UP (rider location known):
          rider -> customer (`dropoff`)
        - PLACED, ACCEPTED, DELIVERED, CANCELLED, or no rider GPS:
          (None, None, None)
    """
    if rider_lat is None or rider_lng is None:
        return None, None, None

    speed = settings.avg_rider_speed_kmh if speed_kmh is None else speed_kmh
    factor = settings.road_distance_factor if road_factor is None else road_factor
    if speed <= 0:
        return None, None, None

    if order_status == OrderStatus.READY.value:
        rest_lat = dropoff_lat if restaurant_lat is None else restaurant_lat
        rest_lng = dropoff_lng if restaurant_lng is None else restaurant_lng
        leg1 = haversine_km(rider_lat, rider_lng, rest_lat, rest_lng)
        leg2 = haversine_km(rest_lat, rest_lng, dropoff_lat, dropoff_lng)
        road_km = (leg1 + leg2) * factor
        eta_target = "pickup_then_dropoff"
    elif order_status == OrderStatus.PICKED_UP.value:
        direct_km = haversine_km(rider_lat, rider_lng, dropoff_lat, dropoff_lng)
        road_km = direct_km * factor
        eta_target = "dropoff"
    else:
        return None, None, None

    eta_seconds = max(0, round((road_km / speed) * 3600))
    return eta_seconds, round(road_km, 2), eta_target


def format_sse(event_name: str, data: dict[str, Any]) -> str:
    """Format one Server-Sent Event frame (`event:` + `data:` + blank line)."""
    payload = json.dumps(data, separators=(",", ":"))
    return f"event: {event_name}\ndata: {payload}\n\n"


def build_tracking_payload(
    *,
    order_id: UUID | str,
    order_status: str,
    rider_id: UUID | str | None,
    rider_lat: float | None,
    rider_lng: float | None,
    restaurant_lat: float | None,
    restaurant_lng: float | None,
    dropoff_lat: float,
    dropoff_lng: float,
    event_ts: float | None = None,
) -> dict[str, Any]:
    """Build the JSON payload shared by snapshot, status, and location SSE events."""
    eta_seconds, remaining_km, eta_target = estimate_eta_seconds(
        order_status=order_status,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        restaurant_lat=restaurant_lat,
        restaurant_lng=restaurant_lng,
        dropoff_lat=dropoff_lat,
        dropoff_lng=dropoff_lng,
    )
    rider_location = (
        {"lat": rider_lat, "lng": rider_lng}
        if rider_lat is not None and rider_lng is not None
        else None
    )
    ts = (
        datetime.fromtimestamp(event_ts, tz=UTC).isoformat()
        if event_ts is not None
        else datetime.now(UTC).isoformat()
    )
    return {
        "order_id": str(order_id),
        "status": order_status,
        "rider_id": str(rider_id) if rider_id is not None else None,
        "rider_location": rider_location,
        "eta_seconds": eta_seconds,
        "remaining_km": remaining_km,
        "eta_target": eta_target,
        "timestamp": ts,
    }


async def sync_active_order_route(
    redis: Redis,
    *,
    order_id: UUID | str,
    order_status: str,
    rider_id: UUID | str | None,
    restaurant_lat: float | None,
    restaurant_lng: float | None,
    dropoff_lat: float,
    dropoff_lng: float,
) -> None:
    """Keep Redis route hash and rider's active order set aligned with Postgres."""
    route_key = order_route_key(order_id)
    oid = str(order_id)

    async with redis.pipeline(transaction=True) as pipe:
        if order_status in TERMINAL_STATUSES:
            pipe.delete(route_key)
            if rider_id is not None:
                pipe.srem(rider_orders_key(rider_id), oid)
        elif rider_id is not None:
            pipe.hset(
                route_key,
                mapping={
                    "status": order_status,
                    "rider_id": str(rider_id),
                    "restaurant_lat": "" if restaurant_lat is None else str(restaurant_lat),
                    "restaurant_lng": "" if restaurant_lng is None else str(restaurant_lng),
                    "dropoff_lat": str(dropoff_lat),
                    "dropoff_lng": str(dropoff_lng),
                },
            )
            pipe.sadd(rider_orders_key(rider_id), oid)
        await pipe.execute()


async def publish_order_event(
    redis: Redis,
    order_id: UUID | str,
    event_name: str,
    payload: dict[str, Any],
) -> None:
    """Publish one JSON tracking event onto the order's Redis Pub/Sub channel."""
    envelope = json.dumps({"event": event_name, "data": payload}, separators=(",", ":"))
    await redis.publish(order_channel(order_id), envelope)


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
        This reads {A, B} from Redis, calculates a separate ETA for A and for B,
        and publishes to both `order:A:events` and `order:B:events`.

    Returns:
        Number of active order channels that received a location event.
    """
    active_order_ids = await redis.smembers(rider_orders_key(rider_id))
    if not active_order_ids:
        return 0

    ts = time.time() if updated_at is None else updated_at
    published = 0
    for oid in active_order_ids:
        route = await redis.hgetall(order_route_key(oid))
        if not route:
            # Stale entry left after delete; prune it quietly.
            await redis.srem(rider_orders_key(rider_id), oid)
            continue

        order_status = route.get("status", "")
        if order_status in TERMINAL_STATUSES:
            await redis.srem(rider_orders_key(rider_id), oid)
            continue

        raw_rest_lat = route.get("restaurant_lat", "")
        raw_rest_lng = route.get("restaurant_lng", "")
        payload = build_tracking_payload(
            order_id=oid,
            order_status=order_status,
            rider_id=rider_id,
            rider_lat=lat,
            rider_lng=lng,
            restaurant_lat=float(raw_rest_lat) if raw_rest_lat else None,
            restaurant_lng=float(raw_rest_lng) if raw_rest_lng else None,
            dropoff_lat=float(route["dropoff_lat"]),
            dropoff_lng=float(route["dropoff_lng"]),
            event_ts=ts,
        )
        await publish_order_event(redis, oid, "location", payload)
        published += 1

    return published
