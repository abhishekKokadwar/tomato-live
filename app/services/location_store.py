"""Rider location storage backed by Redis GEO (M3).

We keep live GPS pings in Redis instead of PostgreSQL because riders send an
update every 5 seconds. Updating rows in memory avoids heavy disk writes while
keeping nearest-rider radius searches fast.

Two Redis keys work together:
1. `riders:geo` (GEO sorted set):
   Stores each rider's position as (longitude, latitude).
   Note the order: Redis expects LONGITUDE first, LATITUDE second.
2. `riders:last_seen` (sorted set):
   Stores each rider's last ping time as a Unix timestamp score.

Why we need both keys:
Redis does NOT support expiring one member inside a GEO set. Running
`EXPIRE riders:geo 60` would either wipe out all riders at once or never expire
silent ones. `riders:last_seen` lets us find and remove only the riders who have
been silent for more than 60 seconds.
"""

import time
from dataclasses import dataclass
from uuid import UUID

from redis.asyncio import Redis

RIDERS_GEO_KEY = "riders:geo"
RIDERS_LAST_SEEN_KEY = "riders:last_seen"

# Find and delete in one atomic step. As two round trips, a rider who pings in between
# would have that fresh position deleted and stay invisible until the next ping.
_PRUNE_LUA = """
local stale = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
for _, rider in ipairs(stale) do
  redis.call('ZREM', KEYS[1], rider)
  redis.call('ZREM', KEYS[2], rider)
end
return stale
"""


@dataclass(frozen=True)
class NearbyRider:
    rider_id: UUID
    distance_km: float


@dataclass(frozen=True)
class RiderLocation:
    rider_id: UUID
    lat: float
    lng: float
    last_seen: float
    online: bool


async def update_rider_location(
    redis: Redis,
    *,
    rider_id: UUID,
    lat: float,
    lng: float,
    now_ts: float | None = None,
) -> float:
    """Save a rider's latest coordinates and refresh their online timestamp.

    Uses a Redis pipeline so both commands travel in one network round trip and
    execute together inside one MULTI/EXEC transaction block.

    Args:
        redis: Shared async Redis client.
        rider_id: UUID of the rider sending the ping.
        lat: Latitude in [-90, 90].
        lng: Longitude in [-180, 180].
        now_ts: Optional Unix timestamp override used by tests.

    Returns:
        The Unix timestamp recorded in `riders:last_seen`.
    """
    ts = time.time() if now_ts is None else now_ts
    member = str(rider_id)

    async with redis.pipeline(transaction=True) as pipe:
        # Redis GEOADD order is (longitude, latitude, member_id).
        pipe.geoadd(RIDERS_GEO_KEY, (lng, lat, member))
        pipe.zadd(RIDERS_LAST_SEEN_KEY, {member: ts})
        await pipe.execute()

    return ts


async def seed_rider_locations(
    redis: Redis,
    riders: list[tuple[UUID, float, float]],
    *,
    now_ts: float | None = None,
) -> None:
    """Batch-insert initial rider locations into Redis in one pipeline.

    Args:
        redis: Shared async Redis client.
        riders: List of (rider_id, lat, lng) tuples.
        now_ts: Optional Unix timestamp override used by tests.
    """
    if not riders:
        return

    ts = time.time() if now_ts is None else now_ts
    async with redis.pipeline(transaction=True) as pipe:
        for rider_id, lat, lng in riders:
            member = str(rider_id)
            pipe.geoadd(RIDERS_GEO_KEY, (lng, lat, member))
            pipe.zadd(RIDERS_LAST_SEEN_KEY, {member: ts})
        await pipe.execute()


async def remove_rider_locations(redis: Redis, rider_ids: list[str]) -> None:
    """Remove specific riders from both Redis keys (used by test cleanup)."""
    if not rider_ids:
        return

    # Redis stores GEO data in a sorted set under the hood, so ZREM removes it cleanly.
    async with redis.pipeline(transaction=True) as pipe:
        pipe.zrem(RIDERS_LAST_SEEN_KEY, *rider_ids)
        pipe.zrem(RIDERS_GEO_KEY, *rider_ids)
        await pipe.execute()


async def prune_offline_riders(
    redis: Redis,
    *,
    offline_seconds: int = 60,
    now_ts: float | None = None,
) -> list[str]:
    """Delete riders who have not pinged within the last `offline_seconds`.

    Example:
        If `now_ts = 1000` and `offline_seconds = 60`, cutoff is `940`.
        Any rider with `last_seen < 940` is marked offline and removed from both
        `riders:last_seen` and `riders:geo`.

    Returns:
        List of rider ID strings removed during this cleanup pass.
    """
    now = time.time() if now_ts is None else now_ts
    cutoff = now - offline_seconds

    return list(
        await redis.eval(_PRUNE_LUA, 2, RIDERS_LAST_SEEN_KEY, RIDERS_GEO_KEY, f"({cutoff}")
    )


async def find_nearest_online_riders(
    redis: Redis,
    *,
    lat: float,
    lng: float,
    radius_km: float,
    limit: int = 20,
    offline_seconds: int = 60,
    now_ts: float | None = None,
) -> list[NearbyRider]:
    """Return online riders within `radius_km`, ordered from closest to farthest.

    Step 1: Prune riders silent longer than `offline_seconds`.
    Step 2: Run GEOSEARCH around (lng, lat) to get nearby candidates and distances.
    Step 3: Double-check each candidate's timestamp with ZMSCORE so a rider who
            went stale right between Step 1 and Step 2 is never returned.

    Args:
        redis: Shared async Redis client.
        lat: Restaurant latitude in [-90, 90].
        lng: Restaurant longitude in [-180, 180].
        radius_km: Maximum search distance in kilometers.
        limit: Max number of nearby riders to fetch.
        offline_seconds: Silence window after which a rider is treated as offline.
        now_ts: Optional Unix timestamp override used by tests.

    Returns:
        NearbyRider objects sorted closest first.
    """
    now = time.time() if now_ts is None else now_ts
    cutoff = now - offline_seconds

    # Step 1: Drop stale riders so they do not crowd out active riders in `count=limit`.
    await prune_offline_riders(redis, offline_seconds=offline_seconds, now_ts=now)

    # Step 2: Search within radius_km around the target point (closest first).
    raw_matches = await redis.geosearch(
        RIDERS_GEO_KEY,
        longitude=lng,
        latitude=lat,
        radius=radius_km,
        unit="km",
        sort="ASC",
        count=limit,
        withdist=True,
    )
    if not raw_matches:
        return []

    # Step 3: Fetch all candidate timestamps in one ZMSCORE call and filter stale ones.
    candidate_ids = [str(item[0]) for item in raw_matches]
    scores = await redis.zmscore(RIDERS_LAST_SEEN_KEY, candidate_ids)

    nearby: list[NearbyRider] = []
    for (member, distance), last_seen in zip(raw_matches, scores, strict=True):
        if last_seen is None or float(last_seen) < cutoff:
            continue
        nearby.append(NearbyRider(rider_id=UUID(str(member)), distance_km=float(distance)))

    return nearby


async def get_rider_location(
    redis: Redis,
    rider_id: UUID,
    *,
    offline_seconds: int = 60,
    now_ts: float | None = None,
) -> RiderLocation | None:
    """Read one rider's latest coordinates and whether they are still online.

    Returns None if the rider has never pinged (or was already pruned).
    """
    now = time.time() if now_ts is None else now_ts
    member = str(rider_id)

    async with redis.pipeline(transaction=False) as pipe:
        pipe.geopos(RIDERS_GEO_KEY, member)
        pipe.zscore(RIDERS_LAST_SEEN_KEY, member)
        positions, last_seen = await pipe.execute()

    pos = positions[0] if positions else None
    if pos is None or last_seen is None:
        return None

    # GEOPOS returns (longitude, latitude).
    lng, lat = float(pos[0]), float(pos[1])
    seen_ts = float(last_seen)
    online = (now - seen_ts) <= offline_seconds

    return RiderLocation(
        rider_id=rider_id,
        lat=lat,
        lng=lng,
        last_seen=seen_ts,
        online=online,
    )
