"""Rate limiting backed by Redis, so limits hold across every API process.

ponytail: fixed 60s window, so a caller can burst up to 2x the limit across a window
boundary. Switch to a sliding window or token bucket if that ever matters.
"""

import time

from fastapi import Depends, Request, status
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import settings
from app.core.errors import AppError
from app.core.security import ActorContext, get_current_actor
from app.infra.redis_client import get_redis

WINDOW_SECONDS = 60


async def _hit(redis: Redis, scope: str, caller: str, limit: int) -> None:
    if not settings.rate_limit_enabled:
        return
    now = int(time.time())
    key = f"rl:{scope}:{caller}:{now // WINDOW_SECONDS}"
    try:
        async with redis.pipeline(transaction=True) as pipe:
            pipe.incr(key)
            pipe.expire(key, WINDOW_SECONDS * 2)
            count, _ = await pipe.execute()
    except RedisError:
        return  # Fail open: a Redis blip must not lock every user out.

    if count > limit:
        retry_after = WINDOW_SECONDS - now % WINDOW_SECONDS
        raise AppError(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            code="RATE_LIMITED",
            message=f"Too many requests, retry in {retry_after}s",
            details={"limit_per_minute": limit, "retry_after_seconds": retry_after},
            headers={"Retry-After": str(retry_after)},
        )


def limit_by_ip(scope: str, setting: str):
    """For unauthenticated routes such as login, where there is no actor yet."""

    async def dependency(request: Request, redis: Redis = Depends(get_redis)) -> None:
        caller = request.client.host if request.client else "unknown"
        await _hit(redis, scope, caller, getattr(settings, setting))

    return dependency


def limit_by_actor(scope: str, setting: str):
    """For authenticated routes. Keyed by actor so riders behind one NAT don't share a budget."""

    async def dependency(
        actor: ActorContext = Depends(get_current_actor),
        redis: Redis = Depends(get_redis),
    ) -> None:
        await _hit(redis, scope, str(actor.id), getattr(settings, setting))

    return dependency
