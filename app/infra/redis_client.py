from fastapi import Request
from redis.asyncio import Redis

from app.core.config import settings


def create_redis_client() -> Redis:
    return Redis.from_url(settings.redis_url, decode_responses=True)


async def get_redis(request: Request) -> Redis:
    return request.app.state.redis


async def check_redis(client: Redis) -> bool:
    try:
        return bool(await client.ping())
    except Exception:
        return False
