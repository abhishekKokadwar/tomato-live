"""Background async dispatch worker (M4).

Can run in two ways:
1. Inside FastAPI lifespan as an asyncio task (enabled by default via
   ENABLE_DISPATCH_WORKER=true) so one deployable serves API + dispatch.
2. As a standalone process (`uv run python -m app.workers.dispatch_worker`)
   when scaling dispatch workers independently from API servers.

Because every job claim uses PostgreSQL `FOR UPDATE SKIP LOCKED`, running
multiple workers at the same time is safe and avoids double assignment.
"""

import asyncio
import logging

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.core.logs import setup_logging
from app.infra.db import SessionLocal, dispose_engine
from app.infra.redis_client import create_redis_client
from app.services.dispatch import run_dispatch_tick

logger = logging.getLogger(__name__)


async def run_dispatch_loop(
    session_factory: async_sessionmaker[AsyncSession],
    redis: Redis,
    *,
    poll_interval: float | None = None,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Poll for expired offers and pending dispatch jobs until cancelled."""
    interval = settings.dispatch_poll_interval_seconds if poll_interval is None else poll_interval

    while stop_event is None or not stop_event.is_set():
        try:
            # Dispatching is mostly waiting on Postgres, so several orders go at once.
            # SKIP LOCKED keeps these tasks apart just as it does separate processes.
            async with asyncio.TaskGroup() as group:
                for _ in range(settings.dispatch_concurrency):
                    group.create_task(run_dispatch_tick(session_factory, redis))
        except asyncio.CancelledError:
            raise
        except Exception:
            # Keep the worker alive on transient DB/Redis hiccups; the next tick retries.
            logger.exception("Dispatch tick failed; retrying after %.2fs", interval)

        await asyncio.sleep(interval)


async def _main() -> None:
    setup_logging()
    redis = create_redis_client()
    try:
        logger.info("Starting standalone dispatch worker")
        await run_dispatch_loop(SessionLocal, redis)
    finally:
        await redis.aclose()
        await dispose_engine()


if __name__ == "__main__":
    asyncio.run(_main())
