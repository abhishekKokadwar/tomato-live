"""Application entry point (the switchboard).

This file stays intentionally thin: it only sets up shared resources on startup,
plugs in global error handlers, registers feature routers, and exposes /health.
Business logic belongs in app/services/, not here.
"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

from fastapi import Depends, FastAPI, status
from fastapi.responses import JSONResponse, RedirectResponse
from redis.asyncio import Redis

from app.core.config import settings
from app.core.errors import ERROR_RESPONSES, register_exception_handlers
from app.core.logs import RequestLogMiddleware, setup_logging
from app.infra.db import SessionLocal, check_postgres, dispose_engine
from app.infra.redis_client import check_redis, create_redis_client, get_redis
from app.routers import auth, menu, orders, payments, riders, support
from app.routers import eval as eval_router
from app.workers.dispatch_worker import run_dispatch_loop


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Run startup checks once before serving traffic, and clean up on shutdown.

    - validate_for_env() fails fast if production config is unsafe (for example, default JWT_SECRET).
    - One shared Redis client lives on app.state instead of opening a new connection per request.
    - When ENABLE_DISPATCH_WORKER is true, the background dispatch loop runs alongside the API.
    - Closing Redis, stopping the worker, and disposing the DB pool in `finally` avoids leaks.
    """
    setup_logging()
    settings.validate_for_env()
    app.state.redis = create_redis_client()
    worker_task: asyncio.Task[None] | None = None
    if settings.enable_dispatch_worker:
        worker_task = asyncio.create_task(run_dispatch_loop(SessionLocal, app.state.redis))
    try:
        # Everything above runs before traffic starts; everything below runs on shutdown.
        yield
    finally:
        if worker_task is not None:
            worker_task.cancel()
            with suppress(asyncio.CancelledError):
                await worker_task
        await app.state.redis.aclose()
        await dispose_engine()


app = FastAPI(
    title=settings.app_name,
    version="1.0.0",
    description=(
        "Order dispatch and live tracking.\n\n"
        "**Try it:** log in with `POST /api/auth/login` (demo accounts are in the README), "
        "then paste the `token` into **Authorize**.\n\n"
        "**Order flow:** customer creates an order, the payment webhook confirms it, the "
        "restaurant moves it to `ACCEPTED` and `READY`, the nearest rider gets an offer, "
        "accepts, then moves it to `PICKED_UP` and `DELIVERED`.\n\n"
        "**Errors** always look like `{\"error\": {\"code\", \"message\", \"details\"}}`."
    ),
    lifespan=lifespan,
    responses=ERROR_RESPONSES,
)

# Register global exception handlers BEFORE traffic arrives so every error
# (401, 403, 404, 409, 422, 500) returns one consistent JSON shape:
# {"error": {"code": ..., "message": ..., "details": ...}}.
register_exception_handlers(app)
app.add_middleware(RequestLogMiddleware)

# Plug in each feature module's HTTP routes. Each router owns one URL prefix.
app.include_router(auth.router)         # /api/auth/*     (M1: register, login, me)
app.include_router(eval_router.router)  # /api/eval/*     (eval hook, gated by env flag)
app.include_router(menu.router)         # /api/restaurants/* (menus and prices)
app.include_router(orders.router)       # /api/orders/*   (M2: create, get, status)
app.include_router(payments.router)     # /api/payments/* (M6: signed payment webhook)
app.include_router(riders.router)       # /api/riders/*   (M3/M4: locations, offers, accept)
app.include_router(support.router)      # /api/support/*  (M7: grounded AI support + ops delays)


@app.get("/", include_in_schema=False)
async def root() -> RedirectResponse:
    """Send people who open the bare live link to the interactive API docs."""
    return RedirectResponse("/docs")


@app.get("/health", tags=["system"])
async def health(redis: Redis = Depends(get_redis)) -> JSONResponse:
    """Check real Postgres and Redis connectivity.

    Always returning 200 hides outages when the API process is up but a dependency
    is down. Returning 503 lets load balancers stop routing traffic here until
    Postgres and Redis recover.
    """
    postgres_ok = await check_postgres()
    redis_ok = await check_redis(redis)
    all_ok = postgres_ok and redis_ok

    body = {
        "status": "ok" if all_ok else "degraded",
        "dependencies": {
            "postgres": "up" if postgres_ok else "down",
            "redis": "up" if redis_ok else "down",
        },
    }
    code = status.HTTP_200_OK if all_ok else status.HTTP_503_SERVICE_UNAVAILABLE
    return JSONResponse(status_code=code, content=body)
