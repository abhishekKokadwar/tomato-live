"""AI support and ops delay classification endpoints (M7)."""

from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, status
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.rate_limit import limit_by_actor
from app.core.security import ActorContext, ActorRole, get_current_actor, require_roles
from app.infra.db import get_db
from app.infra.redis_client import get_redis
from app.schemas.support import OpsDelaysResponse, SupportAskRequest, SupportAskResponse
from app.services.dispatch import requeue_exhausted_job
from app.services.support import ask_support, dispatch_metrics, list_ops_delays

router = APIRouter(prefix="/api/support", tags=["support"])


@router.post(
    "/ask",
    response_model=SupportAskResponse,
    dependencies=[Depends(limit_by_actor("support", "rate_limit_support_per_minute"))],
)
async def support_ask(
    payload: SupportAskRequest,
    current: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> SupportAskResponse:
    """Answer 'where is my order?' or 'why is it late?' strictly from real tool data.

    If a customer omits `order_id`, we use their latest unfinished order, or their latest one.
    If a caller passes another user's `order_id`, ownership fails with 403 before
    any order facts are read into the answer or optional LLM prompt.
    """
    result = await ask_support(
        db,
        redis,
        question=payload.question,
        order_id=payload.order_id,
        actor=current,
    )
    return SupportAskResponse(**result)


@router.get("/ops/delays", response_model=OpsDelaysResponse)
async def ops_delays(
    _: ActorContext = Depends(require_roles(ActorRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> OpsDelaysResponse:
    """Return active orders grouped by real delay reason (admin only)."""
    result = await list_ops_delays(db, redis)
    return OpsDelaysResponse(**result)


@router.get("/ops/metrics")
async def ops_metrics(
    _: ActorContext = Depends(require_roles(ActorRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict[str, Any]:
    """Queue depth, dispatch wait, offer outcomes, and riders online (admin only)."""
    return await dispatch_metrics(db, redis)


@router.post("/ops/orders/{order_id}/redispatch", status_code=status.HTTP_204_NO_CONTENT)
async def ops_redispatch(
    order_id: UUID,
    _: ActorContext = Depends(require_roles(ActorRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> None:
    """Requeue an order whose automatic dispatch gave up (admin only)."""
    await requeue_exhausted_job(db, order_id)
