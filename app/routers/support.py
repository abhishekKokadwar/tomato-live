"""AI support and ops delay classification endpoints (M7)."""

from fastapi import APIRouter, Depends
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import ActorContext, ActorRole, get_current_actor, require_roles
from app.infra.db import get_db
from app.infra.redis_client import get_redis
from app.schemas.support import OpsDelaysResponse, SupportAskRequest, SupportAskResponse
from app.services.support import ask_support, list_ops_delays

router = APIRouter(prefix="/api/support", tags=["support"])


@router.post("/ask", response_model=SupportAskResponse)
async def support_ask(
    payload: SupportAskRequest,
    current: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> SupportAskResponse:
    """Answer 'where is my order?' or 'why is it late?' strictly from real tool data.

    If a customer omits `order_id`, we look up that customer's most recent order.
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
