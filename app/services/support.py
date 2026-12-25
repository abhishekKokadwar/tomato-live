"""Grounded AI support and ops delay classification (M7).

Core design rule:
    Never invent an order status, ETA, or delay reason. Every answer comes from
    real tool calls reading PostgreSQL and Redis:
    1. get_order_status()      -> real order row (checks role + ownership FIRST)
    2. get_dispatch_history()  -> real dispatch_jobs and dispatch_offers counts
    3. get_rider_eta()         -> real Redis rider location + Haversine ETA
    4. classify_delay_reason() -> deterministic ops label from the facts above

Optional LLM phrasing:
    If LLM_API_KEY is configured, we pass only the verified tool outputs to
    the model and check that the reply still matches the real order status. If no
    key is set (or the LLM call fails or contradicts the status), we return a
    clear deterministic answer built directly from the tool outputs.
"""

import logging
import re
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import httpx
from fastapi import status
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.errors import AppError
from app.core.security import ActorContext, ActorRole
from app.models.actor import Actor
from app.models.dispatch import DispatchJob, DispatchJobStatus, DispatchOffer, OfferStatus
from app.models.order import Order, OrderStatus, PaymentStatus
from app.services.location_store import get_rider_location
from app.services.tracking import order_eta, traffic_factor


logger = logging.getLogger(__name__)

HEAVY_TRAFFIC = 1.4  # traffic_factor() from here up is worth telling the customer about.
LATENESS_QUESTION = re.compile(r"\b(late|delay\w*|why|long|slow|stuck)\b", re.IGNORECASE)


async def _resolve_order_for_actor(
    db: AsyncSession,
    *,
    order_id: UUID | None,
    actor: ActorContext,
) -> Order:
    """Load the requested order (or a customer's latest order) and check ownership.

    Checking ownership inside the tool layer guarantees that even if an attacker
    uses prompt tricks in `question`, another user's order data is never read or
    sent to any answer builder or external LLM.
    """
    if order_id is None:
        if actor.role == ActorRole.CUSTOMER:
            order = await db.scalar(
                select(Order)
                .where(Order.customer_id == actor.id)
                .order_by(Order.created_at.desc())
                .limit(1)
            )
            if order is None:
                raise AppError(
                    status_code=status.HTTP_404_NOT_FOUND,
                    code="ORDER_NOT_FOUND",
                    message="No orders found for this customer",
                )
            return order
        raise AppError(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            code="VALIDATION_ERROR",
            message="order_id is required for non-customer callers",
        )

    order = await db.scalar(select(Order).where(Order.id == order_id))
    if order is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="ORDER_NOT_FOUND",
            message="Order not found",
        )

    is_authorized = (
        actor.role == ActorRole.ADMIN
        or actor.id == order.customer_id
        or actor.id == order.restaurant_id
        or (order.rider_id is not None and actor.id == order.rider_id)
    )
    if not is_authorized:
        raise AppError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN",
            message="You do not have access to this order",
        )
    return order


def tool_format_order_status(order: Order, *, now: datetime) -> dict[str, Any]:
    """Tool 1: summarize real order status, payment state, and age in minutes."""
    created = order.created_at if order.created_at.tzinfo else order.created_at.replace(tzinfo=UTC)
    updated = order.updated_at if order.updated_at.tzinfo else order.updated_at.replace(tzinfo=UTC)
    age_minutes = round(max(0.0, (now - created).total_seconds() / 60.0), 1)
    since_update_minutes = round(max(0.0, (now - updated).total_seconds() / 60.0), 1)

    return {
        "order_id": str(order.id),
        "status": order.status,
        "payment_status": order.payment_status,
        "total": float(order.total),
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "age_minutes": age_minutes,
        "minutes_in_current_status": since_update_minutes,
    }


async def tool_get_dispatch_history(db: AsyncSession, *, order_id: UUID) -> dict[str, Any]:
    """Tool 2: inspect real dispatch job and offer records in Postgres."""
    job = await db.scalar(select(DispatchJob).where(DispatchJob.order_id == order_id))
    offers = (
        await db.scalars(select(DispatchOffer).where(DispatchOffer.order_id == order_id))
    ).all()

    return {
        "job_status": job.status if job else None,
        "attempts": job.attempts if job else 0,
        "total_offers": len(offers),
        "pending_offers": sum(1 for o in offers if o.status == OfferStatus.PENDING.value),
        "expired_offers": sum(1 for o in offers if o.status == OfferStatus.EXPIRED.value),
        "accepted_offers": sum(1 for o in offers if o.status == OfferStatus.ACCEPTED.value),
    }


async def tool_get_rider_eta(
    db: AsyncSession,
    redis: Redis,
    *,
    order: Order,
    now_ts: float,
) -> dict[str, Any]:
    """Tool 3: fetch real rider GPS freshness from Redis and compute live ETA."""
    rider_loc = eta = None
    if order.rider_id is not None:
        rider_loc = await get_rider_location(
            redis,
            order.rider_id,
            offline_seconds=settings.rider_offline_seconds,
            now_ts=now_ts,
        )
        restaurant = await db.scalar(select(Actor).where(Actor.id == order.restaurant_id))
        eta = await order_eta(redis, order, restaurant, rider_loc, now_ts=now_ts)

    other_stops = None
    if eta is not None:
        # A READY order's own restaurant pickup is not somebody else's stop.
        other_stops = eta.stops_before - (eta.target == "pickup_then_dropoff")
    return {
        "rider_assigned": order.rider_id is not None,
        "rider_online": bool(rider_loc and rider_loc.online) if order.rider_id else None,
        "eta_seconds": eta.seconds if eta else None,
        "remaining_km": eta.remaining_km if eta else None,
        "eta_target": eta.target if eta else None,
        "other_stops_first": other_stops,
        "traffic_factor": round(traffic_factor(now_ts), 2) if eta else None,
    }


def tool_classify_delay_reason(
    *,
    order_info: dict[str, Any],
    dispatch_info: dict[str, Any],
    rider_info: dict[str, Any],
    accept_delay_minutes: int | None = None,
    prep_delay_minutes: int | None = None,
) -> dict[str, Any]:
    """Tool 4: classify an order's state or delay reason for ops dashboards.

    Example labels:
        - PAYMENT_PENDING: customer placed order, webhook not received yet.
        - WAITING_RESTAURANT_ACCEPT: paid, waiting for restaurant to accept.
        - KITCHEN_PREP_DELAY: accepted, still being prepared past threshold.
        - OFFER_TIMED_OUT: READY, no rider yet, at least one offer expired.
        - WAITING_RIDER_RESPONSE: READY, currently waiting on a pending offer.
        - DISPATCH_EXHAUSTED: READY, automatic dispatch gave up, ops must requeue.
        - NO_RIDER_AVAILABLE: READY, no rider offered yet or none free in radius.
        - RIDER_SIGNAL_LOST: rider assigned/picked up, no GPS ping in > 60s.
        - RIDER_EN_ROUTE_TO_PICKUP / RIDER_EN_ROUTE_TO_DROPOFF: normal delivery leg.
    """
    order_status = order_info["status"]
    payment_status = order_info["payment_status"]
    mins_in_state = float(order_info["minutes_in_current_status"])
    accept_limit = (
        settings.support_accept_delay_minutes
        if accept_delay_minutes is None
        else accept_delay_minutes
    )
    prep_limit = (
        settings.support_prep_delay_minutes
        if prep_delay_minutes is None
        else prep_delay_minutes
    )

    if order_status == OrderStatus.DELIVERED.value:
        return {"delay_reason": "ORDER_DELIVERED", "is_delayed": False}
    if order_status == OrderStatus.CANCELLED.value:
        return {"delay_reason": "ORDER_CANCELLED", "is_delayed": False}

    if order_status == OrderStatus.PLACED.value:
        if payment_status == PaymentStatus.FAILED.value:
            return {"delay_reason": "PAYMENT_FAILED", "is_delayed": True}
        if payment_status == PaymentStatus.PENDING.value:
            return {"delay_reason": "PAYMENT_PENDING", "is_delayed": True}
        return {
            "delay_reason": "WAITING_RESTAURANT_ACCEPT",
            "is_delayed": mins_in_state >= accept_limit,
        }

    if order_status == OrderStatus.ACCEPTED.value:
        return {
            "delay_reason": "KITCHEN_PREP_DELAY" if mins_in_state >= prep_limit else "PREPARING",
            "is_delayed": mins_in_state >= prep_limit,
        }

    # Paid orders already on the move are late once the whole journey runs too long.
    running_late = order_info.get("age_minutes", 0) >= settings.support_total_delay_minutes

    if order_status == OrderStatus.READY.value:
        if not rider_info["rider_assigned"]:
            if dispatch_info["job_status"] == DispatchJobStatus.EXHAUSTED.value:
                return {"delay_reason": "DISPATCH_EXHAUSTED", "is_delayed": True}
            if dispatch_info["pending_offers"] > 0:
                return {"delay_reason": "WAITING_RIDER_RESPONSE", "is_delayed": False}
            if dispatch_info["expired_offers"] > 0:
                return {"delay_reason": "OFFER_TIMED_OUT", "is_delayed": True}
            return {"delay_reason": "NO_RIDER_AVAILABLE", "is_delayed": True}
        if rider_info["rider_online"] is False:
            return {"delay_reason": "RIDER_SIGNAL_LOST", "is_delayed": True}
        return {"delay_reason": "RIDER_EN_ROUTE_TO_PICKUP", "is_delayed": running_late}

    if order_status == OrderStatus.PICKED_UP.value:
        if rider_info["rider_online"] is False:
            return {"delay_reason": "RIDER_SIGNAL_LOST", "is_delayed": True}
        return {"delay_reason": "RIDER_EN_ROUTE_TO_DROPOFF", "is_delayed": running_late}

    return {"delay_reason": "UNKNOWN", "is_delayed": False}


def compose_grounded_answer(
    *,
    order_info: dict[str, Any],
    dispatch_info: dict[str, Any],
    rider_info: dict[str, Any],
    delay_info: dict[str, Any],
) -> str:
    """Build a plain-English answer strictly from verified tool outputs."""
    order_id = order_info["order_id"]
    status_val = order_info["status"]
    reason = delay_info["delay_reason"]
    eta_seconds = rider_info["eta_seconds"]
    eta_text = (
        f" Current ETA is about {max(1, round(eta_seconds / 60))} minute(s)"
        f" ({rider_info['remaining_km']} km remaining)."
        if eta_seconds is not None
        else ""
    )

    # .get(): only orders with a live ETA have these.
    if (stops := rider_info.get("other_stops_first") or 0) > 0:
        eta_text += f" Your rider has {stops} other stop(s) to make before you."
    if (rider_info.get("traffic_factor") or 0) >= HEAVY_TRAFFIC:
        eta_text += " The estimate allows for the usual heavy traffic at this hour."

    if dispatch_info["expired_offers"] > 0:
        eta_text += (
            f" Finding a rider took longer than usual:"
            f" {dispatch_info['expired_offers']} earlier offer(s) timed out."
        )

    messages = {
        "PAYMENT_PENDING": (
            f"Order {order_id} is {status_val} and waiting for payment confirmation."
        ),
        "PAYMENT_FAILED": (
            f"Order {order_id} is {status_val} because payment failed."
        ),
        "WAITING_RESTAURANT_ACCEPT": (
            f"Order {order_id} is {status_val} and paid. It is waiting for the restaurant "
            f"to accept ({order_info['minutes_in_current_status']} min so far)."
        ),
        "PREPARING": (
            f"Order {order_id} is {status_val}. The restaurant is preparing your food "
            f"({order_info['minutes_in_current_status']} min so far)."
        ),
        "KITCHEN_PREP_DELAY": (
            f"Order {order_id} is {status_val} and delayed at the restaurant: kitchen prep "
            f"has taken {order_info['minutes_in_current_status']} min."
        ),
        "WAITING_RIDER_RESPONSE": (
            f"Order {order_id} is {status_val}. Food is ready and an offer is waiting on a "
            f"nearby rider right now (expired offers so far: {dispatch_info['expired_offers']})."
        ),
        "OFFER_TIMED_OUT": (
            f"Order {order_id} is {status_val} and delayed because no rider accepted yet. "
            f"{dispatch_info['expired_offers']} offer(s) timed out and dispatch is retrying."
        ),
        "DISPATCH_EXHAUSTED": (
            f"Order {order_id} is {status_val} and delayed: no rider accepted it in time "
            f"({dispatch_info['expired_offers']} offer(s) timed out), automatic dispatch has "
            f"stopped, and our operations team needs to reassign it."
        ),
        "NO_RIDER_AVAILABLE": (
            f"Order {order_id} is {status_val} and waiting for dispatch: no free online rider "
            f"has been offered yet (dispatch attempts: {dispatch_info['attempts']})."
        ),
        "RIDER_SIGNAL_LOST": (
            f"Order {order_id} is {status_val} with an assigned rider, but we have not received "
            f"a GPS update from the rider in over {settings.rider_offline_seconds} seconds."
        ),
        "RIDER_EN_ROUTE_TO_PICKUP": (
            f"Order {order_id} is {status_val}. A rider is assigned and heading to the "
            f"restaurant for pickup.{eta_text}"
        ),
        "RIDER_EN_ROUTE_TO_DROPOFF": (
            f"Order {order_id} is {status_val}. Your rider is on the way to you.{eta_text}"
        ),
        "ORDER_DELIVERED": f"Order {order_id} is {status_val}.",
        "ORDER_CANCELLED": f"Order {order_id} is {status_val}.",
    }
    return messages.get(reason, f"Order {order_id} is currently {status_val}.")


async def _try_llm_answer(
    *,
    question: str,
    tool_outputs: dict[str, Any],
    real_status: str,
) -> str | None:
    """Optionally phrase the answer with an OpenAI-compatible model, strictly grounded.

    Returns None when LLM_API_KEY is unset, the HTTP call fails, or the model's
    reply does not explicitly echo the real order status (guard against drift).
    """
    if not settings.llm_api_key:
        return None

    system_prompt = (
        "You are Tomato Live order support. Answer the user's question using ONLY "
        "the JSON tool outputs provided. Always state the exact order status from "
        "the tool data. Never invent statuses, ETAs, or reasons not present in the data. "
        "Keep the answer to 1 to 3 concise sentences."
    )
    user_payload = f"Question: {question}\nTool outputs: {tool_outputs}"

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                f"{settings.llm_base_url}/chat/completions",
                headers={"Authorization": f"Bearer {settings.llm_api_key}"},
                json={
                    "model": settings.llm_model,
                    "temperature": 0,
                    "messages": [
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_payload},
                    ],
                },
            )
            resp.raise_for_status()
            content = str(resp.json()["choices"][0]["message"]["content"]).strip()
    except Exception as exc:
        # Without this, a wrong key would look exactly like having no key.
        logger.warning("LLM call failed, using the template answer: %r", exc)
        return None

    # Statuses are upper-case codes, so "will be delivered soon" is still allowed.
    invented = any(s.value in content for s in OrderStatus if s.value != real_status)
    if real_status not in content or invented:
        return None
    return content


async def ask_support(
    db: AsyncSession,
    redis: Redis,
    *,
    question: str,
    order_id: UUID | None,
    actor: ActorContext,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Run all four real tools and return a grounded support answer + trace."""
    current = datetime.now(UTC) if now is None else now
    order = await _resolve_order_for_actor(db, order_id=order_id, actor=actor)

    order_info = tool_format_order_status(order, now=current)
    dispatch_info = await tool_get_dispatch_history(db, order_id=order.id)
    rider_info = await tool_get_rider_eta(db, redis, order=order, now_ts=current.timestamp())
    delay_info = tool_classify_delay_reason(
        order_info=order_info,
        dispatch_info=dispatch_info,
        rider_info=rider_info,
    )

    tool_calls = [
        {"tool": "get_order_status", "result": order_info},
        {"tool": "get_dispatch_history", "result": dispatch_info},
        {"tool": "get_rider_eta", "result": rider_info},
        {"tool": "classify_delay_reason", "result": delay_info},
    ]

    llm_answer = await _try_llm_answer(
        question=question,
        tool_outputs={item["tool"]: item["result"] for item in tool_calls},
        real_status=order_info["status"],
    )
    if llm_answer is not None:
        answer = llm_answer
        grounded_by = "llm_with_tools"
    else:
        answer = compose_grounded_answer(
            order_info=order_info,
            dispatch_info=dispatch_info,
            rider_info=rider_info,
            delay_info=delay_info,
        )
        if not delay_info["is_delayed"] and LATENESS_QUESTION.search(question):
            answer += " It is not currently flagged as delayed."
        grounded_by = "deterministic_tools"

    return {
        "order_id": order_info["order_id"],
        "status": order_info["status"],
        "delay_reason": delay_info["delay_reason"],
        "is_delayed": delay_info["is_delayed"],
        "answer": answer,
        "eta_seconds": rider_info["eta_seconds"],
        "tool_calls": tool_calls,
        "grounded_by": grounded_by,
    }


async def list_ops_delays(
    db: AsyncSession,
    redis: Redis,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Classify all active (non-terminal) orders for the ops dashboard."""
    current = datetime.now(UTC) if now is None else now
    active_orders = (
        await db.scalars(
            select(Order)
            .where(
                Order.status.notin_(
                    [OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value]
                )
            )
            .order_by(Order.created_at.asc())
        )
    ).all()

    counts: dict[str, int] = {}
    items: list[dict[str, Any]] = []
    for order in active_orders:
        order_info = tool_format_order_status(order, now=current)
        dispatch_info = await tool_get_dispatch_history(db, order_id=order.id)
        rider_info = await tool_get_rider_eta(db, redis, order=order, now_ts=current.timestamp())
        delay_info = tool_classify_delay_reason(
            order_info=order_info,
            dispatch_info=dispatch_info,
            rider_info=rider_info,
        )
        reason = delay_info["delay_reason"]
        counts[reason] = counts.get(reason, 0) + 1
        items.append(
            {
                "order_id": order_info["order_id"],
                "status": order_info["status"],
                "delay_reason": reason,
                "is_delayed": delay_info["is_delayed"],
                "age_minutes": order_info["age_minutes"],
                "expired_offers": dispatch_info["expired_offers"],
                "eta_seconds": rider_info["eta_seconds"],
            }
        )

    return {"counts_by_reason": counts, "orders": items}
