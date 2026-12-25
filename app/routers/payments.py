"""Payment webhook endpoint (M6).

Receives signed events from the payment provider:
    POST /api/payments/webhook
    Body: {"id": "evt_123", "type": "payment.succeeded", "data": {"order_id": "...", "amount": 250.0}}
    Header: X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256>

Three protections work together here:
1. Signature check: stops forged requests and old replays (> 5 minutes old).
2. Event ID table (payment_events.event_id PK): stops duplicate replays inside 5 minutes.
3. Row lock on orders (FOR UPDATE): keeps two webhooks for the same order from racing.
"""

from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal

from fastapi import APIRouter, Depends, Header, Request, status
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.errors import AppError
from app.infra.db import get_db
from app.models.order import Order, PaymentStatus
from app.models.payment_event import PaymentEvent
from app.schemas.payments import PaymentWebhookPayload, PaymentWebhookResponse
from app.services.webhook_signature import verify_webhook_signature

router = APIRouter(prefix="/api/payments", tags=["payments"])


def _quantize_money(value: Decimal) -> Decimal:
    """Round a Decimal to 2 decimal places (example: 250 -> 250.00)."""
    return Decimal(value).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


@router.post(
    "/webhook",
    response_model=PaymentWebhookResponse,
    # The handler reads raw bytes to check the signature, so the body is documented by hand.
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "schema": {
                        "type": "object",
                        "required": ["id", "type", "data"],
                        "properties": {
                            "id": {"type": "string"},
                            "type": {"type": "string", "example": "payment.succeeded"},
                            "data": {
                                "type": "object",
                                "required": ["order_id", "amount"],
                                "properties": {
                                    "order_id": {"type": "string", "format": "uuid"},
                                    "amount": {"type": "number", "example": 250.5},
                                },
                            },
                        },
                    }
                }
            },
        }
    },
)
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
    db: AsyncSession = Depends(get_db),
) -> PaymentWebhookResponse:
    """Verify, deduplicate, and apply a payment webhook event.

    Important detail on duplicate events:
        When the same event_id arrives a second time, we return HTTP 200 (not 409).
        Payment providers treat 4xx errors as failed deliveries and keep retrying.
        Returning 200 tells them: "we already handled this event, stop retrying."
    """
    # Step 1: Read the exact raw bytes BEFORE parsing JSON.
    # If FastAPI/Pydantic parsed and re-printed the JSON first, spaces or key order
    # could change and the HMAC signature check would fail even on a real webhook.
    raw_body = await request.body()

    # Step 2: Check X-Signature format, timestamp window (5 min), and HMAC.
    verify_webhook_signature(
        raw_body=raw_body,
        header=x_signature,
        secret=settings.payment_webhook_secret,
        tolerance_seconds=settings.payment_webhook_tolerance_seconds,
    )

    # Step 3: Validate the JSON fields after we know the sender is authentic.
    # Because we read raw_body manually above, FastAPI could not validate it for us.
    try:
        payload = PaymentWebhookPayload.model_validate_json(raw_body)
    except ValidationError as exc:
        raise AppError(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            code="VALIDATION_ERROR",
            message="Invalid payment webhook payload",
            details=[
                {
                    "field": ".".join(str(part) for part in err.get("loc", ())),
                    "message": str(err.get("msg", "Invalid value")),
                    "type": str(err.get("type", "validation_error")),
                }
                for err in exc.errors()
            ],
        ) from exc

    # Step 4: Lock this order's row in Postgres until we commit or roll back.
    # Example: if two copies of evt_123 hit the server at the same millisecond,
    # copy 1 gets the lock and copy 2 waits right here until copy 1 finishes.
    result = await db.execute(
        select(Order).where(Order.id == payload.data.order_id).with_for_update()
    )
    order = result.scalar_one_or_none()
    if order is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="ORDER_NOT_FOUND",
            message="Order not found",
        )

    # Step 5: Check if we already processed this exact event_id before.
    # Checking AFTER the lock ensures copy 2 sees the row copy 1 just saved.
    existing_event = await db.execute(
        select(PaymentEvent).where(PaymentEvent.event_id == payload.id)
    )
    if existing_event.scalar_one_or_none() is not None:
        return PaymentWebhookResponse(
            status="duplicate",
            event_id=payload.id,
            order_id=str(order.id),
            payment_status=order.payment_status,
        )

    # Step 6: Compare money amounts using exact 2-decimal math (not float).
    webhook_amount = _quantize_money(payload.data.amount)
    order_total = _quantize_money(order.total)

    if payload.type == "payment.succeeded":
        # Reject partial or wrong amounts (example: paid 100.00 for a 250.00 order).
        # We raise 400 without saving a payment_event, so the order stays PENDING.
        if webhook_amount != order_total:
            raise AppError(
                status_code=status.HTTP_400_BAD_REQUEST,
                code="AMOUNT_MISMATCH",
                message=f"Payment amount {webhook_amount} does not match order total {order_total}",
            )
        # Only flip payment_status here. The restaurant still explicitly moves
        # order.status from PLACED to ACCEPTED via POST /api/orders/:id/status.
        order.payment_status = PaymentStatus.SUCCEEDED.value
        order.updated_at = datetime.now(UTC)
        outcome = "processed"
    elif payload.type == "payment.failed":
        # Events can arrive out of order. If payment already succeeded, ignore an
        # older payment.failed event instead of flipping SUCCEEDED back to FAILED.
        if order.payment_status == PaymentStatus.PENDING.value:
            order.payment_status = PaymentStatus.FAILED.value
            order.updated_at = datetime.now(UTC)
            outcome = "processed"
        else:
            outcome = "ignored"
    else:
        # Unknown event types return 200 "ignored" so future provider events do not break us.
        outcome = "ignored"

    # Step 7: Save the event_id and the updated order in ONE database transaction.
    # If saving either fails, Postgres rolls back both so they never go out of sync.
    db.add(
        PaymentEvent(
            event_id=payload.id,
            order_id=order.id,
            event_type=payload.type,
            amount=webhook_amount,
        )
    )

    try:
        await db.commit()
    except IntegrityError:
        # Final safety net: if the same event_id arrived concurrently for two
        # different order IDs, the PRIMARY KEY on payment_events.event_id catches it.
        await db.rollback()
        refreshed_order = await db.scalar(select(Order).where(Order.id == payload.data.order_id))
        return PaymentWebhookResponse(
            status="duplicate",
            event_id=payload.id,
            order_id=str(payload.data.order_id),
            payment_status=refreshed_order.payment_status if refreshed_order else "UNKNOWN",
        )

    return PaymentWebhookResponse(
        status=outcome,
        event_id=payload.id,
        order_id=str(order.id),
        payment_status=order.payment_status,
    )
