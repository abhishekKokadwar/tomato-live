"""Order status transition rules (M2).

This file is pure Python logic with no database queries and no HTTP code.
It answers two questions whenever someone tries to change an order's status:
1. Is this caller allowed to make that move? (If not -> 403 Forbidden)
2. Is that move legal from the order's current status? (If not -> 409 Conflict)

Example happy path:
    PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED
"""

from fastapi import status

from app.core.errors import AppError
from app.core.security import ActorRole
from app.models.order import OrderStatus, PaymentStatus

# Map of: current_status -> set of statuses the order is allowed to move to next.
#
# Reading this table:
# - PLACED can move to ACCEPTED or CANCELLED (not straight to DELIVERED).
# - ACCEPTED can move to READY or CANCELLED.
# - READY can move to PICKED_UP or CANCELLED (who can cancel READY is checked below).
# - PICKED_UP can only move to DELIVERED (cannot cancel once food is on the road).
# - DELIVERED and CANCELLED are empty sets: once reached, the order never changes again.
# - Notice no status contains itself, so sending READY -> READY is rejected.
ALLOWED_TRANSITIONS: dict[OrderStatus, frozenset[OrderStatus]] = {
    OrderStatus.PLACED: frozenset({OrderStatus.ACCEPTED, OrderStatus.CANCELLED}),
    OrderStatus.ACCEPTED: frozenset({OrderStatus.READY, OrderStatus.CANCELLED}),
    OrderStatus.READY: frozenset({OrderStatus.PICKED_UP, OrderStatus.CANCELLED}),
    OrderStatus.PICKED_UP: frozenset({OrderStatus.DELIVERED}),
    OrderStatus.DELIVERED: frozenset(),
    OrderStatus.CANCELLED: frozenset(),
}


def validate_transition(
    *,
    current_status: OrderStatus,
    target_status: OrderStatus,
    payment_status: PaymentStatus,
    actor_role: ActorRole,
    is_owner_customer: bool,
    is_owner_restaurant: bool,
    is_assigned_rider: bool,
) -> None:
    """Check whether an actor can move an order from current_status to target_status.

    Args:
        current_status: The order's status right now in Postgres.
        target_status: The new status the caller asked for.
        payment_status: The order's payment state (PENDING, SUCCEEDED, FAILED).
        actor_role: Role from the caller's verified JWT.
        is_owner_customer: True if caller.id == order.customer_id.
        is_owner_restaurant: True if caller.id == order.restaurant_id.
        is_assigned_rider: True if caller.id == order.rider_id.

    Raises:
        AppError(403): If the caller's role or ownership does not allow this move.
        AppError(409): If the move skips a step, repeats a state, cancels too late,
            or tries to accept an unpaid order.
    """
    # Step 1: Check WHO is asking before checking the order's current status.
    # Example: if a random customer tries to mark an order DELIVERED, we return
    # 403 right away so strangers cannot guess what status the order is in.
    _check_permission(
        target_status=target_status,
        actor_role=actor_role,
        is_owner_customer=is_owner_customer,
        is_owner_restaurant=is_owner_restaurant,
        is_assigned_rider=is_assigned_rider,
    )

    # Step 2: Check whether this jump is in ALLOWED_TRANSITIONS.
    # Example: PLACED -> DELIVERED is not in ALLOWED_TRANSITIONS[PLACED] -> 409.
    # We use 409 (Conflict) because the request format and role are fine, but
    # the move clashes with the order's current status.
    if target_status not in ALLOWED_TRANSITIONS[current_status]:
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="INVALID_TRANSITION",
            message=f"Cannot move order from {current_status.value} to {target_status.value}",
        )

    # Step 3: Block customers from cancelling after the food is already READY.
    # Customers can cancel in PLACED or ACCEPTED. Once food is cooked (READY),
    # only the restaurant or an admin can cancel it.
    if (
        target_status == OrderStatus.CANCELLED
        and actor_role == ActorRole.CUSTOMER
        and current_status == OrderStatus.READY
    ):
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="CANNOT_CANCEL_READY",
            message="Customers cannot cancel an order after it is READY",
        )

    # Step 4: Block accepting an order until the payment webhook confirms payment.
    # Example: order is PLACED and payment_status is PENDING -> 409 PAYMENT_REQUIRED.
    if target_status == OrderStatus.ACCEPTED and payment_status != PaymentStatus.SUCCEEDED:
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="PAYMENT_REQUIRED",
            message="Order cannot be accepted before payment succeeds",
        )


def _check_permission(
    *,
    target_status: OrderStatus,
    actor_role: ActorRole,
    is_owner_customer: bool,
    is_owner_restaurant: bool,
    is_assigned_rider: bool,
) -> None:
    """Verify both role and ownership for this exact order.

    Who can trigger each target status:
        - ADMIN: any status (support/ops override).
        - ACCEPTED, READY: only the restaurant that received this order.
        - PICKED_UP, DELIVERED: only the rider assigned to this order.
        - CANCELLED: the customer who placed it, or the restaurant that owns it.

    Why ownership flags matter:
        Checking role alone would let Restaurant A mark Restaurant B's order READY,
        or let Rider A mark Rider B's order DELIVERED.
    """
    if actor_role == ActorRole.ADMIN:
        return

    if target_status in (OrderStatus.ACCEPTED, OrderStatus.READY):
        if actor_role == ActorRole.RESTAURANT and is_owner_restaurant:
            return
    elif target_status in (OrderStatus.PICKED_UP, OrderStatus.DELIVERED):
        if actor_role == ActorRole.RIDER and is_assigned_rider:
            return
    elif target_status == OrderStatus.CANCELLED:
        if (actor_role == ActorRole.CUSTOMER and is_owner_customer) or (
            actor_role == ActorRole.RESTAURANT and is_owner_restaurant
        ):
            return

    raise AppError(
        status_code=status.HTTP_403_FORBIDDEN,
        code="FORBIDDEN",
        message=f"Not allowed to transition order to {target_status.value}",
    )
