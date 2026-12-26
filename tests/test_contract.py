"""The brief's contract, written out by hand so a rename or a loosened rule fails here."""

import pytest

from app.core.errors import AppError
from app.core.security import ActorRole
from app.main import app
from app.models.order import OrderStatus as S
from app.models.order import PaymentStatus
from app.services.order_state import validate_transition
from app.services.support import LLM_TOOLS

ENDPOINTS = {
    "POST /api/orders",
    "GET /api/orders/{}",
    "POST /api/orders/{}/status",
    "GET /api/orders/{}/track",
    "POST /api/riders/{}/location",
    "GET /api/riders/{}/offers",
    "POST /api/riders/{}/offers/{}/accept",
    "POST /api/payments/webhook",
    "POST /api/support/ask",
    "POST /api/eval/actors",
}
LEGAL = {
    (S.PLACED, S.ACCEPTED),
    (S.ACCEPTED, S.READY),
    (S.READY, S.PICKED_UP),
    (S.PICKED_UP, S.DELIVERED),
    (S.PLACED, S.CANCELLED),
    (S.ACCEPTED, S.CANCELLED),
    (S.READY, S.CANCELLED),
}


def _move(current: S, target: S, role: ActorRole) -> None:
    validate_transition(
        current_status=current,
        target_status=target,
        payment_status=PaymentStatus.SUCCEEDED,
        actor_role=role,
        is_owner_customer=False,
        is_owner_restaurant=False,
        is_assigned_rider=False,
    )


def test_required_endpoints_and_order_fields_exist() -> None:
    spec = app.openapi()
    served = {
        f"{method.upper()} " + "/".join("{}" if p.startswith("{") else p for p in path.split("/"))
        for path, operations in spec["paths"].items()
        for method in operations
    }
    assert served >= ENDPOINTS
    created = spec["paths"]["/api/orders"]["post"]["responses"]["201"]
    name = created["content"]["application/json"]["schema"]["$ref"].split("/")[-1]
    assert {"id", "status", "total"} <= set(spec["components"]["schemas"][name]["properties"])


def test_support_tool_names() -> None:
    assert {t["function"]["name"] for t in LLM_TOOLS} == {
        "get_order_status",
        "get_dispatch_history",
        "get_rider_eta",
        "classify_delay_reason",
    }


@pytest.mark.parametrize("target", list(S))
@pytest.mark.parametrize("current", list(S))
def test_only_the_legal_moves_are_possible_even_for_an_admin(current: S, target: S) -> None:
    if (current, target) in LEGAL:
        _move(current, target, ActorRole.ADMIN)
        return
    with pytest.raises(AppError) as error:
        _move(current, target, ActorRole.ADMIN)
    assert (error.value.status_code, error.value.code) == (409, "INVALID_TRANSITION")


@pytest.mark.parametrize("role", [r for r in ActorRole if r != ActorRole.ADMIN])
@pytest.mark.parametrize("target", list(S))
def test_nobody_can_move_an_order_that_is_not_theirs(target: S, role: ActorRole) -> None:
    with pytest.raises(AppError) as error:
        _move(S.READY, target, role)
    assert error.value.status_code == 403
