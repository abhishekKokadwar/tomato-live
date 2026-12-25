"""Tests for LLM tool calling and its guard, reasons for lateness, ops metrics, and request logs."""

import json
import logging
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import update

from app.core.config import Settings, settings
from app.core.logs import JsonFormatter
from app.core.security import ActorRole
from app.main import app, lifespan
from app.models.order import Order
from app.services import support
from app.services.dispatch import accept_offer, run_dispatch_tick
from tests.test_m5_dispatch import live_env  # noqa: F401
from tests.test_m8_hardening import _auth, _client, _offer_for, _seed

FACTS = {
    "get_order_status": {"order_id": "ord-1", "status": "PICKED_UP", "age_minutes": 44.6},
    "get_dispatch_history": {"expired_offers": 2, "minutes_per_stage": {"restaurant": 31.2}},
    "get_rider_eta": {"eta_minutes": 7, "remaining_km": 2.35, "rider_online": True},
    "classify_delay_reason": {"delay_reason": "RIDER_EN_ROUTE_TO_DROPOFF", "is_delayed": False},
}


class FakeModel:
    """Plays back a scripted conversation and records what it was sent."""

    def __init__(self, monkeypatch, *messages: dict) -> None:
        self.script, self.requests = list(messages), []
        monkeypatch.setattr(settings, "llm_api_key", "test-key")
        monkeypatch.setattr(support.httpx.AsyncClient, "post", self.post)

    async def post(self, url, **kwargs):
        self.requests.append(json.loads(json.dumps(kwargs["json"])))
        message = self.script.pop(0)

        class Response:
            def raise_for_status(self):
                return None

            def json(self):
                return {"choices": [{"message": message}]}

        return Response()


def _call(*names: str) -> dict:
    calls = [
        {"id": f"c{i}", "type": "function", "function": {"name": n, "arguments": "{}"}}
        for i, n in enumerate(names)
    ]
    # A provider-specific extra, which has to be sent back untouched.
    return {"role": "assistant", "content": None, "tool_calls": calls, "extra_content": {"sig": "abc"}}


def _say(text: str) -> dict:
    return {"role": "assistant", "content": text}


async def _ask(question: str = "Where is my order?"):
    return await support._try_llm_answer(
        question=question, tool_outputs=FACTS, real_status="PICKED_UP"
    )


async def test_model_calls_tools_and_gets_the_real_facts_unit(monkeypatch) -> None:
    good = "Your order is PICKED_UP and about 7 minutes away."
    model = FakeModel(
        monkeypatch, _call("get_order_status", "get_rider_eta"), _call("drop_tables"), _say(good)
    )
    assert await _ask() == (good, ["get_order_status", "get_rider_eta"])

    first, second, third = model.requests
    assert [t["function"]["name"] for t in first["tools"]] == list(FACTS)
    # No tool takes an argument, so a question cannot point one at another order.
    assert all(t["function"]["parameters"]["properties"] == {} for t in first["tools"])
    assert not any("PICKED_UP" in str(m["content"]) for m in first["messages"])
    assert second["messages"][2]["extra_content"] == {"sig": "abc"}
    assert json.loads(second["messages"][3]["content"]) == FACTS["get_order_status"]
    assert json.loads(third["messages"][-1]["content"]) == {"error": "unknown tool"}


async def test_backup_models_go_only_to_openrouter_unit(monkeypatch) -> None:
    monkeypatch.setattr(settings, "llm_model", "main, backup")
    for url, models in (("https://openrouter.ai/api/v1", ["main", "backup"]), ("https://x/v1", None)):
        monkeypatch.setattr(settings, "llm_base_url", url)
        model = FakeModel(monkeypatch, _say("no tools"))
        await _ask()
        assert model.requests[0]["model"] == "main"
        assert model.requests[0].get("models") == models


def test_openrouter_key_name_is_accepted_unit(monkeypatch) -> None:
    monkeypatch.delenv("LLM_API_KEY", raising=False)
    monkeypatch.setenv("OPENROUTER_API_KEY", "k")
    assert Settings(_env_file=None).llm_api_key == "k"


@pytest.mark.parametrize(
    "reply",
    [
        "Your food is DELIVERED.",  # Wrong status.
        "It is PICKED_UP, in fact already DELIVERED.",  # The right one plus a wrong one.
        "Status PICKED_UP: your order has been delivered!",  # A wrong one in plain words.
        "It is PICKED_UP but was cancelled.",
        "It is PICKED_UP and will arrive in 25 minutes.",  # Invented number.
        "It is on the way.",  # Leaves out the status.
        "",
    ],
)
async def test_replies_that_do_not_match_the_facts_are_rejected_unit(monkeypatch, reply) -> None:
    FakeModel(monkeypatch, _call("get_order_status"), _say(reply))
    assert await _ask() is None


@pytest.mark.parametrize(
    "reply",
    [
        "Order ord-1 is PICKED_UP. It has not been delivered yet, but is 2.35 km away.",
        "It is PICKED_UP and will be delivered in 7 minutes. It has taken 45 minutes so far, "
        "31 of them at the restaurant.",
    ],
)
async def test_replies_that_match_the_facts_are_kept_unit(monkeypatch, reply) -> None:
    FakeModel(monkeypatch, _call("get_order_status"), _say(reply))
    assert (await _ask())[0] == reply


async def test_model_that_skips_tools_loops_or_breaks_is_ignored_unit(monkeypatch) -> None:
    FakeModel(monkeypatch, _say("It is PICKED_UP."))
    assert await _ask() is None, "right by luck, but it never looked"
    FakeModel(monkeypatch, *[_call("get_order_status")] * support.LLM_MAX_TURNS)
    assert await _ask() is None
    FakeModel(monkeypatch, {"tool_calls": [{"no": "function"}]})
    assert await _ask() is None


async def test_late_order_on_the_move_says_what_took_so_long_live(
    live_env, monkeypatch  # noqa: F811
) -> None:
    """'Why is it late?' needs a cause even when the current step is going fine."""
    monkeypatch.setattr(settings, "llm_api_key", "")
    session_factory, redis, *_ = live_env
    now = datetime.now(UTC)
    _, (rider,), (order, newer) = await _seed(
        live_env, lat=55.0, rider_lngs=[0.001], orders=2, now=now
    )
    await run_dispatch_tick(session_factory, redis, now=now, max_items=1)
    offer = await _offer_for(session_factory, order.id)
    async with session_factory() as session:
        await accept_offer(session, rider_id=rider.id, offer_id=offer.id, now=now)
        ordered_at = now - timedelta(minutes=50)
        await session.execute(
            update(Order).where(Order.id == order.id).values(created_at=ordered_at)
        )
        await session.execute(update(Order).where(Order.id == newer.id).values(status="CANCELLED"))
        await session.commit()

    async with lifespan(app), _client() as client:
        body = (
            await client.post(
                "/api/support/ask",
                json={"question": "Why is it late?"},
                headers=_auth(order.customer_id, ActorRole.CUSTOMER),
            )
        ).json()
    # Picks the order still under way, not the newer cancelled one.
    assert body["order_id"] == str(order.id)
    assert body["is_delayed"] is True
    assert "the restaurant getting it ready, at 50 min" in body["answer"]
    assert body["llm_tools_used"] == []


async def test_ops_metrics_show_the_queue_live(live_env) -> None:  # noqa: F811
    session_factory, redis, actor_ids, *_ = live_env
    now = datetime.now(UTC)
    await _seed(live_env, lat=56.0, rider_lngs=[0.001], orders=2, capacity=1, now=now)
    await run_dispatch_tick(session_factory, redis, now=now + timedelta(seconds=2), max_items=2)
    admin = uuid.uuid4()
    async with lifespan(app), _client() as client:
        denied = await client.get("/api/support/ops/metrics", headers=_auth(admin, ActorRole.RIDER))
        resp = await client.get("/api/support/ops/metrics", headers=_auth(admin, ActorRole.ADMIN))
    assert denied.status_code == 403
    body = resp.json()
    # Other tests share this database, so only lower bounds are certain.
    assert body["orders_waiting_for_rider"] >= 1
    assert body["offers_awaiting_reply"] >= 1
    assert body["riders_online"] >= 1
    assert body["last_hour"]["offers_by_outcome"]["PENDING"] >= 1
    assert body["last_hour"]["ready_to_first_offer_seconds_p95"] >= 0


async def test_each_request_has_an_id_and_one_json_log_line_unit(monkeypatch) -> None:
    lines: list[dict] = []

    class Capture(logging.Handler):
        def emit(self, record):
            lines.append(json.loads(self.format(record)))

    async def broken():
        raise RuntimeError("boom")

    handler = Capture()
    handler.setFormatter(JsonFormatter())
    monkeypatch.setattr(app.router, "routes", list(app.router.routes))
    app.add_api_route("/broken", broken)
    transport = ASGITransport(app=app, raise_app_exceptions=False)
    async with lifespan(app), AsyncClient(transport=transport, base_url="http://test") as client:
        logging.getLogger("app").addHandler(handler)
        try:
            denied = await client.get("/api/auth/me")
            crashed = await client.get("/broken")
        finally:
            logging.getLogger("app").removeHandler(handler)

    assert (denied.status_code, crashed.status_code) == (401, 500)
    assert crashed.json()["error"]["code"] == "INTERNAL_ERROR"
    by_id = {r.headers["x-request-id"]: r for r in (denied, crashed)}
    assert len(by_id) == 2
    done = [line for line in lines if line["message"] == "request"]
    assert [(line["path"], line["status"]) for line in done] == [("/api/auth/me", 401), ("/broken", 500)]
    assert [line["request_id"] for line in done] == list(by_id)
    [crash] = [line for line in lines if "exception" in line]
    assert "boom" in crash["exception"] and crash["request_id"] == crashed.headers["x-request-id"]
