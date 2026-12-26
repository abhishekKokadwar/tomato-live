"""Shared pytest configuration.

Turns off the automatic background dispatch loop inside FastAPI lifespan so unit
tests stay fast and deterministic. Dispatch tests call run_dispatch_tick() directly
(or launch concurrent worker tasks explicitly) to test races reliably.
"""

import pytest

from app.core.config import settings


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Mark each test "integration" if it needs PostgreSQL or Redis, else "unit".

    A test that needs them says so with a live_* fixture or "_live" in its name. One that
    forgets fails in the unit job, which has neither.
    """
    for item in items:
        live = "_live" in item.originalname or {"live_db", "live_env"} & set(item.fixturenames)
        item.add_marker("integration" if live else "unit")


@pytest.fixture(autouse=True)
def _disable_background_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "enable_dispatch_worker", False)
    # The limiter has its own test; unit tests run without Redis.
    monkeypatch.setattr(settings, "rate_limit_enabled", False)
    # Most tests order by name and price; menu pricing has its own tests.
    monkeypatch.setattr(settings, "enable_eval_hooks", True)
    # A real key in .env must never be spent by tests.
    monkeypatch.setattr(settings, "llm_api_key", "")
