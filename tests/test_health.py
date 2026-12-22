from httpx import ASGITransport, AsyncClient

from app.main import app, lifespan


async def test_health_reports_503_when_dependencies_are_down(monkeypatch) -> None:
    async def always_false(*args, **kwargs) -> bool:
        return False

    monkeypatch.setattr("app.main.check_postgres", always_false)
    monkeypatch.setattr("app.main.check_redis", always_false)

    async with lifespan(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.get("/health")

    assert resp.status_code == 503
    assert resp.json() == {
        "status": "degraded",
        "dependencies": {"postgres": "down", "redis": "down"},
    }


async def test_health_reports_200_when_dependencies_are_up(monkeypatch) -> None:
    async def always_true(*args, **kwargs) -> bool:
        return True

    monkeypatch.setattr("app.main.check_postgres", always_true)
    monkeypatch.setattr("app.main.check_redis", always_true)

    async with lifespan(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.get("/health")

    assert resp.status_code == 200
    assert resp.json() == {
        "status": "ok",
        "dependencies": {"postgres": "up", "redis": "up"},
    }
