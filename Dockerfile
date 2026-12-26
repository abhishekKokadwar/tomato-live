FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.11.14 /uv /bin/uv
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PYTHONUNBUFFERED=1 PATH="/app/.venv/bin:$PATH"

COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project
COPY alembic.ini ./
COPY alembic alembic
COPY app app
COPY scripts scripts

# Readable by the app user even if the source was checked out with a strict umask.
RUN useradd --system app && chmod -R a+rX alembic.ini alembic app scripts
USER app
EXPOSE 8000

# Two API processes, each with its own dispatch loop; SKIP LOCKED keeps them from colliding.
# Trusting X-Forwarded-For is safe only because port 8000 is reachable solely via the proxy.
CMD ["sh", "-c", "alembic upgrade head && exec uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000} --workers ${WEB_CONCURRENCY:-2} --proxy-headers --forwarded-allow-ips='*' --no-access-log"]
