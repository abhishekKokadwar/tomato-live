# Tomato Live

[![CI](https://github.com/abhishekKokadwar/tomato-live/actions/workflows/ci.yml/badge.svg)](https://github.com/abhishekKokadwar/tomato-live/actions/workflows/ci.yml)

> **50,000 orders a day in one city.**
> **Food turns `READY`. Two workers race for the same rider.**
> **A customer taps "Place Order" twice on flaky 4G. A payment webhook replays ten seconds later.**

Tomato Live is a FastAPI, PostgreSQL, and Redis backend for order dispatch and live delivery tracking. No order goes to two riders, no rider exceeds capacity, forged or replayed payment webhooks are rejected, and customers watch rider movement and ETA live over Server-Sent Events (SSE).

**Live:** https://15-252-52-209.sslip.io (opens the interactive API docs)

## Feature status

| Requirement | Status | Where |
| --- | --- | --- |
| M1 Auth, roles, validation, one error format | Done | `app/core/`, `app/routers/auth.py` |
| M2 Order state machine, idempotent creation | Done | `app/services/order_state.py`, `app/routers/orders.py` |
| M3 Rider locations, 60s offline cutoff | Done | `app/services/location_store.py` |
| M4 Dispatch, 30s offers, safe in parallel | Done | `app/services/dispatch.py`, `app/workers/` |
| M5 Live tracking (SSE) with ETA | Done | `app/services/tracking.py` |
| M6 Signed, idempotent payment webhook | Done | `app/routers/payments.py` |
| M7 Grounded support answers, delay reasons | Done (an LLM calls the tools and answers when `OPENROUTER_API_KEY` is set) | `app/services/support.py` |
| G1 Dispatch race tests | Done | `tests/test_m5_dispatch.py`, `tests/test_m8_hardening.py` |
| G2 Simulator | Done | `scripts/simulate.py` |
| Bonus: batching, surge-aware dispatch, rate limiting | Done | see [Bonus features](#8-bonus-features) |

## Try it live

**In a browser**, at [the live API docs](https://15-252-52-209.sslip.io/docs):

1. Run `POST /api/auth/login` as the customer below, copy the `token`, and paste it into **Authorize**.
2. Run `POST /api/orders` with any `Idempotency-Key` and this body. Send it twice with the same key: you get the same order back.

   ```json
   {
     "restaurant_id": "19ca84bd-14e4-461b-9c50-e11ab789252e",
     "items": [{"name": "Masala Dosa", "qty": 1}]
   }
   ```
3. Run `POST /api/support/ask` with `{"question": "Why is my order not moving?"}`. It should say the payment is pending.

**The whole flow in about 40 seconds**: signed payments, dispatch, live tracking, support, and every bonus feature. Needs [`uv`](https://docs.astral.sh/uv/) and a clone of this repo:

```bash
uv run python scripts/check_live.py --base-url https://15-252-52-209.sslip.io --webhook-secret whsec_aiopen_r2_test
```

## Test logins

`POST /api/auth/login` with password `tomato-demo-2026`:

| Role | Email |
| --- | --- |
| Customer | `customer@demo.tomato.example.com` |
| Restaurant | `restaurant@demo.tomato.example.com` |
| Rider | `rider@demo.tomato.example.com` |
| Admin | `admin@demo.tomato.example.com` |

These are public on purpose, for a demo deployment with no real data. `python -m scripts.seed_demo` creates them. In `/docs`, paste the returned `token` into **Authorize**.

---

## Why this is hard

At first glance, food dispatch sounds like five CRUD routes. Under real concurrency, each naive shortcut breaks:

- Marking `READY` and pushing a job to Redis as two separate calls leaves an order stranded forever if the API crashes in between (**dual-write bug**).
- Checking `SELECT` before `INSERT` for an `Idempotency-Key` still creates duplicate orders when two retries arrive in the same millisecond.
- Protecting rider assignment with a Python `asyncio.Lock` breaks as soon as you run two worker processes or restart.
- Writing every 5-second rider GPS ping to PostgreSQL drives constant disk, WAL, and MVCC churn.
- Expiring a Redis GEO key with `EXPIRE riders:geo 60` drops all riders at once instead of only silent ones.
- Reading a snapshot *before* subscribing to Redis Pub/Sub drops live tracking updates that land in the gap.

Tomato Live handles each of these directly in PostgreSQL, Redis, and FastAPI.

---

## Architecture

```mermaid
flowchart LR
    C["Customer / Restaurant / Rider"] --> API["FastAPI API"]
    P["Payment Provider"] -->|"POST /api/payments/webhook (HMAC)"| API

    API -->|"ACID txns, row locks, durable queue"| PG[("PostgreSQL 16")]
    API -->|"GEOADD, Pub/Sub, route cache"| RD[("Redis 7")]

    W["Async Dispatch Worker"] -->|"FOR UPDATE SKIP LOCKED"| PG
    W -->|"GEOSEARCH + ZMSCORE freshness"| RD

    RD -->|"Pub/Sub order:{id}:events"| SSE["GET /api/orders/:id/track (SSE)"]
    SSE -->|"text/event-stream"| C
```

| Component | Responsibility |
| --- | --- |
| **FastAPI API** (`app/main.py`, `app/routers/`) | JWT auth and role/ownership checks, uniform error envelope, HTTP contracts, SSE streaming, `/docs`, deep `/health`. Never dispatches inside the HTTP request. |
| **PostgreSQL 16** (`app/models/`, `alembic/`) | Source of truth for `actors`, `orders`, `payment_events`, `dispatch_jobs`, and `dispatch_offers`. Enforces uniqueness, check constraints, exact decimal money, and row-level locks. |
| **Redis 7** (`app/services/location_store.py`, `app/services/tracking.py`) | In-memory `riders:geo` and `riders:last_seen` for 5s pings and 60s offline cutoff, active route cache (`order:{id}:route`, `rider:{id}:active_orders`), and Pub/Sub channels (`order:{id}:events`). |
| **Dispatch Worker** (`app/workers/dispatch_worker.py`, `app/services/dispatch.py`) | Polls `dispatch_jobs` every `0.25s`, expires overdue 30-second offers, reserves rider capacity atomically, and rotates to the next nearest eligible rider. Runs inside FastAPI `lifespan` or standalone. |

---

## Core Design Highlights

### 1. Auth, roles, and one error contract
One `actors` table covers `customer`, `restaurant`, `rider`, and `admin` using `VARCHAR + CHECK` constraints. Passwords use Argon2id (`pwdlib[argon2]`), public signup blocks `admin`, login returns the same `401` message for unknown emails and wrong passwords, and tokens are HS256 JWTs carrying only `sub`, `role`, `iat`, and `exp`. Every error returns:

```json
{
  "error": {
    "code": "CONFLICT",
    "message": "Order cannot be accepted before payment succeeds",
    "details": null
  }
}
```

### 2. Order state machine and idempotency
Orders follow `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`, with `CANCELLED` allowed before `PICKED_UP` (customers cannot self-cancel once `READY`; restaurants and admins still can). Prices come from the restaurant's menu, never from the customer: a stale or tampered `unit_price` gets `409 PRICE_MISMATCH`. Totals are computed server-side using Python `Decimal` and stored as `NUMERIC(10, 2)`. `UNIQUE (customer_id, idempotency_key)` plus a SHA-256 `request_hash` ensures concurrent retries return the original order (`200`) instead of creating duplicates, while reusing a key with a changed cart returns `409`. Status updates serialize under `SELECT ... FOR UPDATE`.

### 3. Payment webhook verification and deduplication
`POST /api/payments/webhook` reads exact raw request bytes (`await request.body()`) before JSON parsing, verifies `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` with `hmac.compare_digest()`, rejects timestamps outside a 300-second replay window, and fails closed (`500`) if `PAYMENT_WEBHOOK_SECRET` is empty. Inside the order row lock, `payment_events.event_id` (primary key) guarantees each event runs once; valid duplicates return `200 {"status": "duplicate"}` so providers stop retrying. Mismatched amounts return `400`, late `payment.failed` events never downgrade `SUCCEEDED`, and restaurants can only `ACCEPT` after payment succeeds.

### 4. Rider locations and 60-second offline cutoff
`POST /api/riders/:id/location` writes only to Redis in a single `MULTI/EXEC` pipeline: `GEOADD riders:geo lng lat rider_id` and `ZADD riders:last_seen now rider_id`. Because Redis GEO has no per-member TTL, `riders:last_seen` tracks freshness per rider. Nearest-rider queries first remove riders silent longer than 60 seconds from both keys in one atomic script, run `GEOSEARCH ... ASC WITHDIST`, and double-check timestamps in one `ZMSCORE` call.

### 5. Durable dispatch queue and concurrency safety
Marking an order `READY` inserts a `dispatch_jobs` row in the **same PostgreSQL transaction**, eliminating the dual-write gap. Workers claim jobs FIFO with `FOR UPDATE SKIP LOCKED`, reserve rider capacity (`active_load += 1`) when creating a 30-second `PENDING` offer, and rotate to the next nearest online rider on expiry. Three database invariants back up the logic:
- Partial unique index `uq_dispatch_offers_one_pending_per_order` on `dispatch_offers(order_id) WHERE status = 'PENDING'`.
- `CHECK (active_load >= 0 AND active_load <= capacity)` on `actors`.
- One global lock order across every endpoint and worker: `dispatch_jobs -> orders -> actors -> dispatch_offers`.

An accept that ties with the expiry sweep waits for the same lock and gets `409 OFFER_NOT_ACTIVE`. Accepting at second 31 marks the offer `EXPIRED`, releases the reserved slot immediately, re-queues the job, and returns `409 OFFER_EXPIRED`. Cancelling a `READY` order or marking `DELIVERED` frees the rider slot in the same transaction.

### 6. Live tracking (SSE) and ETA
`GET /api/orders/:id/track` verifies ownership, **subscribes to Redis Pub/Sub before building the snapshot** (preventing missed events mid-setup), refreshes the Redis route cache, and calls `await db.close()` before streaming so open viewers hold zero PostgreSQL connections. A rider with `capacity = 2` fans out one 5-second ping to every order in `rider:{id}:active_orders`, each with its own ETA. The ETA follows the rider through every stop still ahead, adds 2 minutes per earlier stop, and allows for the usual traffic at that hour (`stops_before_yours` and `traffic_factor` show the reasoning). It is `null` once a rider has been silent for 60 seconds. Streams send `: keepalive` comments every 15s and close cleanly on `DELIVERED` or `CANCELLED`.

### 7. Grounded AI support and ops delay classification
`POST /api/support/ask` answers "where is my order?" and "why is it late?" from four tools: `get_order_status`, `get_dispatch_history`, `get_rider_eta`, and `classify_delay_reason`.

- **The model calls the tools.** With `OPENROUTER_API_KEY` set, the model (Nemotron 3.5 Super on OpenRouter's free tier, with two Gemma models as backups) gets the question and the tool list, chooses what to look up, and writes the reply. `llm_tools_used` shows what it called.
- **It cannot reach another order.** Ownership is checked first (`403`), and the tools take no arguments, so no wording of the question can point one at someone else's order.
- **Its reply is checked.** A reply with a wrong status, a number the tools never returned, or no tool call at all is thrown away.
- **It always answers.** Without a key, or when a reply is rejected, a plain answer is built from the same facts. `grounded_by` says which one you got.
- **Late orders get a cause.** Time is split into the restaurant, finding a rider, and the trip, so an order that is moving but late still explains why.

For ops, `GET /api/support/ops/delays` labels every active order (`PAYMENT_PENDING`, `KITCHEN_PREP_DELAY`, `OFFER_TIMED_OUT`, `NO_RIDER_AVAILABLE`, `RIDER_SIGNAL_LOST`, and more) with its slowest stage, and `GET /api/support/ops/metrics` shows whether dispatch is keeping up.

### 8. Bonus features
- **Batching:** a rider already heading to the same restaurant, whose other dropoff is within 2 km, is preferred over a slightly closer rider. The accept response shows `"assignment_reason": "BATCHED"`.
- **Surge-aware assignment:** when nobody within 5 km is free and 3 or more orders are waiting at that restaurant, the search radius doubles (`"SURGE"`).
- **Rate limiting:** Redis counters shared by all processes. Login and signup are limited per IP (30/min); orders, location pings, and support questions per account. Excess calls get `429 RATE_LIMITED` with `Retry-After`.

---

## API Reference

| Method | Path | Auth | Purpose |
| --- | --- | --- | --- |
| `GET` | `/health` | Public | Checks live Postgres (`SELECT 1`) and Redis (`PING`); returns `503` if degraded |
| `POST` | `/api/auth/register` | Public | Creates `customer`, `restaurant`, or `rider` account (`admin` blocked) |
| `POST` | `/api/auth/login` | Public | Issues HS256 JWT (identical `401` on wrong email or password) |
| `GET` | `/api/auth/me` | Any role | Returns current actor profile from Postgres |
| `POST` | `/api/eval/actors` | Env flag | Eval hook gated by `ENABLE_EVAL_HOOKS` (returns `404` when off) |
| `GET` | `/api/restaurants/:id/menu` | Public | Lists a restaurant's items and prices |
| `PUT` | `/api/restaurants/:id/menu` | Owning `restaurant` / `admin` | Replaces the menu |
| `POST` | `/api/orders` | `customer` | Creates order (`Idempotency-Key` header required) |
| `GET` | `/api/orders/:id` | Participant / `admin` | Fetches order JSON including `id`, `status`, and `total` |
| `POST` | `/api/orders/:id/status` | Owner / assigned / `admin` | Advances order state machine under row lock |
| `GET` | `/api/orders/:id/track` | Participant / `admin` | SSE stream: initial `snapshot`, live `status` and `location` + ETA |
| `POST` | `/api/payments/webhook` | `X-Signature` HMAC | Verifies raw-byte HMAC + timestamp window, processes idempotently |
| `POST` | `/api/riders/:id/location` | Owning `rider` / `admin` | Stores ping in Redis GEO and fans out tracking events |
| `GET` | `/api/riders/:id/offers` | Owning `rider` / `admin` | Returns `{"offers": [{"offer_id", "order_id"}]}` (active, unexpired) |
| `POST` | `/api/riders/:id/offers/:offerId/accept` | Owning `rider` / `admin` | Accepts offer within 30s (`409 OFFER_EXPIRED` after timeout) |
| `POST` | `/api/support/ask` | Participant / `admin` | Grounded order Q&A with tool traces and `delay_reason` |
| `GET` | `/api/support/ops/delays` | `admin` | Active orders grouped by delay reason |
| `GET` | `/api/support/ops/metrics` | `admin` | Queue depth, wait for a first offer, offer outcomes, riders online |
| `POST` | `/api/support/ops/orders/:id/redispatch` | `admin` | Requeues an order whose dispatch gave up after 10 minutes |

---

## Project Layout

```text
app/
├── main.py                # FastAPI app, lifespan, routers, /health
├── core/                  # Settings, uniform error handlers, JWT + Argon2id
├── infra/                 # Async PostgreSQL engine/session and Redis client
├── models/                # SQLAlchemy tables (actors, orders, payment_events, dispatch)
├── schemas/               # Pydantic request/response contracts
├── services/              # Pure domain & infra logic (state, HMAC, geo, dispatch, ETA, support)
├── routers/               # Thin HTTP endpoints
└── workers/               # Standalone or in-process dispatch worker loop
alembic/versions/          # Migrations 0001 through 0006
tests/                     # Unit and live Docker integration tests (124 total)
scripts/                   # Load simulator, live contract check, demo logins
Dockerfile, docker-compose.prod.yml   # Production stack
ARCHITECTURE.md            # Diagram, data model, trade-offs, failure cases
```

---

## Setup and Local Run

### Prerequisites
- Python 3.11+ and [`uv`](https://docs.astral.sh/uv/)
- Docker Desktop (for PostgreSQL 16 and Redis 7)

### 1. Start PostgreSQL and Redis
```powershell
docker compose up -d --wait
```

*(Note: `docker-compose.yml` publishes PostgreSQL on host port `5433` -> container `5432` to avoid colliding with a default local Postgres on `5432`.)*

### 2. Configure environment (optional for local dev)
Copy `.env.example` to `.env` and set values as needed:
- `DATABASE_URL` (default `postgresql+asyncpg://tomato:tomato_dev_password@localhost:5433/tomato`)
- `REDIS_URL` (default `redis://localhost:6379/0`)
- `JWT_SECRET` (must be unique and >= 32 chars when `APP_ENV=production`)
- `ENABLE_EVAL_HOOKS` (`false` by default; set `true` for automated evaluation)
- `PAYMENT_WEBHOOK_SECRET` (empty by default; set `whsec_aiopen_r2_test` for evaluation)
- `OPENROUTER_API_KEY` (optional, an [OpenRouter key](https://openrouter.ai/settings/keys); template answers are used when unset). For another OpenAI-style provider, set `LLM_API_KEY`, `LLM_BASE_URL`, and `LLM_MODEL`

### 3. Run migrations and start the API
```powershell
uv sync
uv run alembic upgrade head
uv run uvicorn app.main:app --reload
```

Open `http://localhost:8000/health` and `http://localhost:8000/docs`.

### Running the dispatch worker separately (optional)
By default `ENABLE_DISPATCH_WORKER=true` runs the loop inside FastAPI `lifespan`. To scale workers independently, set `ENABLE_DISPATCH_WORKER=false` on the API and run:
```powershell
uv run python -m app.workers.dispatch_worker
```

---

## Deployment

One Linux host with Docker runs everything: Caddy (automatic HTTPS), the API with its dispatch workers, PostgreSQL, and Redis. Point a domain at the host, open ports 80 and 443, then:

```bash
git clone https://github.com/abhishekKokadwar/tomato-live.git && cd tomato-live
cat > .env <<EOF
SITE_ADDRESS=your-domain.example.com
POSTGRES_PASSWORD=$(openssl rand -hex 24)
JWT_SECRET=$(openssl rand -hex 32)
PAYMENT_WEBHOOK_SECRET=<webhook secret>
ENABLE_EVAL_HOOKS=true
EOF
docker compose -f docker-compose.prod.yml up -d --build --wait
docker compose -f docker-compose.prod.yml exec api python -m scripts.seed_demo
```

Migrations run on start, and containers restart after a reboot. `ENABLE_EVAL_HOOKS` lets anyone create test actors and lets restaurants without a menu take orders priced by the request, because the evaluation tests have no way to create a menu. Leave it off outside an evaluation.

**Backups:** the `backup` service dumps the database on start and then daily, and keeps 7 days. To restore the newest one:

```bash
docker compose -f docker-compose.prod.yml stop api
docker compose -f docker-compose.prod.yml exec backup sh -c 'pg_restore -h postgres -U tomato -d tomato --clean --if-exists "$(ls -t /backups/tomato-*.dump | head -1)"'
docker compose -f docker-compose.prod.yml start api
```

**Logs:** every request logs one JSON line with its ID, which is also returned as `X-Request-ID`. To follow one request: `docker compose -f docker-compose.prod.yml logs api | grep <id>`. Logs are capped at 30 MB per service.

**Uptime:** a [scheduled GitHub Action](.github/workflows/uptime.yml) checks the live site and its certificate, and GitHub emails the owner if it fails. It is scheduled hourly, but GitHub delays or skips scheduled runs: so far they have been 4 to 7 hours apart.

Verify a deployment from anywhere (about 40 seconds, covers the contract and every bonus feature):

```bash
uv run python scripts/check_live.py --base-url https://your-domain.example.com --webhook-secret <webhook secret>
```

---

## Tests

```powershell
uv run pytest -v
```

Latest verified run against Docker PostgreSQL 16 (`localhost:5433`) and Redis 7 (`localhost:6379`) with migrations `0001` through `0006`:

```text
124 passed
```

Coverage includes:
- Health degradation (`200` and `503`)
- Auth, roles, `401` vs `403`, uniform errors, concurrent duplicate signup, Postgres `CHECK` constraint, `eval/actors` gating
- Order creation decimal accuracy (`0.10 + 0.20 == 0.30`), 5-way concurrent `Idempotency-Key` race, concurrent `CANCELLED` vs `PICKED_UP` row-lock race, IDOR checks
- Webhook raw-byte HMAC, 1-space tampering, expired/future timestamps, missing secret fail-closed, amount mismatch, late `payment.failed`, 5-way concurrent duplicate replay returning `200`
- Redis GEO nearest ordering, radius filtering, 60s offline pruning and recovery
- Dispatch `READY -> offer -> accept -> DELIVERED`, accept at second 31 releasing slot immediately, 2-worker parallel race (10 orders, 4 riders x capacity 2 -> exact 8 offers, 0 double offers, 2 still waiting), cancel in `READY` releasing slot
- ETA countdown, extra stops, rush hour, and silent riders; 2-order single-ping fan-out, live SSE `snapshot -> location -> DELIVERED` stream close
- Accept that waits behind the expiry sweep; ping that lands during an offline prune
- Batching and surge preference, dispatch give-up and requeue, status change during SSE connect, `429` limits, inputs PostgreSQL or Redis cannot store
- Ignored offer moving on after 30 seconds with four sweeps racing; dispatch worker surviving an error
- AI support: tool calling, rejection of invented statuses and numbers, cross-customer `403`, cause of lateness, ops endpoints
- Request IDs and JSON logs, including for a crash

- The brief's contract: required endpoints, order fields, and tool names, plus all 36 status moves, legal and illegal

Each layer catches a different kind of regression, and CI runs all of them on every push and pull request:

| Layer | What it runs against | Command |
| --- | --- | --- |
| Lint and unit | Nothing: no database, no network | `uv run ruff check .` and `uv run pytest -m unit` |
| Integration | Real PostgreSQL and Redis, with migrations up, down, and up again | `uv run pytest -m integration` |
| End-to-end | The production stack from `docker-compose.prod.yml`: 100 riders and 300 orders, then the whole contract over HTTP | `scripts/simulate.py`, `scripts/check_live.py` |
| Live | The deployed site: [load test](.github/workflows/live-load.yml) by hand, [uptime check](.github/workflows/uptime.yml) on a schedule | `gh workflow run "Live load test"` |

CI fails below 90% coverage (now 94%)

### Running the load simulator (G2)

```powershell
# With API running with ENABLE_EVAL_HOOKS=true and PAYMENT_WEBHOOK_SECRET set:
uv run python scripts/simulate.py --riders 100 --orders 300 --spread-seconds 20 --timeout-seconds 120 --webhook-secret whsec_sim_local_test
```

Measured on the production stack (`docker-compose.prod.yml`) on a laptop with 2 CPUs given to Docker, with the simulator sharing them. All 300 orders turn `READY` within about 20 seconds, which is six times the pace of 300 in 2 minutes:

```text
Elapsed:                 30.01s
Final API statuses:      {'DELIVERED': 300}
Avg / Max READY->accept: 2.53s / 5.57s
Double assignments:      0
Over-capacity events:    0
Errors:                  0
Result:                  PASS
```

At the pace in the brief, 100 riders and 300 orders in 2 minutes, the [live site passed on 26 December](https://github.com/abhishekKokadwar/tomato-live/actions/runs/51965243586), driven from GitHub's servers: 300 delivered, 0 double assignments, 0 errors, 1.78s average from `READY` to accept.

On the live server, orders in the faster test above waited 0.21s on average for an offer (p95 0.38s).

Of the 2.53s above, orders wait 0.91s on average for an offer (p95 2.40s); the rest is simulated riders polling. Running the API directly on Windows against Docker Desktop is far slower and can drop connections, because of Docker Desktop's port forwarding. Use the containers for load tests.

### Measuring GPS ping throughput

```powershell
uv run python scripts/bench_locations.py --base-url http://127.0.0.1:8000
```

One API container with two processes on a laptop, sharing it with the benchmark, took about 700 authenticated pings per second, or 3,400 riders pinging every 5 seconds. A single ping took 2 ms. Redis alone took about 172,000 `GEOADD` writes per second, so the API is the limit, and adding API processes raises it.

---

## Limitations and Honest Caveats

- **ETA uses typical traffic, not live traffic:** the hourly factors are assumptions, so an accident or a closed road will not show. Distance is straight-line times `1.25`, not a road route. The rider is assumed to go to the nearest stop first.
- **Inline Redis pruning:** `find_nearest_online_riders()` prunes stale riders on each lookup; at 100k+ riders, pruning should move to a periodic background job and Redis should shard by city.
- **SSE Pub/Sub connections:** Each active SSE watcher currently opens one Redis Pub/Sub subscription; very high concurrency should share one subscription per order inside each API worker.
- **Single host:** the live deployment has no failover, and backups sit on the same disk as the database. They cover mistakes, not a lost server. Managed PostgreSQL and Redis are the next step.
- **Free LLM tier:** the key allows 50 free requests a day, about 25 answers. After that, or when every model is busy, the template answer is used.
- **LLM guard is pattern-based:** a wrong number written in words ("ten minutes") would not be caught.
- **No tracing or metrics history:** logs carry request IDs and `/ops/metrics` shows the present, but nothing stores or graphs them over time.

---

## AI usage log

| Date | Tool | Used for | How it was checked |
| --- | --- | --- | --- |
| 22 Dec 2026 | Antigravity and Claude Code | Development and debugging of the first version | 35 tests, the load simulator, and GitHub Actions |
| 25 Dec 2026 | Claude Code (Claude Opus 5.6) | Reviewed the code against the brief. Wrote the batching, surge, rate limiting, and menu features, the dispatch concurrency change, the edge-case fixes, their tests, `scripts/check_live.py`, the container setup, and these docs. A second review found and fixed the accept/expiry race and the offline prune race, and rebuilt the ETA. Later added LLM tool calling with a stricter guard, ops metrics, request logs, backups, and the uptime check, and compared free models with real calls. Added the contract tests and the production-stack CI job | 124 tests; the new tests were confirmed to fail with the fixes removed; load simulator before and after; full contract check on the live deployment |
