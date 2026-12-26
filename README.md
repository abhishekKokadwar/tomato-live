# Tomato Live: Order Dispatch and Live Tracking

**A backend that gives every ready order to exactly one rider, and lets the customer watch it arrive.**

[![CI](https://github.com/abhishekKokadwar/tomato-live/actions/workflows/ci.yml/badge.svg)](https://github.com/abhishekKokadwar/tomato-live/actions/workflows/ci.yml)

**Live application:** [15-252-52-209.sslip.io](https://15-252-52-209.sslip.io) (opens the interactive API docs) · **Design document:** [ARCHITECTURE.md](ARCHITECTURE.md)

**Contents:** [Features](#feature-status) · [Results](#results) · [Screenshots](#screenshots) · [Try it live](#try-it-live) · [Test logins](#test-logins) · [Architecture](#system-architecture) · [How it works](#how-it-works) · [API](#api-reference) · [Setup](#installation-and-setup) · [Deployment](#deployment) · [Testing](#testing) · [Limitations](#limitations-and-honest-caveats) · [AI usage log](#ai-usage-log)

## Problem Statement

Tomato handles 50,000 orders a day in one city. When food is ready, the nearest free rider must be assigned within seconds. No order may go to two riders, no rider may carry more than they can, and customers must see the rider move live with an ETA.

Each of these has an obvious shortcut that breaks under real traffic:

| Shortcut | What goes wrong | What Tomato Live does |
| --- | --- | --- |
| Mark the order `READY`, then push a job to Redis | A crash in between strands the order forever | Writes the job in the same PostgreSQL transaction |
| Check for an `Idempotency-Key`, then insert | Two retries in the same millisecond create two orders | Lets a unique constraint decide |
| Guard riders with an in-process lock | Fails as soon as a second process runs | Uses row locks and a partial unique index |
| Save every GPS ping to PostgreSQL | Constant disk writes for data that is stale in 5 seconds | Keeps only the latest position, in Redis |
| Put one expiry on the whole Redis GEO key | Every rider goes offline at once | Tracks when each rider was last seen |
| Read the order, then subscribe to updates | Updates that land in the gap are lost | Subscribes first, then reads |

## Solution Overview

Tomato Live is one FastAPI service with a background dispatch worker. **PostgreSQL** holds everything that must never be wrong: orders, payments, the dispatch queue and rider assignments. **Redis** holds what changes quickly and can be rebuilt: rider positions, live events and rate limits. Customers follow their order over Server-Sent Events (SSE), and an AI support endpoint answers questions using only real order data.

## Feature Status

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
| Bonus: batching, surge-aware dispatch, rate limiting | Done | see [Bonus features](#bonus-features) |

## Results

| Check | Result |
| --- | --- |
| **Evaluation load on the live site**: 100 riders, 300 orders in 2 minutes ([run](https://github.com/abhishekKokadwar/tomato-live/actions/runs/51965243586)) | 300 delivered, **0 double assignments**, 0 riders over capacity, 0 errors |
| Time from `READY` to a rider accepting, same run | 1.78s average, 3.89s worst |
| Automated tests | 124 passing, 94% coverage |
| GPS pings through one API container on a laptop | About 700 per second, or 3,400 riders pinging every 5 seconds |

How these were measured is under [Testing](#testing).

## Screenshots

**Interactive API docs on the live site**

<img src="docs/screenshots/api-docs.png" width="850" alt="Tomato Live API docs, with the order flow explained and the auth, eval and restaurant endpoints listed">

**AI support answering "Where is my order?" from real order data**

The status and the 7 minutes both come from the tool results shown below the answer.

<img src="docs/screenshots/support-answer.png" width="850" alt="Support response: status PICKED_UP, arriving in about 7 minutes, with the get_order_status and get_dispatch_history tool results">

**Every push runs unit, integration and end-to-end tests**

<img src="docs/screenshots/ci-run.png" width="850" alt="GitHub Actions run with lint and unit tests, integration tests and migrations, and end-to-end on the production stack all passing">

**Live tracking stream**

Events from the same order on the live site, shortened. The ETA drops as the rider moves:

```text
event: status    {"status": "READY",     "eta_seconds": 793, "remaining_km": 4.05, "eta_target": "pickup_then_dropoff"}
event: status    {"status": "PICKED_UP", "eta_seconds": 673, "remaining_km": 4.05, "eta_target": "dropoff"}
event: location  {"status": "PICKED_UP", "eta_seconds": 577, "remaining_km": 3.48, "eta_target": "dropoff"}
event: location  {"status": "PICKED_UP", "eta_seconds": 513, "remaining_km": 3.09, "eta_target": "dropoff"}
event: location  {"status": "PICKED_UP", "eta_seconds": 449, "remaining_km": 2.7,  "eta_target": "dropoff"}
event: status    {"status": "DELIVERED", "eta_seconds": null}
```

## Try It Live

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

## Test Logins

`POST /api/auth/login` with password `tomato-demo-2026`:

| Role | Email |
| --- | --- |
| Customer | `customer@demo.tomato.example.com` |
| Restaurant | `restaurant@demo.tomato.example.com` |
| Rider | `rider@demo.tomato.example.com` |
| Admin | `admin@demo.tomato.example.com` |

These are public on purpose, for a demo deployment with no real data. `python -m scripts.seed_demo` creates them. In `/docs`, paste the returned `token` into **Authorize**.

## System Architecture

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

### Order Lifecycle

```mermaid
stateDiagram-v2
    direction LR
    [*] --> PLACED
    PLACED --> ACCEPTED: restaurant, after payment
    ACCEPTED --> READY: food is ready
    READY --> PICKED_UP: assigned rider
    PICKED_UP --> DELIVERED
    PLACED --> CANCELLED
    ACCEPTED --> CANCELLED
    READY --> CANCELLED: restaurant or admin
    DELIVERED --> [*]
    CANCELLED --> [*]
```

### Dispatch Flow

```mermaid
flowchart LR
    A["Order READY + job saved together"] --> B["Worker claims the job"]
    B --> C{"Free rider online in range?"}
    C -->|No| D["Wait and retry"] --> B
    C -->|Yes| E["Reserve a slot, send a 30s offer"]
    E --> F{"Accepted in time?"}
    F -->|Yes| G["Rider assigned"]
    F -->|No| H["Release the slot"] --> B
```

After 10 minutes without a rider, dispatch gives up and an admin can requeue the order.

## How It Works

[ARCHITECTURE.md](ARCHITECTURE.md) has the data model, the alternatives considered and the failure cases for each part.

### Auth, Roles and Errors
- One `actors` table covers `customer`, `restaurant`, `rider` and `admin`. Public signup cannot create an admin.
- Passwords use Argon2id. Login returns the same `401` for an unknown email and a wrong password.
- Tokens are HS256 JWTs carrying only `sub`, `role`, `iat` and `exp`.
- Every error has the same shape:

```json
{
  "error": {
    "code": "CONFLICT",
    "message": "Order cannot be accepted before payment succeeds",
    "details": null
  }
}
```

### Orders and Idempotency
- Only the moves in the diagram above are allowed. Customers cannot cancel once the order is `READY`; restaurants and admins still can.
- Prices come from the restaurant's menu, never from the customer. A stale or tampered `unit_price` gets `409 PRICE_MISMATCH`.
- Totals use Python `Decimal` and are stored as `NUMERIC(10, 2)`.
- `UNIQUE (customer_id, idempotency_key)` plus a hash of the request means a retry returns the original order (`200`), and reusing a key with a different cart returns `409`.
- Status updates lock the order row with `SELECT ... FOR UPDATE`, so they happen one at a time.

### Payment Webhook
- The signature is checked against the exact raw bytes, before any JSON parsing, using `hmac.compare_digest()`.
- Timestamps more than 300 seconds off are rejected, and a missing secret fails closed (`500`).
- `payment_events.event_id` is a primary key, so each event runs once. A repeat returns `200 {"status": "duplicate"}` so the provider stops retrying.
- A wrong amount returns `400`, and a late `payment.failed` never undoes a success.

### Rider Locations
- Each ping updates two Redis keys in one step: the position (`riders:geo`) and the time last seen (`riders:last_seen`). PostgreSQL is not touched.
- Redis GEO cannot expire one member, so the second key decides who is online. Riders silent for more than 60 seconds are removed by one atomic script before each search.
- The nearest riders come from `GEOSEARCH`, sorted by distance.

### Dispatch Without Double Assignment
- Workers claim jobs with `FOR UPDATE SKIP LOCKED`, so two workers never take the same one.
- A slot is reserved when the offer is made, not when it is accepted, so capacity cannot be oversold.
- Two rules in the database back up the code:
  - A partial unique index allows only one `PENDING` offer per order.
  - `CHECK (active_load >= 0 AND active_load <= capacity)` on every rider.
- Every endpoint and worker takes locks in the same order, which avoids deadlocks: `dispatch_jobs -> orders -> actors -> dispatch_offers`.
- **Accepting too late:** at second 31 the offer is marked `EXPIRED`, the slot is released, the job goes back in the queue, and the rider gets `409 OFFER_EXPIRED`. An accept that ties with the expiry sweep waits for the same lock and gets `409 OFFER_NOT_ACTIVE`.

### Live Tracking and ETA
- The stream subscribes to events **before** reading the order, so nothing is missed while connecting.
- It closes its database connection before streaming, so open viewers hold no PostgreSQL connections.
- One ping from a rider with two orders updates both customers, each with their own ETA.
- The ETA counts every stop still ahead, adds 2 minutes per earlier stop, and allows for usual traffic at that hour. `stops_before_yours` and `traffic_factor` show the reasoning.
- The ETA is `null` once a rider has been silent for 60 seconds. The stream closes on `DELIVERED` or `CANCELLED`.

### Grounded AI Support
`POST /api/support/ask` answers "where is my order?" and "why is it late?" from four tools: `get_order_status`, `get_dispatch_history`, `get_rider_eta`, and `classify_delay_reason`.

- **The model calls the tools.** With `OPENROUTER_API_KEY` set, the model (Nemotron 3.5 Super on OpenRouter's free tier, with two Gemma models as backups) gets the question and the tool list, chooses what to look up, and writes the reply. `llm_tools_used` shows what it called.
- **It cannot reach another order.** Ownership is checked first (`403`), and the tools take no arguments, so no wording of the question can point one at someone else's order.
- **Its reply is checked.** A reply with a wrong status, a number the tools never returned, or no tool call at all is thrown away.
- **It always answers.** Without a key, or when a reply is rejected, a plain answer is built from the same facts. `grounded_by` says which one you got.
- **Late orders get a cause.** Time is split into the restaurant, finding a rider, and the trip, so an order that is moving but late still explains why.

For ops, `GET /api/support/ops/delays` labels every active order (`PAYMENT_PENDING`, `KITCHEN_PREP_DELAY`, `OFFER_TIMED_OUT`, `NO_RIDER_AVAILABLE`, `RIDER_SIGNAL_LOST`, and more) with its slowest stage, and `GET /api/support/ops/metrics` shows whether dispatch is keeping up.

### Bonus Features
- **Batching:** a rider already heading to the same restaurant, whose other dropoff is within 2 km, is preferred over a slightly closer rider. The accept response shows `"assignment_reason": "BATCHED"`.
- **Surge-aware assignment:** when nobody within 5 km is free and 3 or more orders are waiting at that restaurant, the search radius doubles (`"SURGE"`).
- **Rate limiting:** Redis counters shared by all processes. Login and signup are limited per IP (30/min); orders, location pings, and support questions per account. Excess calls get `429 RATE_LIMITED` with `Retry-After`.

## Tech Stack

![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?style=for-the-badge&logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-FF4438?style=for-the-badge&logo=redis&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Caddy](https://img.shields.io/badge/Caddy-1F88C0?style=for-the-badge&logo=caddy&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub%20Actions-2088FF?style=for-the-badge&logo=githubactions&logoColor=white)
![AWS EC2](https://img.shields.io/badge/AWS%20EC2-FF9900?style=for-the-badge)

## API Reference

Interactive version: [15-252-52-209.sslip.io/docs](https://15-252-52-209.sslip.io/docs)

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
docs/screenshots/          # Images used in this README
scripts/                   # Load simulator, live contract check, demo logins
Dockerfile, docker-compose.prod.yml   # Production stack
ARCHITECTURE.md            # Diagram, data model, trade-offs, failure cases
```

## Installation and Setup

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

### 4. Running the dispatch worker separately (optional)
By default `ENABLE_DISPATCH_WORKER=true` runs the loop inside FastAPI `lifespan`. To scale workers independently, set `ENABLE_DISPATCH_WORKER=false` on the API and run:
```powershell
uv run python -m app.workers.dispatch_worker
```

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

## Testing

```powershell
uv run pytest -v
```

124 tests, 94% coverage. CI fails below 90%. Each layer catches a different kind of regression, and CI runs the first three on every push and pull request:

| Layer | What it runs against | Command |
| --- | --- | --- |
| Lint and unit | Nothing: no database, no network | `uv run ruff check .` and `uv run pytest -m unit` |
| Integration | Real PostgreSQL and Redis, with migrations up, down, and up again | `uv run pytest -m integration` |
| End-to-end | The production stack from `docker-compose.prod.yml`: 100 riders and 300 orders, then the whole contract over HTTP | `scripts/simulate.py`, `scripts/check_live.py` |
| Live | The deployed site: [load test](.github/workflows/live-load.yml) by hand, [uptime check](.github/workflows/uptime.yml) on a schedule | `gh workflow run "Live load test"` |

<details>
<summary><b>What the tests cover</b></summary>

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

</details>

### Load Simulator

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

### GPS Ping Throughput

```powershell
uv run python scripts/bench_locations.py --base-url http://127.0.0.1:8000
```

One API container with two processes on a laptop, sharing it with the benchmark, took about 700 authenticated pings per second, or 3,400 riders pinging every 5 seconds. A single ping took 2 ms. Redis alone took about 172,000 `GEOADD` writes per second, so the API is the limit, and adding API processes raises it.

## Limitations and Honest Caveats

- **ETA uses typical traffic, not live traffic:** the hourly factors are assumptions, so an accident or a closed road will not show. Distance is straight-line times `1.25`, not a road route. The rider is assumed to go to the nearest stop first.
- **Inline Redis pruning:** `find_nearest_online_riders()` prunes stale riders on each lookup; at 100k+ riders, pruning should move to a periodic background job and Redis should shard by city.
- **SSE Pub/Sub connections:** Each active SSE watcher currently opens one Redis Pub/Sub subscription; very high concurrency should share one subscription per order inside each API worker.
- **Single host:** the live deployment has no failover, and backups sit on the same disk as the database. They cover mistakes, not a lost server. Managed PostgreSQL and Redis are the next step.
- **Free LLM tier:** the key allows 50 free requests a day, about 25 answers. After that, or when every model is busy, the template answer is used.
- **LLM guard is pattern-based:** a wrong number written in words ("ten minutes") would not be caught.
- **No tracing or metrics history:** logs carry request IDs and `/ops/metrics` shows the present, but nothing stores or graphs them over time.

## AI Usage Log

| Date | Tool | Used for | How it was checked |
| --- | --- | --- | --- |
| 22 Dec 2026 | Antigravity and Claude Code | Development and debugging of the first version | 35 tests, the load simulator, and GitHub Actions |
| 25 Dec 2026 | Claude Code (Claude Opus 5.6) | Reviewed the code against the brief. Wrote the batching, surge, rate limiting, and menu features, the dispatch concurrency change, the edge-case fixes, their tests, `scripts/check_live.py`, the container setup, and these docs. A second review found and fixed the accept/expiry race and the offline prune race, and rebuilt the ETA. Later added LLM tool calling with a stricter guard, ops metrics, request logs, backups, and the uptime check, and compared free models with real calls. | The full test suite; the new tests were confirmed to fail with the fixes removed; load simulator before and after; full contract check on the live deployment |
| 26 Dec 2026 | Claude Code (Claude Opus 5.6) | Contract tests, the production-stack CI job, the live load test, and a clearer README with screenshots | 124 tests in CI; 300 of 300 orders delivered on the live site; screenshots taken from the live site and GitHub Actions |
