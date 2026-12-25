# ARCHITECTURE.md

The first half is an overview: diagram, data model, trade-offs. The second half is the design log, module by module, with alternatives and failure cases.

## Overview

```mermaid
flowchart LR
    U["Customers, restaurants, riders"] -->|HTTPS| X["Caddy (TLS)"]
    P["Payment provider"] -->|signed webhook| X
    X --> A1["API process 1 + dispatch loop"]
    X --> A2["API process 2 + dispatch loop"]
    A1 & A2 -->|"transactions, row locks, job queue"| PG[("PostgreSQL")]
    A1 & A2 -->|"GEO, Pub/Sub, rate limits"| RD[("Redis")]
```

PostgreSQL holds everything that must never be wrong: orders, assignments, payments. Redis holds what is fast-moving and replaceable: positions, live events, counters. Losing Redis pauses dispatch and tracking until riders ping again, but loses no order.

### Data model

```mermaid
erDiagram
    actors ||--o{ orders : "places / cooks / delivers"
    orders ||--o{ payment_events : "paid by"
    orders ||--o| dispatch_jobs : "queued as"
    orders ||--o{ dispatch_offers : "offered in"
    actors ||--o{ dispatch_offers : "receives"
    actors ||--o{ menu_items : "sells"
    actors {
        uuid id PK
        string role "customer, restaurant, rider, admin"
        int capacity
        int active_load "CHECK 0..capacity"
    }
    orders {
        uuid id PK
        uuid customer_id FK
        uuid restaurant_id FK
        uuid rider_id FK "null until accepted"
        string status
        string payment_status
        numeric total
        string idempotency_key "UNIQUE per customer"
        string request_hash
    }
    menu_items {
        uuid restaurant_id FK
        string name "UNIQUE per restaurant"
        numeric price
        bool available
    }
    payment_events {
        string event_id PK "stops replays"
        uuid order_id FK
        numeric amount
    }
    dispatch_jobs {
        uuid order_id FK "UNIQUE"
        string status "PENDING, WAITING_OFFER, DONE, CANCELLED, EXHAUSTED"
        timestamp next_run_at
    }
    dispatch_offers {
        uuid order_id FK "UNIQUE while PENDING"
        uuid rider_id FK
        string status
        string assignment_reason "NEAREST, BATCHED, SURGE"
        timestamp expires_at
    }
```

### Main trade-offs

| Choice | Gain | Cost |
| --- | --- | --- |
| Job queue in PostgreSQL, not Redis or a broker | `READY` and its job commit together, so no order is lost | Workers poll every 0.25s; a broker would scale further |
| Reserve a rider's slot when offering, not when accepting | A rider's last slot is never promised twice | An ignored offer holds a slot for 30 seconds |
| One offer at a time | An order cannot reach two riders | A silent rider delays the order by 30 seconds |
| Positions only in Redis | A ping never touches PostgreSQL | No location history |
| SSE, not WebSocket | Plain HTTP, simple to proxy and test | One direction only |
| One host for everything | Cheap and simple | No failover |

### Three questions this design has to answer

**How is double assignment prevented?** Three layers. Workers claim jobs with `FOR UPDATE SKIP LOCKED`, so two never hold the same order. Accepting locks the order row and checks it has no rider. A partial unique index allows one `PENDING` offer per order even if the code is wrong. Capacity is protected the same way: row lock, then a `CHECK` constraint.

**What if a rider accepts after the timeout?** They get `409 OFFER_EXPIRED`. The same transaction releases their slot and requeues the order, so it moves on even if the expiry sweep has not run yet.

**How do location writes scale?** A ping overwrites one entry in two Redis sorted sets in a single round trip, so storage grows with riders, not pings. 10,000 riders make 2,000 pings per second. Measured on a laptop, one Redis took about 172,000 such writes per second and two API processes took about 700 full requests, so the API is the first limit: add processes. Much later, split the keys by city, since dispatch never searches across cities.

## Scale Target
- 50,000 orders/day in one city (average ~0.6 orders/sec, peak bursts much higher).
- Rider GPS pings every 5 seconds (100 riders = 20 writes/sec; 1,000 riders = 200 writes/sec).
- Dispatch offer acceptance timeout: 30 seconds.
- Rider offline cutoff: 60 seconds without a location ping.

## Module 0: Stack, Boundaries, and Initial Data Flow

### Decisions

1. **API framework: FastAPI (Python, managed with `uv`)**
   - Why: fast iteration, native async I/O, built-in OpenAPI at `/docs`, clear separation between HTTP handlers, domain logic, and infrastructure.
   - Alternative rejected: Go. Go offers lower latency and memory, but FastAPI fits the team's learning focus on backend concepts (transactions, locking, queues, SSE) with less boilerplate.

2. **Source of truth: PostgreSQL 16 (async SQLAlchemy + `asyncpg`)**
   - Why: ACID transactions, row-level locking (`SELECT ... FOR UPDATE`), `UNIQUE` constraints for idempotency, and `SKIP LOCKED` for durable job claiming.
   - Alternative rejected: in-memory Python locks. Python locks only coordinate coroutines inside one process and vanish on crash or horizontal scaling.

3. **Hot location store and live fan-out: Redis 7 (GEO + Pub/Sub)**
   - Why: high-frequency 5s pings overwrite coordinates in memory via `GEOADD` without hammering PostgreSQL disk/WAL. `GEOSEARCH` handles radius queries fast.
   - Caveat tracked for Module 4: Redis GEO members do not have per-member TTLs. Freshness (60s offline rule) requires a companion structure (e.g., timestamp sorted set or expiring key).
   - Alternative rejected (for now): PostGIS. Stronger durability and SQL joins, but more write overhead on frequent pings and heavier setup.

4. **Realtime tracking: Server-Sent Events (SSE)**
   - Why: customer live tracking is one-way (`server -> customer`) over plain HTTP (`GET /api/orders/:id/track`). Built-in reconnect support, standard `Authorization` headers, easy testing with `curl -N`.
   - Alternative rejected: WebSocket. Two-way persistent connections add heartbeat, reconnect, and browser auth-header complexity that customer tracking does not need.

5. **Dispatch queue strategy (flagged during initial design review, finalized in Module 5)**
   - Problem found in initial sketch: writing `READY` to PostgreSQL and pushing a job to Redis as two separate calls creates a **dual-write bug**. If the API crashes between the two writes, the order stays `READY` forever with no dispatch job.
   - Planned solution: store a durable job/outbox row inside **the same PostgreSQL transaction** that marks the order `READY`. Workers claim jobs with `SELECT ... FOR UPDATE SKIP LOCKED`.
   - Decided in Module 5 in favour of reserving on offer: reserve rider capacity on offer creation (prevents over-offering, requires release on 30s expiry) vs check capacity atomically on accept (simpler expiry, possible `409 Conflict` if rider taps two offers).

6. **Payment webhook security (built in Module 3)**
   - Verify HMAC-SHA256 over `"<t>.<raw_body>"` using the exact raw request bytes before JSON parsing.
   - Reject timestamps outside a freshness window (stops delayed replays).
   - Deduplicate event `id` via PostgreSQL `UNIQUE` constraint (stops replays inside the window and concurrent duplicate deliveries).
   - Return `200 OK` for already-processed valid events so the provider stops retrying.

7. **Health endpoint (`/health`)**
   - Checks both PostgreSQL (`SELECT 1`) and Redis (`PING`). Returns `503 Service Unavailable` when either dependency is down so orchestrators and load balancers do not route traffic to a broken instance.

### Failure Cases Captured So Far
- API crashes after committing `READY`, before notifying Redis -> solved by PostgreSQL outbox/job table in the same transaction.
- Attacker replays an old captured payment webhook -> blocked by timestamp `t` signed inside the HMAC.
- Attacker or provider replays a valid webhook 10 seconds later -> blocked by PostgreSQL `UNIQUE` constraint on event `id`.
- Customer reconnects to SSE and misses an earlier Redis Pub/Sub message -> solved in Module 6 by subscribing first, then sending the current snapshot from PostgreSQL/Redis.
- Redis or PostgreSQL goes down while API process stays alive -> `/health` reports `degraded` with HTTP `503`.

## Module 1 (M1): Auth, Roles, Validation, Error Format, and Eval Actors

### Decisions

1. **One `actors` table for all roles (`customer`, `restaurant`, `rider`, `admin`)**
   - Stored with `VARCHAR(20)` + SQL `CHECK` constraint instead of a PostgreSQL native `ENUM` so future role changes stay simple inside Alembic migrations.
   - `active_load` and `capacity` live on `actors` with `CHECK (capacity >= 1)` and `CHECK (active_load >= 0 AND active_load <= capacity)` so PostgreSQL itself blocks rider over-capacity even if application code has a bug.
   - `email` and `password_hash` are nullable with a `UNIQUE` index on `email`. PostgreSQL allows multiple `NULL` values in a unique index, so eval actors do not need fake emails or password hashes.

2. **Public registration vs admin accounts**
   - `POST /api/auth/register` restricts `role` to `customer | restaurant | rider`. Nobody can self-register as `admin`.
   - Passwords are hashed with Argon2id via `pwdlib[argon2]`. Never stored or logged in plaintext.
   - `POST /api/auth/login` returns the exact same `401` message (`Invalid email or password`) whether the email is unknown or the password is wrong, preventing account enumeration.

3. **JWT auth (`HS256`) and role dependencies**
   - Payload holds only `sub` (actor UUID), `role`, `iat`, and `exp`. JWT payloads are Base64URL-encoded, not encrypted, so anyone holding the token can read them. The HMAC signature prevents tampering.
   - `HTTPBearer(auto_error=False)` guarantees missing/malformed tokens return `401 Unauthorized` in our uniform error format instead of FastAPI's default `403`.
   - `require_roles(...)` enforces authorization (`403 Forbidden`) separately from authentication (`401 Unauthorized`).
   - `GET /api/auth/me` also confirms the actor row still exists in PostgreSQL.
   - `settings.validate_for_env()` refuses to start in `production` if `JWT_SECRET` is missing, weak, or left at the dev default.

4. **One consistent error envelope**
   - Global handlers in `app/core/errors.py` convert `AppError`, `RequestValidationError`, `StarletteHTTPException`, and unexpected exceptions into `{"error": {"code", "message", "details"}}`.
   - Unexpected exceptions return a generic `500` without leaking tracebacks or secrets.

5. **Eval actor hook (`POST /api/eval/actors`)**
   - Gated by `ENABLE_EVAL_HOOKS` (default `false`). When disabled, it returns `404 Not Found` so the disabled test endpoint behaves as if it does not exist.
   - Generates UUID actors with deterministic small coordinate offsets around `near` (Module 4 will also seed riders into Redis GEO).

6. **Database migrations with Alembic**
   - Schema changes live in `alembic/versions/` rather than ad-hoc `create_all()` calls, so local Docker Postgres and deployed managed Postgres stay in sync.
   - Local dev uses Docker Compose PostgreSQL; deployment only changes `DATABASE_URL` (e.g., Neon, Supabase Postgres, Render, or Railway) with zero code changes.

### Failure Cases Captured in M1
- Missing, malformed, wrong-secret, or expired JWT -> `401` in uniform error format.
- Valid `customer` token hitting a `rider`-only dependency -> `403` in uniform error format.
- Self-registration with `role="admin"`, malformed email, short password, or only one of `lat`/`lng` -> `422` with field-level `details`.
- Duplicate email registration (including concurrent requests) -> PostgreSQL `UNIQUE` violation caught as `IntegrityError`, rolled back, returned as `409 EMAIL_EXISTS`.
- `POST /api/eval/actors` called while `ENABLE_EVAL_HOOKS=false` -> `404 NOT_FOUND`.
- Server booted with `APP_ENV=production` and default `JWT_SECRET` -> startup fails fast with `RuntimeError`.

## Module 2 (M2): Orders, State Machine, and Idempotent Creation

### Decisions

1. **Exact decimal money (`NUMERIC(10, 2)` and Python `Decimal`)**
   - `NUMERIC(10, 2)` stores 10 digits total, 2 after the decimal (up to `99,999,999.99`).
   - Avoids IEEE-754 binary `FLOAT` rounding bugs (e.g., `0.1 + 0.2 = 0.30000000000000004`) that break exact payment amount comparisons in Module 3.
   - `total` is always computed server-side from `items` (`qty * unit_price`), never trusted from the client.
   - `OrderOut` serializes `total` as a JSON number quantized to 2 decimals while PostgreSQL and Python arithmetic stay strictly `Decimal`.

2. **Per-customer idempotency (`UNIQUE (customer_id, idempotency_key)`)**
   - Scoping the unique constraint to `(customer_id, idempotency_key)` prevents customer B using `"key-1"` from colliding with or reading customer A's order.
   - `request_hash` (SHA-256 of canonical `restaurant_id`, `items`, and `dropoff`) catches key reuse with a modified payload and rejects it with `409 IDEMPOTENCY_KEY_REUSED`.
   - Under simultaneous duplicate requests, PostgreSQL arbitrates the unique index lock: the winner commits (`201 Created`); the loser hits `IntegrityError`, rolls back, reads the committed row, checks `request_hash`, and returns the same order (`200 OK`).

3. **Order state machine (`app/services/order_state.py`)**
   - Legal transitions: `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`, plus `CANCELLED` from `PLACED`, `ACCEPTED`, or `READY` (before pickup). `DELIVERED` and `CANCELLED` are terminal.
   - Authorization is checked before state legality: unauthorized callers get `403 FORBIDDEN` instead of probing order state via `409`.
   - Illegal transitions and accepting an unpaid order (`payment_status != SUCCEEDED`) return `409 Conflict` because the syntax and role are valid, while the request conflicts with current state.
   - `POST /api/orders/:id/status` locks the order row with `SELECT ... FOR UPDATE` so simultaneous transitions (such as `CANCELLED` vs `PICKED_UP`) serialize cleanly instead of overwriting each other.

4. **Ownership checks on `GET /api/orders/:id`**
   - Only `admin`, owning `customer`, owning `restaurant`, or assigned `rider` can read an order (stops IDOR across customers/restaurants/riders).

### Failure Cases Captured in M2
- Two identical `POST /api/orders` requests arrive concurrently with the same `Idempotency-Key` -> PostgreSQL unique index allows exactly one insert; the second returns the original order (`200 OK`).
- Same `Idempotency-Key` reused with a different cart or restaurant -> `409 IDEMPOTENCY_KEY_REUSED`.
- Client skips states (`PLACED -> DELIVERED`) or retries the same state (`READY -> READY`) -> `409 INVALID_TRANSITION`.
- Restaurant accepts order while `payment_status == PENDING` -> `409 PAYMENT_REQUIRED`.
- Customer cancels simultaneously as rider marks `PICKED_UP` -> `SELECT ... FOR UPDATE` ensures only one wins and the other sees the new state and gets `409 INVALID_TRANSITION`.
- Customer B calls `GET /api/orders/:id` for Customer A's order -> `403 FORBIDDEN`.
- **Policy update (Option B):** Customers can cancel only in `PLACED` or `ACCEPTED`. Trying to cancel in `READY` returns `409 CANNOT_CANCEL_READY`. Restaurants and admins can still cancel in `READY` (Module 5 will release any reserved rider load in the same transaction).

## Module 3 (M6): Payment Webhook Security and Idempotency

### Decisions

1. **HMAC-SHA256 verification over exact raw bytes**
   - `POST /api/payments/webhook` reads `await request.body()` before JSON parsing so whitespace, key order, and number formatting match exactly what the payment provider signed.
   - Header format: `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`.
   - Uses `hmac.compare_digest()` (constant-time comparison) to prevent timing side-channel attacks.
   - Fails closed with `500 WEBHOOK_SECRET_NOT_CONFIGURED` if `PAYMENT_WEBHOOK_SECRET` is empty.
   - Secret is loaded strictly from environment (`PAYMENT_WEBHOOK_SECRET`), never hardcoded in source control.

2. **Two-layer replay protection**
   - Layer 1 (delayed replay): rejects timestamps older or newer than `payment_webhook_tolerance_seconds` (default 300s) with `401 WEBHOOK_TIMESTAMP_OUT_OF_RANGE`.
   - Layer 2 (in-window and concurrent replay): `payment_events.event_id` is a PostgreSQL `PRIMARY KEY`. Checking after `SELECT ... FOR UPDATE` on the order row plus catching `IntegrityError` guarantees each event is processed at most once.

3. **Return `200 OK` on duplicate valid events (not `409`)**
   - Payment providers use at-least-once delivery and treat `4xx` responses as delivery failures, retrying repeatedly or disabling the endpoint. Returning `200 {"status": "duplicate", ...}` acknowledges safe receipt and stops retries.

4. **Payment state separated from order acceptance**
   - `payment.succeeded` verifies `amount == order.total` (quantized `Decimal`) and sets `order.payment_status = SUCCEEDED`, keeping `order.status = PLACED` so the restaurant transitions `PLACED -> ACCEPTED` explicitly (gated on `payment_status == SUCCEEDED`).
   - Late `payment.failed` events never downgrade an already-`SUCCEEDED` payment.
   - If `payment.succeeded` arrives after an order is `CANCELLED`, it is still recorded and marked `SUCCEEDED` so ops can detect and refund it.

### Failure Cases Captured in M3
- Missing, malformed, or forged `X-Signature` -> `401 INVALID_SIGNATURE`.
- Valid body tampered by even one space or digit after signing -> `401 INVALID_SIGNATURE`.
- Valid webhook replayed after 300s (or with spoofed timestamp) -> `401`.
- Valid webhook replayed within 300s (sequential or concurrent) -> `200 {"status": "duplicate"}`, single row in `payment_events`.
- Signed webhook with wrong `amount` -> `400 AMOUNT_MISMATCH`, order remains `PENDING`.
- Late `payment.failed` arriving after `payment.succeeded` -> `200 {"status": "ignored"}`, payment remains `SUCCEEDED`.
- Empty `PAYMENT_WEBHOOK_SECRET` -> fails closed with `500`.

## Module 4 (M3): Rider Locations, Redis GEO, and 60s Offline Cutoff

### Decisions

1. **Redis GEO instead of PostgreSQL for 5-second GPS pings**
   - Updating PostgreSQL rows every 5 seconds creates heavy disk, WAL, and MVCC vacuum churn (5,000 riders = 1,000 updates/sec).
   - Redis keeps coordinates in memory as a geohash-scored sorted set (`riders:geo`), updating positions in microseconds and answering radius lookups via `GEOSEARCH`.
   - `POST /api/riders/:id/location` does not query PostgreSQL on the hot path.

2. **Companion freshness sorted set (`riders:last_seen`)**
   - Redis GEO members cannot have individual per-member TTLs. Running `EXPIRE riders:geo 60` would wipe all riders at once or never expire silent ones.
   - We pair `riders:geo` with `riders:last_seen` (`score = unix_timestamp`, `member = rider_id`).
   - Both keys are updated together in one Redis pipeline (`MULTI/EXEC`, 1 network round trip).
   - On every nearest-rider query, we prune riders silent > 60 seconds from both keys in one atomic Lua script, run `GEOSEARCH ... ASC WITHDIST`, and double-check returned timestamps with a single `ZMSCORE` call.

3. **Coordinate order safety**
   - Redis `GEOADD`, `GEOSEARCH`, and `GEOPOS` all use **`(longitude, latitude)`** order, opposite of `(lat, lng)` used in API JSON. All conversion lives in `app/services/location_store.py`.

4. **Authorization on location pings**
   - Rider A calling `POST /api/riders/<rider-B-id>/location` with a valid Rider A token returns `403 FORBIDDEN` (the route exists and auth succeeded, but Rider A cannot spoof Rider B's coordinates).
   - Admins are also permitted to post locations for ops/testing support.

5. **Eval rider seeding**
   - `POST /api/eval/actors` seeds created riders into Redis GEO with fresh timestamps in one pipeline so they are immediately discoverable for dispatch; later pings overwrite cleanly.

### Failure Cases Captured in M4
- Rider sends `lat > 90` or `lng > 180` -> `422 VALIDATION_ERROR`.
- Missing token -> `401 UNAUTHORIZED`; customer role or Rider A updating Rider B -> `403 FORBIDDEN`.
- Rider goes silent for more than 60 seconds -> pruned from `riders:last_seen` and `riders:geo`, excluded from `find_nearest_online_riders()`.
- Silent rider resumes pinging -> re-added to both keys and immediately appears online again.
- Rider goes stale right between pruning and `GEOSEARCH` -> caught by the `ZMSCORE` check before returning matches.
- Silent rider pings again while a prune is running -> the prune is atomic, so the ping lands before or after it. As two round trips, it used to delete the fresh position and hide the rider until the next ping.

## Module 5 (M4): Async Dispatch Worker, Durable Queue, and Concurrency Safety

### Decisions

1. **PostgreSQL durable queue (`dispatch_jobs`) instead of Redis queue**
   - Avoids the dual-write bug: marking `order.status = READY` and inserting the `dispatch_jobs` row happen inside the **same PostgreSQL transaction**.
   - Workers claim jobs FIFO (`ORDER BY created_at ASC`) with `SELECT ... FOR UPDATE SKIP LOCKED`, so multiple workers split work cleanly without blocking each other or grabbing the same order twice.

2. **Reserve capacity on offer creation**
   - When a worker offers an order to a rider, it locks the rider row, verifies `active_load < capacity`, increments `active_load += 1`, inserts `dispatch_offers` (`status = PENDING`, `expires_at = now + 30s`), and moves the job to `WAITING_OFFER` in **one transaction**.
   - Prevents offering a rider's last capacity slot to two orders at once.
   - If the worker crashes before `COMMIT`, Postgres rolls back all three writes atomically. If it crashes after `COMMIT`, the next worker expires the offer after 30 seconds and releases the slot.
   - Accepting an offer does not increment `active_load` again; it only assigns `order.rider_id`, marks the offer `ACCEPTED`, and marks the job `DONE`.

3. **30-second timeout and post-timeout accept handling**
   - Both the background expiry sweep (`expire_one_overdue_offer`) and `accept_offer()` enforce `expires_at`.
   - If a rider taps accept at second 31 (even before the sweep runs), `accept_offer()` marks the offer `EXPIRED`, releases `active_load -= 1`, re-queues the job as `PENDING`, commits that cleanup, and returns `409 OFFER_EXPIRED`.
   - When re-dispatching, riders already offered that order are skipped first so timeouts rotate to the next nearest eligible rider.

4. **Database-enforced invariants and global lock order**
   - Partial unique index `uq_dispatch_offers_one_pending_per_order` on `dispatch_offers(order_id) WHERE status = 'PENDING'` makes duplicate active offers impossible even under bugs.
   - `actors` `CHECK (active_load >= 0 AND active_load <= capacity)` makes rider overload impossible.
   - Every transaction acquires row locks in one strict order to prevent deadlocks:
     `dispatch_jobs -> orders -> actors -> dispatch_offers`.
   - Using PostgreSQL locks instead of Python `asyncio.Lock` ensures safety across multiple worker processes, API servers, and restarts.

5. **Slot release on `CANCELLED` and `DELIVERED`**
   - Cancelling a `READY` order cancels any `PENDING` offer and decrements `active_load` in the same transaction.
   - Marking `PICKED_UP -> DELIVERED` decrements the assigned rider's `active_load` so the slot returns to the pool.

6. **Deployment flexibility**
   - `ENABLE_DISPATCH_WORKER=true` runs the async dispatch loop inside FastAPI `lifespan` for a single deployable.
   - Can also run separately via `uv run python -m app.workers.dispatch_worker`.

### Failure Cases Captured in M5
- Two dispatch workers race for the same `READY` order -> `SKIP LOCKED` lets only one claim it; partial unique index blocks duplicate `PENDING` offers.
- Two dispatch workers pick the same rider with 1 slot left -> `SELECT ... FOR UPDATE SKIP LOCKED` on `actors` lets only one reserve that slot; the other skips to the next rider.
- Worker crashes mid-offer -> uncommitted Postgres transaction rolls back; committed offer expires after 30s and gets picked up by the next worker.
- Rider accepts at second 31 -> rejected with `409 OFFER_EXPIRED`, slot released immediately, job re-queued to the next rider.
- Rider accepts in the last milliseconds and has to wait behind the expiry sweep -> `409 OFFER_NOT_ACTIVE`. `accept_offer()` used to load the whole offer before locking, and SQLAlchemy kept that old copy, so the accept still went through after the slot was released and the rider could end up over capacity. It now reads only the two IDs it needs before locking.
- Order cancelled in `READY` while an offer is pending -> offer marked `CANCELLED`, job marked `CANCELLED`, rider slot freed in the same transaction.
- Rider delivers order (`PICKED_UP -> DELIVERED`) -> rider slot freed for the next order.

## Module 6 (M5): Live Tracking (SSE) and Dynamic ETA

### Decisions

1. **Server-Sent Events (`GET /api/orders/:id/track`) over Redis Pub/Sub**
   - Each order has a Redis Pub/Sub channel `order:{order_id}:events`.
   - Subscribe happens **before** building the initial `snapshot` event so updates arriving during setup cannot be dropped.
   - `await db.close()` runs right before entering the streaming generator so open customer streams hold zero PostgreSQL connections.
   - Sets `X-Accel-Buffering: no`, `Cache-Control: no-cache`, and emits `: keepalive\n\n` every 15s to prevent proxies from buffering or closing idle streams.
   - Closes the stream cleanly once `DELIVERED` or `CANCELLED` is emitted.

2. **Fan-out when one rider carries multiple orders (`capacity = 2`)**
   - Redis maintains `rider:{rider_id}:active_orders` (set) and `order:{order_id}:route` (hash with status, restaurant coords, dropoff coords).
   - One rider ping publishes a separate `location` event with a tailored ETA to **every** active order channel in that rider's set.
   - Re-syncing route state when a client opens `/track` lets tracking self-heal even after a Redis restart.

3. **ETA calculation (`plan_route()` in `app/services/tracking.py`)**
   - Walks the rider through every stop still ahead, nearest first, collecting each order before delivering it. Each order's ETA is the time until its own dropoff.
   - Driving time is Haversine distance x `1.25` (roads are not straight) at `25 km/h`, multiplied by the usual traffic for that hour. Each earlier stop adds 2 minutes of handover.
   - Traffic is a table of 24 hourly factors, from `0.8` at night to `1.7` at 7 PM. Values slide between hours, so an ETA never jumps when the clock strikes. The table is an assumption, not measured data.
   - Rejected for now: a live traffic API. It costs money per call, adds a dependency to every ping, and only changes one number in `plan_route()`. Averages from our own completed trips would be the cheaper next step.
   - Events also carry `stops_before_yours` and `traffic_factor`, so an ETA can be explained.
   - Returns `null` when the order is over, nobody is assigned, or the rider has been silent for 60 seconds. An old position would give a confident but wrong answer.

### Failure Cases Captured in M6
- Customer temporarily disconnects and misses Pub/Sub messages -> reconnect immediately receives a fresh `snapshot` event from Postgres + Redis before live streaming resumes.
- Unrelated customer tries to open `/api/orders/:id/track` -> `403 FORBIDDEN`.
- Rider carrying 2 orders sends 1 ping -> both order channels receive separate events with each order's own ETA.
- Idle proxy drops silent HTTP connections -> `: keepalive\n\n` heartbeat prevents timeouts.
- Order reaches `DELIVERED` or `CANCELLED` -> route hash deleted, order removed from rider's active set, SSE stream closes cleanly.

## Module 7 (M7): Grounded AI Support and Ops Delay Classification

### Decisions

1. **Tool-first architecture (zero invented statuses)**
   - `POST /api/support/ask` always executes four real data tools before generating any answer:
     `get_order_status`, `get_dispatch_history`, `get_rider_eta`, and `classify_delay_reason`.
   - Every response returns `tool_calls` (the exact facts read from Postgres + Redis), `status`, `delay_reason`, `is_delayed`, `eta_seconds`, and `grounded_by` (`deterministic_tools` or `llm_with_tools`).

2. **Ownership check inside the tool layer**
   - `_resolve_order_for_actor()` verifies caller role and order ownership (`403 FORBIDDEN`) **before** any order data is read into the answer builder or optional LLM prompt. Prompt text in `question` cannot leak another customer's order.
   - When a customer omits `order_id`, we use their latest unfinished order, or their latest one if all are finished.

3. **Deterministic delay classification for ops**
   - Labels derived strictly from real database and Redis signals:
     `PAYMENT_PENDING`, `PAYMENT_FAILED`, `WAITING_RESTAURANT_ACCEPT`, `PREPARING`, `KITCHEN_PREP_DELAY`, `WAITING_RIDER_RESPONSE`, `OFFER_TIMED_OUT`, `NO_RIDER_AVAILABLE`, `RIDER_SIGNAL_LOST`, `RIDER_EN_ROUTE_TO_PICKUP`, `RIDER_EN_ROUTE_TO_DROPOFF`, `ORDER_DELIVERED`, `ORDER_CANCELLED`.
   - `GET /api/support/ops/delays` (admin only) groups all active orders by `delay_reason`, with the slowest stage of each. It takes three SQL queries however many orders there are.

4. **The model calls tools, but the server decides what they can see**
   - The model picks from the four tools through standard function calling. The tools take no arguments, because the order was already fixed by the ownership check. That closes prompt injection as a way to reach other orders.
   - Facts are read once, before the model starts. Tool calls return parts of that snapshot, so the status cannot change halfway through a conversation, and no database connection is held while the model thinks.
   - `_is_grounded()` then checks the reply: exact status present, no other status claimed in code or in words, and every number within 1 of a number the tools returned. A model that answers without calling a tool is rejected even if it is right.
   - Any failure (no key, timeout of 15 seconds, five turns without an answer, rejected reply) falls back to `compose_grounded_answer()`, which uses the same facts.
   - Rejected: a second model as judge. It would catch numbers written in words, at twice the cost and delay.

### Failure Cases Captured in M7
- Customer A asks about Customer B's `order_id` -> `403 FORBIDDEN` before any data enters the answer or LLM prompt.
- No LLM key configured (or LLM API outage, timeout, or used-up daily limit) -> deterministic grounded answer still succeeds with `200 OK`.
- LLM returns a wrong status or an invented number, or skips the tools -> rejected and replaced by the deterministic grounded answer.
- Order is late but its current step is fine -> the answer names the slowest stage. It used to say only that the rider was on the way.
- Order `READY` with 2 expired offers and no assigned rider -> classified `OFFER_TIMED_OUT`, answer cites `2 offer(s) timed out`.
- Rider assigned / picked up with no GPS ping in > 60s -> classified `RIDER_SIGNAL_LOST`.
- Non-admin calls `GET /api/support/ops/delays` -> `403 FORBIDDEN`.

## Module 8: Bonus Features and Hardening

### Decisions

1. **Rider choice is one query.** Preference: riders not yet offered this order, then batchable riders, then distance. PostgreSQL re-checks `active_load < capacity` after taking the row lock, so a rider who filled up a moment ago is skipped.
2. **Batching** prefers a rider who has accepted, but not collected, another order from the same restaurant with a dropoff within 2 km. Rejected: full route optimisation, which is a lot of machinery for a capacity of 2.
3. **Surge** doubles the radius only after the normal search fails and 3 or more orders wait at that restaurant. One stray order never pulls a rider from far away.
4. **Four dispatchers per process.** Measurement showed orders waiting 2.6 to 4.1 seconds in our own queue because each process handled one at a time, mostly waiting on PostgreSQL. Four at once brought that to 0.9 seconds. `SKIP LOCKED` already made it safe.
5. **Dispatch gives up after 10 minutes** (`EXHAUSTED`). Before this, abandoned orders were re-offered forever, ahead of fresh ones. Ops sees `DISPATCH_EXHAUSTED` and can requeue.
6. **Rate limits fail open.** If Redis is unreachable the request goes through, because blocking every login would be worse.

7. **Prices come from `menu_items`.** Orders copy the name and price, so later menu edits never change a past order. If the customer sends the price they saw and it differs, the order is refused instead of charging a surprise. Restaurants without a menu cannot take orders, except when `ENABLE_EVAL_HOOKS` is on: the evaluation tests have no way to create a menu.
8. **The idempotency hash covers the request, not the resolved prices**, so a retry after a price change still returns the original order.
9. **OpenRouter through its OpenAI-style API**, so changing model or provider is a setting. Of the free models tried, Nemotron 3.5 Super was the one that was available, called all the tools in one turn, and answered in 3 to 4 seconds. OpenRouter tries the next model in `LLM_MODEL` when one is busy.

### Failure Cases Captured in M8
- Customer edits `unit_price` to pay less -> `409 PRICE_MISMATCH`.
- Restaurant registered at latitude 89 -> Redis GEO only supports up to 85.05, so its order used to fail every dispatch tick and block the queue behind it. Now `422` at the API.
- Order status changes between the first read and the Pub/Sub subscribe -> the order is re-read after subscribing.
- Admin forces `PICKED_UP` with no rider -> `409 NO_RIDER_ASSIGNED`. It used to strand the pending offer's slot.
- Order total too large for `NUMERIC(10, 2)`, or a NUL character in a name -> `422` instead of `500`.

## Module 9: Running It Unattended

The live link has to survive for weeks without anyone watching.

1. **Request logs are plain ASGI middleware**, because Starlette's `BaseHTTPMiddleware` interferes with long SSE streams. The request ID lives in a `ContextVar`, so any line logged during a request carries it, including a crash.
2. **Metrics come from SQL, not in-process counters.** There are two API processes, so counters in memory would each show half the picture. The cost is no history.
3. **Log files are capped.** Unbounded container logs would eventually fill the disk and stop PostgreSQL.
4. **Backups are daily dumps on the same host.** The restore was tested by emptying the orders table and getting every row back. Off-host copies are the next step.
5. **Uptime is checked from outside**, by a scheduled GitHub Action, since a server cannot report its own death.
