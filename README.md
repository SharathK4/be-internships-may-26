# Signals Service

Backend assignment submission built with Node.js, Fastify, and SQLite. The service accepts user signals, enforces per-user rate limits, prevents duplicate writes with idempotency keys, and retries transient database failures safely.

The main focus of this implementation is correctness under concurrency. The code avoids process-local counters and check-then-insert idempotency because those approaches break under parallel requests, restarts, and multiple service instances.

## Endpoints

- `GET /healthz`
- `POST /v1/signals`
  - Headers: `X-API-Key`, optional `Idempotency-Key`
  - Body: `{ "userId": "string", "type": "string", "payload": "string" }`
- `GET /v1/signals?userId=...&limit=...`

## Architecture Overview

The implementation keeps correctness-critical state in SQLite:

- `signals` stores accepted signal rows.
- `signals.idempotency_key` has a database uniqueness constraint.
- `rate_limits` stores one fixed-window counter per `userId`.
- `POST /v1/signals` uses one transaction for idempotency, rate-limit consumption, and signal creation.
- Transient database failures are retried with exponential backoff and jitter.
- SQLite runs in WAL mode with `busy_timeout` for better local concurrent behavior.

## Architecture Diagram

Paste this into Mermaid to generate a black-and-white architecture diagram for the PR.

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#ffffff", "primaryTextColor": "#000000", "primaryBorderColor": "#000000", "lineColor": "#000000", "secondaryColor": "#ffffff", "tertiaryColor": "#ffffff", "clusterBkg": "#ffffff", "clusterBorder": "#000000", "edgeLabelBackground": "#ffffff", "fontFamily": "Arial"}}}%%
flowchart TB
  client[Client or Test Runner]
  api[Fastify API Server]
  auth[API Key Auth Hook]
  health[GET /healthz]
  post[POST /v1/signals]
  list[GET /v1/signals]
  validate[Request Validation]
  retry[Retry Wrapper\nExponential Backoff + Jitter]
  tx[SQLite Transaction]
  idem[Idempotency Step\nINSERT OR IGNORE]
  limiter[Rate Limit Step\nAtomic UPSERT Counter]
  insert[Signal Insert / Canonical Read]
  response[HTTP Response]

  db[(SQLite Database\nWAL + busy_timeout)]
  signals[(signals table\nUNIQUE idempotency_key\nINDEX user_id, created_at)]
  rates[(rate_limits table\nPRIMARY KEY user_id)]

  scaleRedis[(Production Scale Path\nRedis Atomic Limiter)]
  scalePg[(Production Scale Path\nPostgres Durable Store)]
  queue[(Production Scale Path\nQueue / Outbox)]

  client --> api
  api --> auth
  auth --> health
  auth --> post
  auth --> list
  post --> validate
  validate --> retry
  retry --> tx
  tx --> idem
  idem --> limiter
  limiter --> insert
  insert --> response
  list --> retry
  retry --> db
  tx --> db
  db --> signals
  db --> rates

  limiter -. 10k RPS replacement .-> scaleRedis
  signals -. 10k RPS replacement .-> scalePg
  insert -. async side effects .-> queue

  classDef bw fill:#ffffff,stroke:#000000,color:#000000;
  class client,api,auth,health,post,list,validate,retry,tx,idem,limiter,insert,response,db,signals,rates,scaleRedis,scalePg,queue bw;
```

## Design Decisions

### 1. Database-backed idempotency

The service uses a database uniqueness constraint on `idempotency_key` and writes with `INSERT OR IGNORE`. This makes duplicate prevention a database guarantee instead of an application-level hope.

Why this matters:

- Parallel requests with the same `Idempotency-Key` cannot create duplicate rows.
- Repeated requests after a process restart still return the original resource.
- The code avoids the unsafe check-then-insert race.

### 2. Duplicate idempotency requests do not consume rate limit

The transaction first attempts the idempotent insert. If the key already exists, the existing signal is returned immediately. The rate-limit counter is only consumed for a new logical write.

This is intentional: client retries should not punish the user for the same operation.

### 3. Database-backed rate limiting

The limiter is stored in the `rate_limits` table and updated with an atomic upsert. Each `userId` has one counter row for the current fixed window.

Why this matters:

- No process-local `Map`.
- No race between parallel requests.
- Multiple local service instances sharing the same database enforce one combined limit.

For production, this maps cleanly to Redis using an atomic Lua script or Redis Function.

### 4. One transaction for write correctness

Signal creation, idempotency, and rate-limit consumption are handled together. If the request is over the limit, the transaction rolls back and no signal is created.

This prevents partial states such as:

- signal inserted but limiter failed
- limiter consumed but signal failed
- duplicate key created by a race

### 5. Retry only around atomic database operations

Transient errors such as `SQLITE_BUSY` are retried with exponential backoff and jitter. Retrying is safe because idempotency and rate-limit updates are protected by database primitives.

After retry exhaustion, the service returns `503 db_unavailable`.

## Tradeoffs

- SQLite is used for the assignment because it provides real persistence, transactions, and uniqueness locally. For 10k RPS, I would use Postgres for signals/idempotency and Redis for rate limiting.
- The limiter is fixed-window. It is simple, deterministic, and easy to verify in tests. A production system could use token bucket or sliding window for smoother traffic.
- Idempotency keys are globally unique in this implementation. In a tenant-based system, I would use `(tenant_id, idempotency_key)`.
- Reusing an idempotency key with a different body returns the original resource. A stricter production API should store a request hash and return `409 Conflict` for mismatched replays.

## Configuration

Copy `.env.example` or set environment variables directly:

```bash
API_KEY=change-me
PORT=8080
DATABASE_URL=./data/signals.db
RATE_LIMIT_PER_MIN=5
DB_FAIL_RATE=0
```

Additional knobs:

- `DB_MAX_RETRIES`, default `5`
- `DB_RETRY_BASE_MS`, default `20`
- `DB_RETRY_MAX_MS`, default `500`
- `DB_FAIL_FIRST_N`, deterministic transient failure simulation for tests
- `LOG_LEVEL`, default `info`

## Run

```bash
npm install
npm run dev
```

Example request:

```bash
curl -X POST http://localhost:8080/v1/signals \
  -H "Content-Type: application/json" \
  -H "X-API-Key: change-me" \
  -H "Idempotency-Key: demo-key-1" \
  -d '{"userId":"u1","type":"note","payload":"hello"}'
```

## Test

```bash
npm test
```

The tests use isolated temporary databases and cover:

- 100 concurrent requests with the same `Idempotency-Key`
- idempotency across process restarts
- transient DB failure retries
- retry exhaustion returning `503`
- parallel burst rate limiting
- per-user rate-limit isolation
- multiple service instances sharing one limiter store
- auth, body validation, preflight, and query edge cases

## Benchmark

The benchmark should separate simple server overhead from the real transactional write path.

Start the server with a high rate limit so the write benchmark measures database throughput rather than intentional `429` responses:

```bash
API_KEY=k RATE_LIMIT_PER_MIN=100000 PORT=8080 DATABASE_URL=./data/bench.db npm run dev
```

Health endpoint benchmark:

```bash
npx autocannon -c 50 -d 10 -p 10 http://localhost:8080/healthz
```

Signal write benchmark:

```bash
npx autocannon -c 25 -d 10 -m POST \
  -H "Content-Type: application/json" \
  -H "X-API-Key: k" \
  -b "{\"userId\":\"bench-user\",\"type\":\"bench\",\"payload\":\"load\"}" \
  http://localhost:8080/v1/signals
```

What to look at:

- Throughput and p95 latency for `GET /healthz`.
- Throughput and p95 latency for `POST /v1/signals`.
- Number of non-2xx responses.
- Whether SQLite write contention appears at higher concurrency.

Expected interpretation:

- `GET /healthz` should be much faster because it does not touch the database.
- `POST /v1/signals` is intentionally limited by transactional durability.
- At production scale, Redis would remove rate-limit writes from the SQL database, and Postgres with pooling would replace SQLite for durable writes.

## Scale Plan

See `SCALE.md` for the 10k RPS architecture, Redis strategy, database indexing, connection pooling, queues, caching, observability, idempotency storage strategy, and multi-instance deployment plan.

## Optional Demo Dashboard

The repository includes a small dashboard at `/dashboard` for manual demos. It is not required for the backend assignment and does not change the required API endpoints.
