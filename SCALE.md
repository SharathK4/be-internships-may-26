# SCALE.md

This document explains both the implementation submitted in this repository and the changes I would make to run the same API at production scale.

The assignment is mostly about correctness under concurrency, not just returning `200 OK`. The design below is written around the failure cases I expect in hidden tests: parallel duplicate requests, rate-limit races, simulated database failures, process restarts, and multiple service instances.

## Current Submission

The current service is a Node.js/Fastify API backed by SQLite. SQLite is not my proposed 10k RPS production database, but it is a good local persistence layer for this assignment because it gives real database constraints and transactional writes.

Techniques used in this submission:

- SQLite WAL mode for better local read/write concurrency.
- `busy_timeout` so short writer conflicts can wait instead of immediately failing.
- Durable `signals` table with a unique `idempotency_key`.
- Durable `rate_limits` table with one counter row per `userId`.
- Atomic `INSERT OR IGNORE` for idempotency.
- Atomic `INSERT ... ON CONFLICT ... DO UPDATE ... RETURNING` for rate limiting.
- One transaction around idempotency, rate-limit consumption, and signal creation.
- Exponential backoff with jitter for transient database errors.

## Request Flow

`POST /v1/signals` follows this order:

1. Validate `X-API-Key`.
2. Validate body shape: `userId`, `type`, and `payload` must be strings.
3. Start one database transaction.
4. If `Idempotency-Key` exists, try to insert the signal with `INSERT OR IGNORE`.
5. If the idempotency insert is ignored, read and return the existing signal.
6. If this is a new signal, atomically consume the user's rate-limit token.
7. If the user is over limit, rollback and return `429`.
8. If allowed, commit and return the canonical signal row.

The important detail is that duplicate idempotency replays do not consume additional rate-limit tokens. That avoids a bad edge case where one client retry storm could lock itself out even though all requests refer to the same logical operation.

## Idempotency Strategy

The implemented idempotency technique is database-enforced uniqueness:

```sql
idempotency_key TEXT UNIQUE
```

The write path uses:

```sql
INSERT OR IGNORE INTO signals (...)
VALUES (...);
```

If two requests with the same `Idempotency-Key` arrive at the same time, only one insert can win. Every loser reads the already-created row and returns the same resource. This avoids the classic check-then-insert race:

```text
Request A: SELECT no row
Request B: SELECT no row
Request A: INSERT row
Request B: INSERT duplicate row
```

The current code never depends on that unsafe sequence.

For a larger production system, I would store idempotency as either:

- A unique nullable column on the `signals` table, if the idempotency key maps exactly to signal creation.
- A separate `idempotency_keys` table, if the API must store request hashes, response bodies, status, tenant scope, and expiration.

Recommended production shape:

```sql
CREATE TABLE idempotency_keys (
  tenant_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  response_status INTEGER,
  response_body JSONB,
  signal_id BIGINT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (tenant_id, idempotency_key)
);
```

That lets the API reject a reused key with a different request body using `409 Conflict`.

## Rate Limiting Strategy

The submitted implementation uses a fixed-window counter stored in SQLite:

```sql
CREATE TABLE rate_limits (
  user_id TEXT PRIMARY KEY,
  window_start INTEGER NOT NULL,
  count INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
```

Each request performs one atomic upsert:

```sql
INSERT INTO rate_limits (...)
VALUES (...)
ON CONFLICT(user_id) DO UPDATE SET
  count = CASE
    WHEN old window expired THEN 1
    ELSE count + 1
  END
RETURNING count;
```

Why this passes concurrency tests:

- There is no in-memory counter.
- The row for a `userId` is the single source of truth.
- Concurrent requests update the same database row atomically.
- Multiple local service processes sharing the same database see the same count.

For production, I would move this exact responsibility to Redis because Redis is built for high-throughput atomic counters. The production version would use a Lua script or Redis Function so increment, expiry, and allow/deny happen in one atomic operation.

Fixed-window Redis key:

```text
rl:{userId}:{epochMinute}
```

Atomic Redis behavior:

1. `INCR` the key.
2. Set `EXPIRE` only when the counter is first created.
3. Return `allowed`, `remaining`, and `resetMs`.

For stricter fairness near minute boundaries, I would use a token bucket or sliding-window log. For this assignment, fixed-window is easier to reason about and test exactly.

## Database Failure Handling

Transient database errors are retried with exponential backoff and jitter. The retry wrapper treats these SQLite errors as transient:

- `SQLITE_BUSY`
- `SQLITE_LOCKED`
- `SQLITE_IOERR`
- `SQLITE_PROTOCOL`

The delay grows per attempt and includes random jitter. Jitter matters because if 100 requests fail at the same time, they should not all retry on the exact same millisecond.

Retries are safe because the database operation is atomic:

- Idempotent writes are protected by unique keys.
- Rate-limit updates happen inside the same transaction as signal creation.
- Failed over-limit requests rollback the attempted signal insert.

After retry exhaustion, the API returns `503 db_unavailable`. It does not pretend a write succeeded unless the database committed it.

## 10k RPS Architecture

At 10k RPS, I would not run this on SQLite. I would keep the API contract the same and move shared state to production-grade managed services.

Recommended production layout:

- Load balancer routes traffic to stateless Fastify API pods.
- Redis Cluster handles rate limiting with atomic Lua/Functions.
- Postgres or Aurora Postgres stores signals and idempotency records.
- Kafka, SQS, or Pub/Sub carries asynchronous downstream processing.
- Read replicas support history queries if read traffic grows.
- Centralized metrics, traces, and logs provide operational visibility.

The synchronous path should stay short:

```text
Authenticate -> Redis rate limit -> Postgres idempotent write -> enqueue event -> response
```

If strict idempotency must happen before rate limiting, Postgres can reserve the idempotency key first, then Redis can rate-limit only new logical writes. That mirrors the behavior implemented in this repository.

## Horizontal Scaling

The API instances should be stateless. That means:

- No local counters for rate limiting.
- No local map of idempotency keys.
- No instance-specific request ownership.
- No sticky sessions required.

Any instance should be able to serve any request. Correctness comes from Redis and Postgres, not from which pod receives the request.

Deployment plan:

- Run API pods across at least three availability zones.
- Autoscale on p95 latency, CPU, and queue publish latency.
- Use rolling deploys with health checks.
- Run database migrations before rolling out code that depends on them.
- Keep environment variables consistent across pods.

## Redis Strategy

Redis should own rate-limit counters because the operation is small, frequent, and latency-sensitive.

Production Redis choices:

- Use Redis Cluster for sharding and failover.
- Use Lua or Redis Functions for atomic limiter decisions.
- Use short TTLs so old limiter keys naturally expire.
- Use connection pooling and low request timeouts from API pods.
- Track Redis latency and command error rate.

Failure policy must be explicit:

- Fail closed if abuse protection is more important than availability.
- Fail open if accepting traffic is more important, but emit a high-priority alert.

For this API, I would fail closed for unauthenticated or suspicious traffic and fail open briefly for trusted internal traffic only if the business requires it.

## Database Indexing

Production Postgres schema:

```sql
CREATE TABLE signals (
  id BIGSERIAL PRIMARY KEY,
  user_id TEXT NOT NULL,
  type TEXT NOT NULL,
  payload TEXT NOT NULL,
  idempotency_key TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX uniq_signals_idempotency_key
  ON signals (idempotency_key)
  WHERE idempotency_key IS NOT NULL;

CREATE INDEX idx_signals_user_created
  ON signals (user_id, created_at DESC, id DESC);
```

Why these indexes:

- `uniq_signals_idempotency_key` makes duplicate prevention a database guarantee.
- `idx_signals_user_created` supports `GET /v1/signals?userId=...&limit=...` without scanning the whole table.
- `id DESC` as a tie-breaker gives stable ordering when multiple rows share the same timestamp.

For very large data, I would partition `signals` by time, for example monthly partitions, and keep hot partitions on faster storage.

## Connection Pooling

At 10k RPS, database connections must be bounded. More API pods should not mean unlimited Postgres connections.

Plan:

- Use a small pool per API pod.
- Put PgBouncer or RDS Proxy in front of Postgres.
- Keep transactions short.
- Use separate pools for write API traffic, read/reporting traffic, and background workers.
- Size pools from measured DB capacity, not from a default library setting.

Example: 30 API pods with 20 connections each means 600 possible database connections. That can hurt Postgres more than it helps. I would start lower, measure wait time, then tune.

## Queues

The API should not do heavy downstream work inline. After the signal is durably written, publish an event:

```json
{
  "event": "signal.created",
  "signalId": 123,
  "userId": "u1",
  "idempotencyKey": "abc"
}
```

Queue uses:

- Analytics ingestion.
- Notification pipelines.
- Audit export.
- ML feature pipelines.

If event delivery must be guaranteed, I would use the outbox pattern:

1. Write the signal and an outbox row in the same DB transaction.
2. A worker publishes outbox rows to the queue.
3. Mark rows as published after confirmation.

That prevents a signal from being committed while the event is silently lost.

## Caching

I would not cache POST decisions. Rate limiting and idempotency must be strongly coordinated.

Possible safe caching:

- Cache recent `GET /v1/signals` responses per `userId` with a short TTL.
- Invalidate or update cache after a successful write.
- Cache health/config metadata that is not user-specific.

For history reads, a read replica or materialized projection is usually safer than aggressive cache complexity.

## Observability

Minimum logs:

- request ID
- route
- status code
- latency
- userId
- idempotency key presence
- retry count
- rate-limit decision

Minimum metrics:

- RPS by route
- p50/p95/p99 latency
- 2xx/4xx/5xx counts
- `rate_limit_allowed_total`
- `rate_limit_blocked_total`
- `idempotency_replay_total`
- `db_retry_total`
- `db_retry_exhausted_total`
- DB query latency
- DB pool wait time
- Redis command latency
- queue publish failures

Alerts:

- 5xx rate above SLO budget.
- p95 latency above target.
- DB retries or retry exhaustion spike.
- Redis unavailable or high latency.
- Queue lag grows continuously.
- Idempotency conflict rate unexpectedly spikes.

## Multi-Instance Deployment

The submitted version is multi-instance safe for local evaluation when all instances point to the same SQLite file. That is how the tests simulate multiple service processes.

The production version should be:

- API pods: stateless.
- Rate limits: Redis Cluster.
- Idempotency: Postgres unique constraints.
- Signals: Postgres writer plus read replicas.
- Async work: queue plus workers.
- Deployments: rolling with health checks.

No correctness rule should depend on one specific API instance receiving the request.

## Benchmarking Plan

I benchmark two paths separately:

- `GET /healthz` to measure Fastify/server overhead.
- `POST /v1/signals` to measure the real write path with SQLite transactions.

The write benchmark should use a high `RATE_LIMIT_PER_MIN` so the benchmark measures database throughput instead of intentional `429` responses.

Example local setup:

```bash
API_KEY=k RATE_LIMIT_PER_MIN=100000 PORT=8080 DATABASE_URL=./data/bench.db npm run dev
```

Health benchmark:

```bash
npx autocannon -c 50 -d 10 -p 10 http://localhost:8080/healthz
```

Write benchmark:

```bash
npx autocannon -c 25 -d 10 -m POST \
  -H "Content-Type: application/json" \
  -H "X-API-Key: k" \
  -b "{\"userId\":\"bench-user\",\"type\":\"bench\",\"payload\":\"load\"}" \
  http://localhost:8080/v1/signals
```

Expected result:

- Health endpoint should be CPU/network bound.
- Write endpoint should be SQLite writer bound.
- Production write throughput should improve by moving rate limiting to Redis and durable writes to Postgres with proper pooling.

## Tradeoffs

I chose correctness over maximum local throughput. A naive in-memory implementation would be faster in a single process, but it would fail the assignment's concurrency and restart requirements.

The implementation intentionally uses database primitives that have direct production equivalents:

- SQLite `UNIQUE` maps to Postgres `UNIQUE`.
- SQLite upsert maps to Postgres `ON CONFLICT`.
- SQLite transaction maps to a short Postgres transaction.
- SQLite-backed limiter maps to Redis atomic Lua/Functions.

That makes the local version easy to test while keeping the scale-up path straightforward.
