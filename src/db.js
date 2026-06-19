import "dotenv/config";
import Database from "better-sqlite3";
import fs from "fs";
import path from "path";

const dbPath = process.env.DATABASE_URL || "./data/signals.db";
fs.mkdirSync(path.dirname(dbPath), { recursive: true });
const db = new Database(dbPath);
db.pragma("journal_mode = WAL");
db.pragma("synchronous = NORMAL");
db.pragma("busy_timeout = 5000");

db.exec(`
CREATE TABLE IF NOT EXISTS signals (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id TEXT NOT NULL,
  type TEXT NOT NULL,
  payload TEXT NOT NULL,
  idempotency_key TEXT UNIQUE,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_user_created ON signals(user_id, created_at);

CREATE TABLE IF NOT EXISTS rate_limits (
  user_id TEXT PRIMARY KEY,
  window_start INTEGER NOT NULL,
  count INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_rate_limits_updated ON rate_limits(updated_at);
`);

let deterministicFailuresRemaining = Number(process.env.DB_FAIL_FIRST_N || 0);

function maybeFail() {
  if (deterministicFailuresRemaining > 0) {
    deterministicFailuresRemaining -= 1;
    const err = new Error("simulated_db_failure");
    err.code = "SQLITE_BUSY";
    throw err;
  }

  const rate = Number(process.env.DB_FAIL_RATE || 0);
  if (rate > 0 && Math.random() < rate) {
    const err = new Error("simulated_db_failure");
    err.code = "SQLITE_BUSY";
    throw err;
  }
}

export class RateLimitExceededError extends Error {
  constructor(rateLimit) {
    super("rate_limited");
    this.name = "RateLimitExceededError";
    this.rateLimit = rateLimit;
  }
}

const transientCodes = new Set([
  "SQLITE_BUSY",
  "SQLITE_LOCKED",
  "SQLITE_IOERR",
  "SQLITE_PROTOCOL",
]);

export function isTransientDbError(err) {
  return Boolean(err && transientCodes.has(err.code));
}

export async function withDbRetry(operation, options = {}) {
  const maxRetries = Number(
    process.env.DB_MAX_RETRIES || options.maxRetries || 5,
  );
  const baseDelayMs = Number(
    process.env.DB_RETRY_BASE_MS || options.baseDelayMs || 20,
  );
  const maxDelayMs = Number(
    process.env.DB_RETRY_MAX_MS || options.maxDelayMs || 500,
  );

  for (let attempt = 0; ; attempt += 1) {
    try {
      return operation();
    } catch (err) {
      if (!isTransientDbError(err) || attempt >= maxRetries) {
        throw err;
      }

      const exponential = Math.min(maxDelayMs, baseDelayMs * 2 ** attempt);
      const jitter = Math.floor(Math.random() * exponential);
      await new Promise((resolve) => setTimeout(resolve, exponential + jitter));
    }
  }
}

const signalProjection =
  "id, user_id as userId, type, payload, idempotency_key as idempotencyKey, created_at as createdAt";

const selectSignalById = db.prepare(
  `SELECT ${signalProjection} FROM signals WHERE id = ?`,
);

const selectSignalByIdemKey = db.prepare(
  `SELECT ${signalProjection} FROM signals WHERE idempotency_key = ?`,
);

const insertSignal = db.prepare(`
  INSERT INTO signals (user_id, type, payload, idempotency_key, created_at)
  VALUES (?, ?, ?, ?, ?)
`);

const insertSignalIfIdempotentNew = db.prepare(`
  INSERT OR IGNORE INTO signals (user_id, type, payload, idempotency_key, created_at)
  VALUES (?, ?, ?, ?, ?)
`);

const consumeRateLimitStmt = db.prepare(`
  INSERT INTO rate_limits (user_id, window_start, count, updated_at)
  VALUES (?, ?, 1, ?)
  ON CONFLICT(user_id) DO UPDATE SET
    window_start = CASE
      WHEN rate_limits.window_start < excluded.window_start THEN excluded.window_start
      ELSE rate_limits.window_start
    END,
    count = CASE
      WHEN rate_limits.window_start < excluded.window_start THEN 1
      ELSE rate_limits.count + 1
    END,
    updated_at = excluded.updated_at
  RETURNING window_start as windowStart, count
`);

function consumeRateLimitInTransaction(userId, nowMs, limit, windowMs) {
  const windowStart = Math.floor(nowMs / windowMs) * windowMs;
  const row = consumeRateLimitStmt.get(userId, windowStart, nowMs);
  return {
    ok: row.count <= limit,
    remaining: Math.max(limit - row.count, 0),
    resetMs: row.windowStart + windowMs,
    count: row.count,
    limit,
  };
}

const createSignalTx = db.transaction(
  ({ userId, type, payload, idemKey, nowMs, rateLimitPerMin, windowMs }) => {
    const normalizedPayload = String(payload);

    if (idemKey) {
      const insertInfo = insertSignalIfIdempotentNew.run(
        userId,
        type,
        normalizedPayload,
        idemKey,
        nowMs,
      );

      if (insertInfo.changes === 0) {
        return {
          signal: selectSignalByIdemKey.get(idemKey),
          rateLimit: null,
          replayed: true,
        };
      }

      const rateLimit = consumeRateLimitInTransaction(
        userId,
        nowMs,
        rateLimitPerMin,
        windowMs,
      );
      if (!rateLimit.ok) {
        throw new RateLimitExceededError(rateLimit);
      }

      return {
        signal: selectSignalByIdemKey.get(idemKey),
        rateLimit,
        replayed: false,
      };
    }

    const rateLimit = consumeRateLimitInTransaction(
      userId,
      nowMs,
      rateLimitPerMin,
      windowMs,
    );
    if (!rateLimit.ok) {
      throw new RateLimitExceededError(rateLimit);
    }

    const info = insertSignal.run(userId, type, normalizedPayload, null, nowMs);
    return {
      signal: selectSignalById.get(info.lastInsertRowid),
      rateLimit,
      replayed: false,
    };
  },
);

export function createSignalAtomic(args) {
  maybeFail();
  return createSignalTx(args);
}

export function consumeRateLimit(userId, nowMs, limit, windowMs) {
  maybeFail();
  return db.transaction(() =>
    consumeRateLimitInTransaction(userId, nowMs, limit, windowMs),
  )();
}

export function getByIdemKey(idemKey) {
  maybeFail();
  return selectSignalByIdemKey.get(idemKey);
}

export function listSignals(userId, limit) {
  maybeFail();
  const stmt = db.prepare(
    `SELECT ${signalProjection}
     FROM signals
     WHERE user_id = ?
     ORDER BY created_at DESC, id DESC
     LIMIT ?`,
  );
  return stmt.all(userId, limit);
}

export function closeDb() {
  db.close();
}
