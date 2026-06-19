import {
  createSignalAtomic,
  listSignals,
  RateLimitExceededError,
  withDbRetry,
} from "./db.js";
import { getRateLimitPerMinute, getRateLimitWindowMs } from "./rateLimit.js";

function nowMs() {
  return Date.now();
}

function isNonEmptyString(value) {
  return typeof value === "string" && value.length > 0;
}

export async function postSignal(req, reply) {
  const idem = req.headers["idempotency-key"] || null;
  const { userId, type, payload } = req.body || {};
  if (
    !isNonEmptyString(userId) ||
    !isNonEmptyString(type) ||
    typeof payload !== "string"
  ) {
    return reply.code(400).send({ error: "invalid_body" });
  }

  try {
    const result = await withDbRetry(() =>
      createSignalAtomic({
        userId,
        type,
        payload,
        idemKey: idem,
        nowMs: nowMs(),
        rateLimitPerMin: getRateLimitPerMinute(),
        windowMs: getRateLimitWindowMs(),
      }),
    );

    return result.signal;
  } catch (e) {
    if (e instanceof RateLimitExceededError) {
      return reply.code(429).send({
        error: "rate_limited",
        remaining: e.rateLimit.remaining,
        resetMs: e.rateLimit.resetMs,
      });
    }

    req.log.error({ err: e, ctx: "insertSignal" });
    return reply.code(503).send({ error: "db_unavailable" });
  }
}

export async function getSignals(req, reply) {
  const { userId, limit = 20 } = req.query || {};
  if (!userId) return reply.code(400).send({ error: "missing_userId" });
  const parsedLimit = Number(limit);
  const lim =
    Number.isInteger(parsedLimit) && parsedLimit > 0
      ? Math.min(parsedLimit, 100)
      : 20;

  try {
    const rows = await withDbRetry(() => listSignals(userId, lim));
    return { items: rows };
  } catch (e) {
    req.log.error({ err: e, ctx: "listSignals" });
    return reply.code(503).send({ error: "db_unavailable" });
  }
}
