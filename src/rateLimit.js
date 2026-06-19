import "dotenv/config";
import { consumeRateLimit, withDbRetry } from "./db.js";

const WINDOW_MS = 60_000;

export function getRateLimitPerMinute() {
  const parsed = Number(process.env.RATE_LIMIT_PER_MIN || 5);
  return Number.isFinite(parsed) && parsed > 0 ? Math.floor(parsed) : 5;
}

export function getRateLimitWindowMs() {
  return WINDOW_MS;
}

export async function checkAndConsume(userId, nowMs = Date.now()) {
  return withDbRetry(() =>
    consumeRateLimit(userId, nowMs, getRateLimitPerMinute(), WINDOW_MS),
  );
}
