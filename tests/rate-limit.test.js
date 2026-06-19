import test from "node:test";
import assert from "node:assert/strict";
import { getSignals, makeTempDb, postSignal, startServer } from "./helpers.js";

function statusCounts(responses) {
  return responses.reduce((acc, response) => {
    acc[response.status] = (acc[response.status] || 0) + 1;
    return acc;
  }, {});
}

test("parallel burst allows exactly RATE_LIMIT_PER_MIN writes per user", async () => {
  const server = await startServer({ RATE_LIMIT_PER_MIN: "5" });

  try {
    const responses = await Promise.all(
      Array.from({ length: 30 }, (_, i) =>
        postSignal(server.base, {
          userId: "burst-user",
          type: "note",
          payload: `payload-${i}`,
        }),
      ),
    );

    const counts = statusCounts(responses);
    assert.equal(counts[200], 5);
    assert.equal(counts[429], 25);

    const list = await getSignals(server.base, "burst-user", 100);
    assert.equal(list.body.items.length, 5);
  } finally {
    await server.stop();
  }
});

test("rate limits are isolated by userId", async () => {
  const server = await startServer({ RATE_LIMIT_PER_MIN: "3" });

  try {
    const responses = await Promise.all([
      ...Array.from({ length: 4 }, (_, i) =>
        postSignal(server.base, {
          userId: "user-a",
          type: "note",
          payload: `a-${i}`,
        }),
      ),
      ...Array.from({ length: 4 }, (_, i) =>
        postSignal(server.base, {
          userId: "user-b",
          type: "note",
          payload: `b-${i}`,
        }),
      ),
    ]);

    const userA = await getSignals(server.base, "user-a", 10);
    const userB = await getSignals(server.base, "user-b", 10);
    assert.equal(userA.body.items.length, 3);
    assert.equal(userB.body.items.length, 3);
    assert.equal(statusCounts(responses)[429], 2);
  } finally {
    await server.stop();
  }
});

test("rate limit is shared by multiple service instances using the same database", async () => {
  const temp = makeTempDb();
  const first = await startServer({
    DATABASE_URL: temp.dbPath,
    RATE_LIMIT_PER_MIN: "5",
  });
  const second = await startServer({
    DATABASE_URL: temp.dbPath,
    RATE_LIMIT_PER_MIN: "5",
  });

  try {
    const responses = await Promise.all(
      Array.from({ length: 20 }, (_, i) =>
        postSignal(i % 2 === 0 ? first.base : second.base, {
          userId: "multi-instance-user",
          type: "note",
          payload: `multi-${i}`,
        }),
      ),
    );

    const counts = statusCounts(responses);
    assert.equal(counts[200], 5);
    assert.equal(counts[429], 15);

    const list = await getSignals(first.base, "multi-instance-user", 100);
    assert.equal(list.body.items.length, 5);
  } finally {
    await first.stop({ cleanup: false });
    await second.stop({ cleanup: false });
    temp.cleanup();
  }
});

test("GET limit is clamped and invalid values do not disable LIMIT", async () => {
  const server = await startServer({ RATE_LIMIT_PER_MIN: "20" });

  try {
    await Promise.all(
      Array.from({ length: 8 }, (_, i) =>
        postSignal(server.base, {
          userId: "limit-user",
          type: "note",
          payload: `limit-${i}`,
        }),
      ),
    );

    const negative = await getSignals(server.base, "limit-user", -1);
    const tooLarge = await getSignals(server.base, "limit-user", 500);
    const exact = await getSignals(server.base, "limit-user", 2);

    assert.equal(negative.status, 200);
    assert.equal(negative.body.items.length, 8);
    assert.equal(tooLarge.body.items.length, 8);
    assert.equal(exact.body.items.length, 2);
  } finally {
    await server.stop();
  }
});
