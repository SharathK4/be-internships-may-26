import test from "node:test";
import assert from "node:assert/strict";
import {
  assertAllSameId,
  getSignals,
  makeTempDb,
  postSignal,
  requestJson,
  startServer,
} from "./helpers.js";

test("100 concurrent requests with the same Idempotency-Key create one signal", async () => {
  const server = await startServer({ RATE_LIMIT_PER_MIN: "5" });

  try {
    const responses = await Promise.all(
      Array.from({ length: 100 }, () =>
        postSignal(
          server.base,
          { userId: "idem-user", type: "note", payload: "same" },
          { "Idempotency-Key": "idem-concurrent-100" },
        ),
      ),
    );

    assert.deepEqual(
      new Set(responses.map((res) => res.status)),
      new Set([200]),
    );
    assertAllSameId(responses);

    const list = await getSignals(server.base, "idem-user", 100);
    assert.equal(list.status, 200);
    assert.equal(list.body.items.length, 1);
  } finally {
    await server.stop();
  }
});

test("idempotency survives process restarts", async () => {
  const temp = makeTempDb();

  try {
    const firstServer = await startServer({ DATABASE_URL: temp.dbPath });
    const first = await postSignal(
      firstServer.base,
      { userId: "restart-user", type: "note", payload: "durable" },
      { "Idempotency-Key": "restart-key" },
    );
    await firstServer.stop({ cleanup: false });

    const secondServer = await startServer({ DATABASE_URL: temp.dbPath });
    const second = await postSignal(
      secondServer.base,
      { userId: "restart-user", type: "note", payload: "durable" },
      { "Idempotency-Key": "restart-key" },
    );
    await secondServer.stop({ cleanup: false });

    assert.equal(first.status, 200);
    assert.equal(second.status, 200);
    assert.equal(second.body.id, first.body.id);
    assert.equal(second.body.createdAt, first.body.createdAt);
  } finally {
    temp.cleanup();
  }
});

test("transient DB failures are retried without creating duplicates", async () => {
  const server = await startServer({
    DB_FAIL_FIRST_N: "2",
    DB_MAX_RETRIES: "5",
    RATE_LIMIT_PER_MIN: "10",
  });

  try {
    const response = await postSignal(
      server.base,
      { userId: "retry-user", type: "note", payload: "eventual" },
      { "Idempotency-Key": "retry-key" },
    );

    assert.equal(response.status, 200);

    const replay = await postSignal(
      server.base,
      { userId: "retry-user", type: "note", payload: "eventual" },
      { "Idempotency-Key": "retry-key" },
    );
    assert.equal(replay.status, 200);
    assert.equal(replay.body.id, response.body.id);

    const list = await getSignals(server.base, "retry-user", 10);
    assert.equal(list.body.items.length, 1);
  } finally {
    await server.stop();
  }
});

test("exhausted DB retries return 503", async () => {
  const server = await startServer({
    DB_FAIL_FIRST_N: "10",
    DB_MAX_RETRIES: "2",
  });

  try {
    const response = await postSignal(server.base, {
      userId: "down-user",
      type: "note",
      payload: "will-fail",
    });

    assert.equal(response.status, 503);
    assert.equal(response.body.error, "db_unavailable");
  } finally {
    await server.stop();
  }
});

test("request validation and auth edge cases are explicit", async () => {
  const server = await startServer();

  try {
    const invalid = await postSignal(server.base, {
      userId: "edge-user",
      type: "note",
      payload: { not: "a string" },
    });
    assert.equal(invalid.status, 400);

    const unauthorized = await requestJson(
      "GET",
      `${server.base}/v1/signals?userId=edge-user`,
    );
    assert.equal(unauthorized.status, 401);

    const preflight = await requestJson("OPTIONS", `${server.base}/v1/signals`);
    assert.equal(preflight.status, 204);

    const missingUser = await requestJson("GET", `${server.base}/v1/signals`, {
      headers: { "x-api-key": "k" },
    });
    assert.equal(missingUser.status, 400);
  } finally {
    await server.stop();
  }
});
