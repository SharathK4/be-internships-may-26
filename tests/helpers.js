import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { once } from "node:events";
import { setTimeout as wait } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const testDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(testDir, "..");

export async function getFreePort() {
  const server = net.createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const { port } = server.address();
  server.close();
  await once(server, "close");
  return port;
}

export function makeTempDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "signals-test-"));
  return {
    dir,
    dbPath: path.join(dir, "signals.db"),
    cleanup() {
      fs.rmSync(dir, { recursive: true, force: true });
    },
  };
}

export async function startServer(env = {}) {
  const temp = env.DATABASE_URL ? null : makeTempDb();
  const port = env.PORT ? Number(env.PORT) : await getFreePort();
  const childEnv = {
    ...process.env,
    API_KEY: "k",
    DATABASE_URL: temp?.dbPath,
    DB_FAIL_RATE: "0",
    DB_FAIL_FIRST_N: "0",
    DB_MAX_RETRIES: "5",
    LOG_LEVEL: "silent",
    PORT: String(port),
    RATE_LIMIT_PER_MIN: "1000",
    ...env,
  };

  const child = spawn(process.execPath, ["src/server.js"], {
    cwd: repoRoot,
    env: childEnv,
    stdio: ["ignore", "pipe", "pipe"],
  });

  let logs = "";
  child.stdout.on("data", (chunk) => {
    logs += chunk.toString();
  });
  child.stderr.on("data", (chunk) => {
    logs += chunk.toString();
  });

  try {
    await waitForHealth(port, child, () => logs);
  } catch (err) {
    child.kill();
    temp?.cleanup();
    throw err;
  }

  return {
    base: `http://127.0.0.1:${port}`,
    dbPath: childEnv.DATABASE_URL,
    port,
    async stop({ cleanup = true } = {}) {
      child.kill();
      await Promise.race([once(child, "exit"), wait(1000)]);
      if (cleanup) temp?.cleanup();
    },
  };
}

async function waitForHealth(port, child, getLogs) {
  for (let i = 0; i < 80; i += 1) {
    if (child.exitCode !== null) {
      throw new Error(
        `server exited early with ${child.exitCode}\n${getLogs()}`,
      );
    }

    try {
      const res = await requestJson("GET", `http://127.0.0.1:${port}/healthz`);
      if (res.status === 200) return;
    } catch {
      // Keep polling until the child has finished binding the port.
    }

    await wait(50);
  }

  throw new Error(`server did not become healthy\n${getLogs()}`);
}

export async function postSignal(base, body, headers = {}) {
  return requestJson("POST", `${base}/v1/signals`, {
    headers: {
      "content-type": "application/json",
      "x-api-key": "k",
      ...headers,
    },
    body,
  });
}

export async function getSignals(base, userId, limit, headers = {}) {
  const url = new URL(`${base}/v1/signals`);
  url.searchParams.set("userId", userId);
  if (typeof limit !== "undefined")
    url.searchParams.set("limit", String(limit));
  return requestJson("GET", url, {
    headers: {
      "x-api-key": "k",
      ...headers,
    },
  });
}

export async function requestJson(method, url, { headers = {}, body } = {}) {
  return new Promise((resolve, reject) => {
    const parsed = new URL(url);
    const data = typeof body === "undefined" ? null : JSON.stringify(body);
    const req = http.request(
      parsed,
      {
        method,
        headers: data
          ? { "content-length": Buffer.byteLength(data), ...headers }
          : headers,
      },
      (res) => {
        let chunks = "";
        res.on("data", (chunk) => {
          chunks += chunk;
        });
        res.on("end", () => {
          const parsedBody = chunks ? JSON.parse(chunks) : {};
          resolve({
            status: res.statusCode,
            body: parsedBody,
            headers: res.headers,
          });
        });
      },
    );

    req.on("error", reject);
    if (data) req.write(data);
    req.end();
  });
}

export function assertAllSameId(responses) {
  const ids = new Set(responses.map((res) => res.body.id));
  assert.equal(ids.size, 1);
  return [...ids][0];
}
