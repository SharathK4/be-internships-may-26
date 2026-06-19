import "dotenv/config";
import Fastify from "fastify";
import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";
import { postSignal, getSignals } from "./signals.js";

const appDir = path.dirname(fileURLToPath(import.meta.url));
const dashboardPath = path.resolve(appDir, "..", "dashboard", "index.html");

export function buildApp(options = {}) {
  const app = Fastify({
    logger: options.logger ?? { level: process.env.LOG_LEVEL || "info" },
  });

  const apiKey = process.env.API_KEY || "change-me";

  app.addHook("onRequest", async (req, reply) => {
    reply
      .header("Access-Control-Allow-Origin", "*")
      .header("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
      .header(
        "Access-Control-Allow-Headers",
        "Content-Type, X-API-Key, Idempotency-Key",
      );

    if (req.method === "OPTIONS") {
      return reply.code(204).send();
    }

    if (req.url === "/healthz" || req.url === "/dashboard" || req.url === "/")
      return;

    const key = req.headers["x-api-key"];
    if (!key || key !== apiKey) {
      return reply.code(401).send({ error: "unauthorized" });
    }
  });

  app.get("/healthz", async () => ({ ok: true }));
  app.get("/", async (_req, reply) => reply.redirect("/dashboard"));
  app.get("/dashboard", async (_req, reply) => {
    return reply
      .type("text/html; charset=utf-8")
      .send(fs.readFileSync(dashboardPath, "utf8"));
  });
  app.post("/v1/signals", postSignal);
  app.get("/v1/signals", getSignals);

  return app;
}
