import "dotenv/config";
import { buildApp } from "./app.js";

const PORT = Number(process.env.PORT || 8080);
const app = buildApp();

app.listen({ host: "0.0.0.0", port: PORT }).catch((e) => {
  app.log.error(e);
  process.exit(1);
});
