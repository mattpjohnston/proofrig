import process from "node:process";
import { defineConfig } from "@playwright/test";

const rawPort = process.env["PROOFRIG_WEB_PORT"];
const port = rawPort !== undefined && rawPort.length > 0 ? Number(rawPort) : 4296;
if (!Number.isInteger(port) || port < 1 || port > 65535) {
  throw new Error(`Invalid PROOFRIG_WEB_PORT: ${String(rawPort)}`);
}

const rawWorkers = process.env["PROOFRIG_PW_WORKERS"];
const workers = rawWorkers !== undefined && rawWorkers.length > 0 ? Number(rawWorkers) : 2;
if (!Number.isInteger(workers) || workers < 1 || workers > 16) {
  throw new Error(`Invalid PROOFRIG_PW_WORKERS: ${String(rawWorkers)}`);
}

const url = `http://127.0.0.1:${port}`;
export const graderPort = port === 65535 ? port - 1 : port + 1;
const useExternalServer = process.env["PROOFRIG_WEB_EXTERNAL_SERVER"] === "1";

export default defineConfig({
  testDir: "./test/e2e",
  fullyParallel: true,
  workers,
  use: { baseURL: url },
  ...(useExternalServer
    ? {}
    : {
        webServer: {
          command: `pnpm exec vite preview --host 127.0.0.1 --port ${port} --strictPort --bypass-lock`,
          url,
          // Disable Cloudflare local explorer & OTLP trace collector during E2E preview runs;
          // otherwise concurrent reloads saturate workerd's SQLite OTLP export and stall under I/O load.
          env: {
            PROOFRIG_GRADER_URL: `http://127.0.0.1:${graderPort}`,
            X_LOCAL_EXPLORER: "false",
            X_LOCAL_OBSERVABILITY: "false",
          },
        },
      }),
});
