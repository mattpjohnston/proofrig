import { randomBytes } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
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
const useExternalServer = process.env["PROOFRIG_WEB_EXTERNAL_SERVER"] === "1";

function resolveGraderStateFile(): string {
  const existing = process.env["PROOFRIG_E2E_GRADER_STATE_FILE"];
  if (existing !== undefined && existing.trim().length > 0) {
    return existing.trim();
  }
  const stateFile = join(tmpdir(), `proofrig-e2e-grader-${process.pid}-${randomBytes(6).toString("hex")}.json`);
  process.env["PROOFRIG_E2E_GRADER_STATE_FILE"] = stateFile;
  return stateFile;
}

export const graderStateFile: string | undefined = useExternalServer ? undefined : resolveGraderStateFile();

export default defineConfig({
  testDir: "./test/e2e",
  fullyParallel: true,
  workers,
  use: { baseURL: url },
  ...(graderStateFile === undefined
    ? {}
    : {
        webServer: {
          command: `node ./test/e2e/preview-with-fake-grader.mjs --port ${port}`,
          url,
          gracefulShutdown: { signal: "SIGTERM", timeout: 5000 },
          // Disable Cloudflare local explorer & OTLP trace collector during E2E preview runs;
          // otherwise concurrent reloads saturate workerd's SQLite OTLP export and stall under I/O load.
          env: {
            PROOFRIG_E2E_GRADER_STATE_FILE: graderStateFile,
            X_LOCAL_EXPLORER: "false",
            X_LOCAL_OBSERVABILITY: "false",
          },
        },
      }),
});
