import { execFileSync } from "node:child_process";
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

function allocateEphemeralPort(excludePort: number): number {
  const probeScript = [
    'const net = require("node:net");',
    "const exclude = Number(process.argv[1]);",
    "function tryBind(attempt) {",
    "  if (attempt >= 32) process.exit(1);",
    "  const srv = net.createServer();",
    "  srv.once('error', () => tryBind(attempt + 1));",
    "  srv.listen(0, '127.0.0.1', () => {",
    "    const addr = srv.address();",
    "    const chosen = typeof addr === 'object' && addr !== null ? addr.port : 0;",
    "    srv.close(() => {",
    "      if (chosen > 0 && chosen !== exclude) process.stdout.write(String(chosen));",
    "      else tryBind(attempt + 1);",
    "    });",
    "  });",
    "}",
    "tryBind(0);",
  ].join("\n");
  const raw = execFileSync(process.execPath, ["-e", probeScript, String(excludePort)], {
    encoding: "utf8",
    timeout: 5000,
  }).trim();
  const allocated = Number(raw);
  if (!Number.isInteger(allocated) || allocated < 1 || allocated > 65535 || allocated === excludePort) {
    throw new Error(`Failed to allocate free ephemeral grader port (got ${JSON.stringify(raw)})`);
  }
  return allocated;
}

const url = `http://127.0.0.1:${port}`;
const useExternalServer = process.env["PROOFRIG_WEB_EXTERNAL_SERVER"] === "1";

function resolveGraderPort(): number {
  const existing = process.env["PROOFRIG_E2E_GRADER_PORT"];
  if (existing !== undefined && existing.length > 0) {
    const parsed = Number(existing);
    if (!Number.isInteger(parsed) || parsed < 1 || parsed > 65535 || parsed === port) {
      throw new Error(`Invalid PROOFRIG_E2E_GRADER_PORT: ${existing}`);
    }
    return parsed;
  }
  const allocated = allocateEphemeralPort(port);
  process.env["PROOFRIG_E2E_GRADER_PORT"] = String(allocated);
  return allocated;
}

export const graderPort: number | undefined = useExternalServer ? undefined : resolveGraderPort();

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
            PROOFRIG_GRADER_URL: `http://127.0.0.1:${String(graderPort)}`,
            X_LOCAL_EXPLORER: "false",
            X_LOCAL_OBSERVABILITY: "false",
          },
        },
      }),
});
