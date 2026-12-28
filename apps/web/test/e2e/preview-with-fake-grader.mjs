import { Buffer } from "node:buffer";
import { spawn } from "node:child_process";
import { mkdirSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { dirname } from "node:path";
import process from "node:process";

// Minimal deterministic RFC 1952 empty gzip archive (starts with 0x1f 0x8b).
const FAKE_STARTER_ARCHIVE = Buffer.from([
  0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
  0x00,
]);

function parseWebPort(argv) {
  let rawPort = process.env["PROOFRIG_WEB_PORT"];
  for (let i = 0; i < argv.length; i += 1) {
    if (argv[i] === "--port") {
      rawPort = argv[i + 1];
      i += 1;
    }
  }
  const port = Number(rawPort);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error(`Invalid preview port: ${String(rawPort)}`);
  }
  return port;
}

function resolveStateFile() {
  const raw = process.env["PROOFRIG_E2E_GRADER_STATE_FILE"];
  const trimmed = raw?.trim() ?? "";
  if (trimmed.length === 0) {
    throw new Error("PROOFRIG_E2E_GRADER_STATE_FILE must be set");
  }
  return trimmed;
}

function writeStateAtomically(stateFile, payload) {
  mkdirSync(dirname(stateFile), { recursive: true });
  const tempFile = `${stateFile}.${process.pid}.tmp`;
  try {
    writeFileSync(tempFile, `${JSON.stringify(payload)}\n`, { encoding: "utf8", mode: 0o600 });
    renameSync(tempFile, stateFile);
  } catch (error) {
    rmSync(tempFile, { force: true });
    throw error;
  }
}

function createFakeGraderHandler(recordedPaths) {
  return (req, res) => {
    req.resume();
    const method = req.method ?? "GET";
    const rawUrl = req.url ?? "/";
    let parsed;
    try {
      parsed = new URL(rawUrl, "http://127.0.0.1");
    } catch {
      res.writeHead(400, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
      res.end(JSON.stringify({ ok: false, error: "Invalid request URL." }));
      return;
    }

    if (method === "GET" && /^\/api\/starters\/[^/]+$/.test(parsed.pathname)) {
      recordedPaths.push(rawUrl);
      res.writeHead(200, {
        "Content-Type": "application/gzip",
        "Cache-Control": "no-store",
      });
      res.end(FAKE_STARTER_ARCHIVE);
      return;
    }

    if (method === "GET" && parsed.pathname === "/_recorded") {
      res.writeHead(200, {
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": "no-store",
      });
      res.end(JSON.stringify({ paths: recordedPaths }));
      return;
    }

    if (method === "POST" && parsed.pathname === "/_reset") {
      recordedPaths.length = 0;
      res.writeHead(200, {
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": "no-store",
      });
      res.end(JSON.stringify({ ok: true }));
      return;
    }

    res.writeHead(503, {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
    });
    res.end(
      JSON.stringify({
        ok: false,
        error: "Fake E2E grader only serves /api/starters/* for Playwright preview tests.",
      }),
    );
  };
}

function listenOnEphemeralPort(handler) {
  return new Promise((resolve, reject) => {
    const server = createServer(handler);
    const onError = (error) => {
      server.off("listening", onListening);
      reject(error);
    };
    const onListening = () => {
      server.off("error", onError);
      const addr = server.address();
      if (typeof addr !== "object" || addr === null || addr.port <= 0) {
        server.close(() => reject(new Error("Fake grader bound without a TCP port.")));
        return;
      }
      resolve({ server, port: addr.port });
    };
    server.once("error", onError);
    server.once("listening", onListening);
    server.listen(0, "127.0.0.1");
  });
}

async function startFakeGrader(handler, excludePort) {
  const first = await listenOnEphemeralPort(handler);
  if (first.port !== excludePort) {
    return first;
  }
  // Keep the colliding socket open while binding again so the kernel cannot hand out excludePort twice.
  try {
    return await listenOnEphemeralPort(handler);
  } finally {
    await new Promise((resolve) => {
      first.server.close(resolve);
    });
  }
}

async function main() {
  const webPort = parseWebPort(process.argv.slice(2));
  const stateFile = resolveStateFile();
  const recordedPaths = [];

  let stateRemoved = false;
  const unlinkStateFile = () => {
    if (stateRemoved) {
      return;
    }
    stateRemoved = true;
    try {
      rmSync(stateFile, { force: true });
    } catch {
      // Ignore cleanup errors during process teardown.
    }
  };

  const { server, port: graderPort } = await startFakeGrader(createFakeGraderHandler(recordedPaths), webPort);
  const graderUrl = `http://127.0.0.1:${graderPort}`;

  const closeServer = () =>
    new Promise((resolve) => {
      server.closeAllConnections();
      server.close(() => resolve());
    });

  try {
    writeStateAtomically(stateFile, {
      url: graderUrl,
      archiveBase64: FAKE_STARTER_ARCHIVE.toString("base64"),
    });
  } catch (error) {
    unlinkStateFile();
    await closeServer();
    throw error;
  }

  process.on("exit", unlinkStateFile);

  const child = spawn(
    "pnpm",
    ["exec", "vite", "preview", "--host", "127.0.0.1", "--port", String(webPort), "--strictPort", "--bypass-lock"],
    {
      stdio: "inherit",
      env: {
        ...process.env,
        PROOFRIG_GRADER_URL: graderUrl,
        X_LOCAL_EXPLORER: "false",
        X_LOCAL_OBSERVABILITY: "false",
      },
    },
  );

  let shuttingDown = false;
  let exiting = false;
  let forceKillTimer;

  const finishShutdown = async (exitCode) => {
    if (exiting) {
      return;
    }
    exiting = true;
    if (forceKillTimer !== undefined) {
      clearTimeout(forceKillTimer);
      forceKillTimer = undefined;
    }
    unlinkStateFile();
    await closeServer();
    process.exit(exitCode);
  };

  const handleSignal = (signal) => {
    if (shuttingDown) {
      return;
    }
    shuttingDown = true;
    unlinkStateFile();
    if (child.exitCode === null && child.signalCode === null) {
      child.kill(signal);
      forceKillTimer = setTimeout(() => {
        if (child.exitCode === null && child.signalCode === null) {
          child.kill("SIGKILL");
        }
        void finishShutdown(0);
      }, 4_000);
      return;
    }
    void finishShutdown(0);
  };

  process.on("SIGTERM", () => handleSignal("SIGTERM"));
  process.on("SIGINT", () => handleSignal("SIGINT"));

  child.once("error", (error) => {
    process.stderr.write(`Failed to start vite preview: ${error.message}\n`);
    if (!shuttingDown) {
      shuttingDown = true;
      void finishShutdown(1);
    }
  });

  child.once("exit", (code) => {
    const exitCode = shuttingDown ? 0 : (code ?? 1);
    shuttingDown = true;
    void finishShutdown(exitCode);
  });
}

void main().catch((error) => {
  const message = error instanceof Error ? (error.stack ?? error.message) : String(error);
  process.stderr.write(`${message}\n`);
  process.exit(1);
});
