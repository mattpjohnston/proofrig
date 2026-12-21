import {
  GraderScenarioSlugSchema,
  MAX_STARTER_ARCHIVE_BYTES,
  STARTER_TIMEOUT_MS,
  START_GRADER_COMMAND,
  type FetchLike,
} from "./submission";

function plainTextResponse(body: string, status: number): Response {
  return new Response(body, {
    status,
    headers: {
      "Content-Type": "text/plain; charset=utf-8",
      "Cache-Control": "no-store",
    },
  });
}

function isAllowedArchiveContentType(contentType: string | null): boolean {
  if (contentType === null) {
    return false;
  }
  const mediaType = contentType.split(";")[0]?.trim().toLowerCase() ?? "";
  return (
    mediaType === "application/gzip" || mediaType === "application/x-gzip" || mediaType === "application/octet-stream"
  );
}

function createAbortError(): Error {
  const err = new Error("The operation was aborted.");
  err.name = "AbortError";
  return err;
}

async function readBoundedBytes(
  response: Response,
  maxBytes: number,
  signal: AbortSignal,
): Promise<Uint8Array<ArrayBuffer> | null> {
  if (signal.aborted) {
    throw createAbortError();
  }

  const rawLength = response.headers.get("Content-Length");
  if (rawLength !== null) {
    const declared = Number(rawLength);
    if (Number.isFinite(declared) && declared > maxBytes) {
      return null;
    }
  }

  const readPromise = (async (): Promise<Uint8Array<ArrayBuffer> | null> => {
    if (response.body === null) {
      const buf = await response.arrayBuffer();
      if (buf.byteLength > maxBytes) {
        return null;
      }
      return new Uint8Array(buf);
    }

    const reader = response.body.getReader();
    const chunks: Uint8Array[] = [];
    let total = 0;
    const cancelOnAbort = () => {
      void reader.cancel().catch(() => {});
    };
    signal.addEventListener("abort", cancelOnAbort, { once: true });
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (signal.aborted) {
          throw createAbortError();
        }
        if (done) {
          break;
        }
        if (value !== undefined) {
          total += value.byteLength;
          if (total > maxBytes) {
            await reader.cancel();
            return null;
          }
          chunks.push(value);
        }
      }
    } finally {
      signal.removeEventListener("abort", cancelOnAbort);
      reader.releaseLock();
    }

    const out = new Uint8Array(new ArrayBuffer(total));
    let offset = 0;
    for (const chunk of chunks) {
      out.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return out;
  })();

  let onAbort: (() => void) | null = null;
  const abortPromise = new Promise<never>((_resolve, reject) => {
    onAbort = () => reject(createAbortError());
    if (signal.aborted) {
      onAbort();
    } else {
      signal.addEventListener("abort", onAbort, { once: true });
    }
  });

  try {
    return await Promise.race([readPromise, abortPromise]);
  } finally {
    if (onAbort !== null) {
      signal.removeEventListener("abort", onAbort);
    }
    void readPromise.catch(() => {});
  }
}

export async function handleStarterArchiveGet(
  scenarioParam: string,
  graderOrigin: string,
  fetchImpl: FetchLike = (url, init) => globalThis.fetch(url, init),
): Promise<Response> {
  const parsed = GraderScenarioSlugSchema.safeParse(scenarioParam.trim().toLowerCase());
  if (!parsed.success) {
    return plainTextResponse("Unknown scenario. Expected pr01, pr02, or pr03.\n", 404);
  }

  const slug = parsed.data;
  const filename = `proofrig-${slug}-starter.tar.gz`;
  const upstreamOrigin = graderOrigin.trim().replace(/\/+$/, "");
  const upstreamUrl = `${upstreamOrigin}/api/starters/${slug}.tar.gz`;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), STARTER_TIMEOUT_MS);

  try {
    const upstream = await fetchImpl(upstreamUrl, {
      method: "GET",
      signal: controller.signal,
    });
    if (upstream.status !== 200) {
      const status = upstream.status === 404 ? 404 : upstream.status >= 500 ? 503 : 502;
      return plainTextResponse(
        `Starter archive request failed (HTTP ${upstream.status}). Ensure the local grader API is running: ${START_GRADER_COMMAND}\n`,
        status,
      );
    }

    if (!isAllowedArchiveContentType(upstream.headers.get("Content-Type"))) {
      return plainTextResponse("Grader API returned an unexpected content type for the starter archive.\n", 502);
    }

    const bytes = await readBoundedBytes(upstream, MAX_STARTER_ARCHIVE_BYTES, controller.signal);
    if (bytes === null) {
      return plainTextResponse("Starter archive exceeded the maximum allowed size.\n", 502);
    }
    if (bytes.byteLength < 2 || bytes[0] !== 0x1f || bytes[1] !== 0x8b) {
      return plainTextResponse("Grader API returned an invalid gzip archive.\n", 502);
    }

    return new Response(bytes, {
      status: 200,
      headers: {
        "Content-Type": "application/gzip",
        "Content-Disposition": `attachment; filename="${filename}"`,
        "Cache-Control": "no-store",
      },
    });
  } catch (error) {
    const isTimeout = error instanceof Error && error.name === "AbortError";
    const detail = isTimeout
      ? "Starter download timed out."
      : `Local grader API is unreachable. Start it with: ${START_GRADER_COMMAND}`;
    return plainTextResponse(`${detail}\n`, 503);
  } finally {
    clearTimeout(timer);
  }
}
