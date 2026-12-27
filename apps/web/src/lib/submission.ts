import { z } from "zod";
import { SCENARIO_IDS, type ScenarioId } from "../data/schema";

export const MAX_SUBMISSION_BYTES = 256 * 1024;
export const MAX_LABEL_CHARS = 120;
export const DEFAULT_GRADER_URL = "http://127.0.0.1:8787";
export const START_GRADER_COMMAND = "uv run python -m engine.cli serve";
export const HEALTH_TIMEOUT_MS = 3_000;
export const STARTER_TIMEOUT_MS = 10_000;
export const GRADE_TIMEOUT_MS = 65_000;
export const MAX_STARTER_ARCHIVE_BYTES = 2 * 1024 * 1024;

const SubmissionKindSchema = z.enum(["spec", "fix"]);
export type SubmissionKind = z.infer<typeof SubmissionKindSchema>;

const GraderScenarioSlugSchema = z.enum(["pr01", "pr02", "pr03"]);
export type GraderScenarioSlug = z.infer<typeof GraderScenarioSlugSchema>;

const SCENARIO_TO_SLUG: Readonly<Record<ScenarioId, GraderScenarioSlug>> = {
  "PR-01": "pr01",
  "PR-02": "pr02",
  "PR-03": "pr03",
};

export function toGraderScenarioSlug(scenarioId: ScenarioId): GraderScenarioSlug {
  return SCENARIO_TO_SLUG[scenarioId];
}

export function normalizeGraderScenarioSlug(raw: string): GraderScenarioSlug | null {
  const compact = raw
    .trim()
    .toLowerCase()
    .replace(/^pr-?(0[1-3])$/, "pr$1");
  const parsed = GraderScenarioSlugSchema.safeParse(compact);
  return parsed.success ? parsed.data : null;
}

const utf8Encoder = new TextEncoder();

export function utf8ByteLength(value: string): number {
  return utf8Encoder.encode(value).byteLength;
}

function codePointLength(value: string): number {
  return Array.from(value).length;
}

function nonWhitespaceLength(value: string): number {
  return Array.from(value.replace(/\s+/g, "")).length;
}

export const SubmissionInputSchema = z.strictObject({
  scenarioId: z.enum(SCENARIO_IDS),
  kind: SubmissionKindSchema,
  label: z
    .string()
    .refine((value) => value.trim().length > 0, "Enter a short label for this submission.")
    .refine((value) => codePointLength(value) <= MAX_LABEL_CHARS, "Keep the label at or under 120 characters.")
    .refine((value) => !value.includes("\0"), "Label must not contain NUL bytes."),
  content: z
    .string()
    .refine((value) => !value.includes("\0"), "Submission must not contain NUL bytes.")
    .refine((value) => nonWhitespaceLength(value) >= 20, "Enter at least 20 non-whitespace characters of Python code.")
    .refine(
      (value) => utf8ByteLength(value) <= MAX_SUBMISSION_BYTES,
      "Submission exceeds the 256 KiB UTF-8 byte limit.",
    ),
});

export type SubmissionInput = z.infer<typeof SubmissionInputSchema>;

const GraderHealthOnlinePayloadSchema = z.object({
  ok: z.literal(true),
  runtime: z.string().min(1),
  image: z.string().min(1),
  image_digest: z.string().min(1).optional(),
  scenarios: z.array(z.string()),
});

const GraderErrorPayloadSchema = z.object({
  ok: z.literal(false).optional(),
  error: z.string().min(1),
  runtime: z.string().min(1).optional(),
  image: z.string().min(1).optional(),
  image_missing: z.boolean().optional(),
});

export type GraderHealthResult =
  | {
      readonly online: true;
      readonly runtime: string;
      readonly image: string;
      readonly imageDigest?: string;
      readonly scenarios: readonly string[];
    }
  | {
      readonly online: false;
      readonly imageMissing?: boolean;
      readonly runtime?: string;
      readonly image?: string;
      readonly error: string;
      readonly startCommand: typeof START_GRADER_COMMAND;
    };

const SpecGradeReportSchema = z.object({
  kind: z.literal("spec"),
  scenario: GraderScenarioSlugSchema,
  defects_caught: z.number().int().nonnegative(),
  defects_total: z.number().int().nonnegative(),
  valid_accepted: z.number().int().nonnegative(),
  valid_total: z.number().int().nonnegative(),
  false_approvals: z.array(z.string()),
  false_rejections: z.array(z.string()),
  consistent: z.boolean().optional(),
});

export type SpecGradeReport = z.infer<typeof SpecGradeReportSchema>;

const FixTelemetryValueSchema = z.union([z.number(), z.boolean(), z.string(), z.null()]);
export type FixTelemetryValue = z.infer<typeof FixTelemetryValueSchema>;

const FixScheduleResultSchema = z.object({
  schedule: z.string(),
  passed: z.boolean(),
  invariants: z.record(z.string(), z.boolean()).optional(),
  telemetry: z.record(z.string(), FixTelemetryValueSchema).optional(),
});

export type FixScheduleResult = z.infer<typeof FixScheduleResultSchema>;

const FixGradeReportSchema = z.object({
  kind: z.literal("fix"),
  scenario: GraderScenarioSlugSchema,
  implementation: z.string().optional(),
  schedules: z.array(FixScheduleResultSchema),
});

export type FixGradeReport = z.infer<typeof FixGradeReportSchema>;

const ContainerGradeReportSchema = z.discriminatedUnion("kind", [SpecGradeReportSchema, FixGradeReportSchema]);
export type ContainerGradeReport = z.infer<typeof ContainerGradeReportSchema>;

const RawContainerGradePayloadSchema = z.object({
  scenario: GraderScenarioSlugSchema,
  submission_kind: SubmissionKindSchema,
  submission_id: z.string().min(1).optional(),
  container_name: z.string().min(1).optional(),
  runtime: z.string(),
  image: z.string(),
  ok: z.boolean(),
  passed: z.boolean(),
  timed_out: z.boolean(),
  wall_time_ms: z.number().finite().nonnegative(),
  report: z.unknown().optional(),
  error: z.string().nullable().optional(),
  stderr_tail: z.string().optional(),
  stderr_truncated: z.boolean().optional(),
});

export interface ContainerGradeResponse {
  readonly online: boolean;
  readonly ok: boolean;
  readonly passed: boolean;
  readonly timedOut: boolean;
  readonly submissionId?: string;
  readonly containerName?: string;
  readonly runtime: string | null;
  readonly image: string | null;
  readonly wallTimeMs: number | null;
  readonly scenario: GraderScenarioSlug;
  readonly submissionKind: SubmissionKind;
  readonly report: ContainerGradeReport | null;
  readonly error: string | null;
  readonly stderrTail: string;
  readonly stderrTruncated: boolean;
}

export type FetchLike = (input: string, init?: RequestInit) => Promise<Response>;

function normalizeBaseUrl(baseUrl: string): string {
  return baseUrl.trim().replace(/\/+$/, "");
}

function isAbortError(error: unknown): boolean {
  return error instanceof Error && (error.name === "AbortError" || error.name === "TimeoutError");
}

function formatUnreachableMessage(baseUrl: string, error: unknown): string {
  if (isAbortError(error)) {
    return `Timed out contacting local grader API at ${baseUrl}. Start it with: ${START_GRADER_COMMAND}`;
  }
  const detail = error instanceof Error && error.message.trim().length > 0 ? ` (${error.message.trim()})` : "";
  return `Could not reach local grader API at ${baseUrl}${detail}. Start it with: ${START_GRADER_COMMAND}`;
}

async function fetchBodyWithTimeout<T>(
  url: string,
  init: RequestInit,
  timeoutMs: number,
  fetchImpl: FetchLike,
  readBody: (response: Response) => Promise<T>,
): Promise<{ readonly response: Response; readonly body: T }> {
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const aborted = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => {
      controller.abort();
      const abortErr = new Error(`Request timed out after ${timeoutMs}ms.`);
      abortErr.name = "AbortError";
      reject(abortErr);
    }, timeoutMs);
  });
  try {
    const work = (async () => {
      const response = await fetchImpl(url, { ...init, signal: controller.signal });
      const body = await readBody(response);
      return { response, body };
    })();
    void work.catch(() => undefined);
    return await Promise.race([work, aborted]);
  } finally {
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }
}

function parseJsonTextSafely(text: string): unknown {
  if (text.trim().length === 0) {
    return null;
  }
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return null;
  }
}

function extractApiError(payload: unknown, fallback: string): string {
  const parsed = GraderErrorPayloadSchema.safeParse(payload);
  return parsed.success ? parsed.data.error : fallback;
}

function offlineGradeResponse(
  scenario: GraderScenarioSlug,
  submissionKind: SubmissionKind,
  error: string,
  timedOut = false,
): ContainerGradeResponse {
  return {
    online: false,
    ok: false,
    passed: false,
    timedOut,
    runtime: null,
    image: null,
    wallTimeMs: null,
    scenario,
    submissionKind,
    report: null,
    error,
    stderrTail: "",
    stderrTruncated: false,
  };
}

export async function fetchGraderHealth(
  baseUrl: string,
  fetchImpl: FetchLike = (input, init) => globalThis.fetch(input, init),
): Promise<GraderHealthResult> {
  const origin = normalizeBaseUrl(baseUrl);
  let response: Response;
  let payload: unknown;
  try {
    const result = await fetchBodyWithTimeout(
      `${origin}/api/health`,
      { method: "GET" },
      HEALTH_TIMEOUT_MS,
      fetchImpl,
      async (res) => parseJsonTextSafely(await res.text()),
    );
    response = result.response;
    payload = result.body;
  } catch (error) {
    return {
      online: false,
      error: formatUnreachableMessage(origin, error),
      startCommand: START_GRADER_COMMAND,
    };
  }

  if (!response.ok) {
    const errParsed = GraderErrorPayloadSchema.safeParse(payload);
    if (errParsed.success && errParsed.data.image_missing === true) {
      return {
        online: false,
        imageMissing: true,
        ...(errParsed.data.runtime !== undefined ? { runtime: errParsed.data.runtime } : {}),
        ...(errParsed.data.image !== undefined ? { image: errParsed.data.image } : {}),
        error: errParsed.data.error,
        startCommand: START_GRADER_COMMAND,
      };
    }
    return {
      online: false,
      error: extractApiError(payload, `Grader health check returned HTTP ${response.status}.`),
      startCommand: START_GRADER_COMMAND,
    };
  }

  const parsed = GraderHealthOnlinePayloadSchema.safeParse(payload);
  if (!parsed.success) {
    return {
      online: false,
      error: "Grader health endpoint returned an unexpected payload.",
      startCommand: START_GRADER_COMMAND,
    };
  }

  return {
    online: true,
    runtime: parsed.data.runtime,
    image: parsed.data.image,
    ...(parsed.data.image_digest !== undefined ? { imageDigest: parsed.data.image_digest } : {}),
    scenarios: parsed.data.scenarios,
  };
}

export async function submitToGraderApi(
  baseUrl: string,
  input: SubmissionInput,
  fetchImpl: FetchLike = (reqUrl, init) => globalThis.fetch(reqUrl, init),
): Promise<ContainerGradeResponse> {
  const origin = normalizeBaseUrl(baseUrl);
  const scenario = toGraderScenarioSlug(input.scenarioId);
  const body = JSON.stringify({
    scenario,
    kind: input.kind,
    source: input.content,
    label: input.label,
  });

  let response: Response;
  let payload: unknown;
  try {
    const result = await fetchBodyWithTimeout(
      `${origin}/api/grade`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body,
      },
      GRADE_TIMEOUT_MS,
      fetchImpl,
      async (res) => parseJsonTextSafely(await res.text()),
    );
    response = result.response;
    payload = result.body;
  } catch (error) {
    const timedOut = isAbortError(error);
    const message = timedOut
      ? `Container grader request exceeded ${Math.round(GRADE_TIMEOUT_MS / 1000)}s timeout at ${origin}.`
      : formatUnreachableMessage(origin, error);
    return offlineGradeResponse(scenario, input.kind, message, timedOut);
  }

  if (!response.ok) {
    return {
      online: true,
      ok: false,
      passed: false,
      timedOut: false,
      runtime: null,
      image: null,
      wallTimeMs: null,
      scenario,
      submissionKind: input.kind,
      report: null,
      error: extractApiError(payload, `Grader API returned HTTP ${response.status}.`),
      stderrTail: "",
      stderrTruncated: false,
    };
  }

  const parsed = RawContainerGradePayloadSchema.safeParse(payload);
  if (!parsed.success) {
    return {
      online: true,
      ok: false,
      passed: false,
      timedOut: false,
      runtime: null,
      image: null,
      wallTimeMs: null,
      scenario,
      submissionKind: input.kind,
      report: null,
      error: "Grader API returned an unexpected verdict payload.",
      stderrTail: "",
      stderrTruncated: false,
    };
  }

  const raw = parsed.data;
  const parsedReport = ContainerGradeReportSchema.safeParse(raw.report);
  const report = parsedReport.success ? parsedReport.data : null;
  const identityFields = {
    ...(raw.submission_id !== undefined ? { submissionId: raw.submission_id } : {}),
    ...(raw.container_name !== undefined ? { containerName: raw.container_name } : {}),
  };

  if (
    raw.ok &&
    (report === null ||
      raw.scenario !== scenario ||
      report.scenario !== scenario ||
      raw.submission_kind !== input.kind ||
      report.kind !== input.kind)
  ) {
    return {
      online: true,
      ok: false,
      passed: false,
      timedOut: false,
      ...identityFields,
      runtime: raw.runtime,
      image: raw.image,
      wallTimeMs: raw.wall_time_ms,
      scenario,
      submissionKind: input.kind,
      report: null,
      error: "Invalid grader response payload.",
      stderrTail: raw.stderr_tail ?? "",
      stderrTruncated: raw.stderr_truncated ?? false,
    };
  }

  return {
    online: true,
    ok: raw.ok,
    passed: raw.ok && raw.passed,
    timedOut: raw.timed_out,
    ...identityFields,
    runtime: raw.runtime,
    image: raw.image,
    wallTimeMs: raw.wall_time_ms,
    scenario: raw.scenario,
    submissionKind: raw.submission_kind,
    report,
    error: raw.error ?? null,
    stderrTail: raw.stderr_tail ?? "",
    stderrTruncated: raw.stderr_truncated ?? false,
  };
}
