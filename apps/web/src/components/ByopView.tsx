import { useServerFn } from "@tanstack/react-start";
import {
  useCallback,
  useEffect,
  useId,
  useRef,
  useState,
  type ChangeEvent,
  type FormEvent,
  type MouseEvent,
} from "react";
import type { ScenarioFixture, ScenarioId } from "../data/schema";
import {
  buildPublicProbesExport,
  getAppStarterDownloadPath,
  getCliWorkflowCommand,
  getStarterDownloadFilename,
  getStarterFileName,
  triggerBlobDownload,
  type LocalAgentTool,
} from "../lib/bundle";
import { pluralize } from "../lib/grading";
import {
  DEFAULT_GRADER_URL,
  MAX_LABEL_CHARS,
  MAX_SUBMISSION_BYTES,
  START_GRADER_COMMAND,
  toGraderScenarioSlug,
  SubmissionInputSchema,
  utf8ByteLength,
  type ContainerGradeResponse,
  type FixScheduleResult,
  type FixTelemetryValue,
  type GraderScenarioSlug,
  type SubmissionKind,
} from "../lib/submission";
import { checkGraderHealthFn, gradeSubmissionFn, type GraderHealthSnapshot } from "../server/grade-submission";
import { CopyButton } from "./CopyButton";

export type ByopErrorFocusTarget = "label" | "content" | null;

export interface ByopFieldErrors {
  readonly label?: string;
  readonly content?: string;
  readonly form?: string;
}

interface Draft {
  readonly label: string;
  readonly content: string;
}

export interface ByopScenarioState extends Draft {
  readonly agentTool: LocalAgentTool;
  readonly kind: SubmissionKind;
  readonly alternateDraft: Draft;
  readonly draftRevision: number;
  readonly inFlightRequestId: number | null;
  readonly report: (ContainerGradeResponse & { readonly draft: Draft }) | null;
  readonly fieldErrors: ByopFieldErrors;
  readonly errorFocusTarget: ByopErrorFocusTarget;
  readonly errorFocusTick: number;
}

interface ByopViewProps {
  readonly scenario: ScenarioFixture;
  readonly state: ByopScenarioState;
  readonly allocateRequestId: () => number;
  readonly onUpdateStateForScenario: (
    targetScenarioId: ScenarioId,
    updater: (prev: ByopScenarioState) => ByopScenarioState,
  ) => void;
}

const AGENT_TOOLS: readonly { readonly id: LocalAgentTool; readonly label: string }[] = [
  { id: "claude", label: "Claude Code" },
  { id: "codex", label: "Codex" },
  { id: "cursor", label: "Cursor" },
];

const strictUtf8Decoder = new TextDecoder("utf-8", { fatal: true });

interface FixMetricColumnDef {
  readonly label: string;
  readonly format: (telemetry: Readonly<Record<string, FixTelemetryValue>>) => string;
}

function asNumber(value: FixTelemetryValue | undefined): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function fmtInt(value: FixTelemetryValue | undefined): string {
  const num = asNumber(value);
  return num === null ? "n/a" : Math.round(num).toString();
}

function fmtMs(value: FixTelemetryValue | undefined): string {
  const num = asNumber(value);
  return num === null ? "n/a" : `${num.toFixed(1)} ms`;
}

function fmtMsOrElapsed(primary: FixTelemetryValue | undefined, elapsed: FixTelemetryValue | undefined): string {
  const num = asNumber(primary);
  if (num !== null) {
    return `${num.toFixed(1)} ms`;
  }
  const total = asNumber(elapsed);
  return total !== null ? `tot ${total.toFixed(1)} ms` : "n/a";
}

function fmtTokPerSec(value: FixTelemetryValue | undefined): string {
  const num = asNumber(value);
  return num === null ? "n/a" : `${Math.round(num)} tok/s`;
}

function fmtRatio(used: FixTelemetryValue | undefined, total: FixTelemetryValue | undefined): string {
  const a = asNumber(used);
  const b = asNumber(total);
  if (a === null || b === null) {
    return "n/a";
  }
  return `${Math.round(a)}/${Math.round(b)}`;
}

function fmtKibRatio(used: FixTelemetryValue | undefined, max: FixTelemetryValue | undefined): string {
  const a = asNumber(used);
  const b = asNumber(max);
  if (a === null || b === null) {
    return "n/a";
  }
  return `${(a / 1024).toFixed(0)}/${(b / 1024).toFixed(0)} KiB`;
}

function getFixMetricColumns(slug: GraderScenarioSlug): readonly FixMetricColumnDef[] {
  switch (slug) {
    case "pr01":
      return [
        { label: "p99", format: (t) => fmtMsOrElapsed(t["p99_ms"], t["elapsed_ms"]) },
        { label: "Timeouts", format: (t) => fmtInt(t["pool_timeouts"]) },
        { label: "HTTP 5xx", format: (t) => fmtInt(t["http_5xx"]) },
        { label: "Duplicates", format: (t) => fmtInt(t["duplicate_charges"]) },
        { label: "Orphans", format: (t) => fmtInt(t["orphaned_paid_charges"]) },
        { label: "Matched", format: (t) => fmtRatio(t["verified_paid_matches"], t["total_orders"]) },
      ];
    case "pr02":
      return [
        { label: "Short TTFT", format: (t) => fmtMs(t["short_prompt_ttft_p99_ms"]) },
        { label: "TPOT p99", format: (t) => fmtMs(t["tpot_p99_ms"]) },
        { label: "tok/s", format: (t) => fmtTokPerSec(t["throughput_tok_s"]) },
        { label: "Peak KV", format: (t) => fmtRatio(t["peak_kv_blocks_used"], t["kv_blocks_capacity"]) },
        { label: "OOM", format: (t) => fmtInt(t["kv_oom_errors"]) },
        { label: "Leaked", format: (t) => fmtInt(t["leaked_kv_blocks_after_drain"]) },
        { label: "Corrupt", format: (t) => fmtInt(t["corrupted_or_truncated_outputs"]) },
        { label: "Deadlock", format: (t) => fmtInt(t["deadlocked_requests"]) },
      ];
    case "pr03":
      return [
        { label: "Elapsed", format: (t) => fmtMs(t["fanout_elapsed_ms"]) },
        {
          label: "Origin amp",
          format: (t) => {
            const val = asNumber(t["origin_egress_amplification"]);
            return val === null ? "n/a" : `${val.toFixed(2)}x`;
          },
        },
        { label: "Peak RAM", format: (t) => fmtKibRatio(t["peak_node_mem_bytes"], t["max_mem_bytes"]) },
        { label: "Peak FDs", format: (t) => fmtRatio(t["peak_open_fds"], t["max_open_fds"]) },
        { label: "Leaked FDs", format: (t) => fmtInt(t["leaked_fds"]) },
        { label: "Corrupt", format: (t) => fmtInt(t["corrupted_nodes"]) },
        { label: "Deadlock", format: (t) => fmtInt(t["deadlocked_nodes"]) },
      ];
    default: {
      const unreachable: never = slug;
      throw new Error(`Unsupported scenario slug: ${String(unreachable)}`);
    }
  }
}

function getFailedInvariantNames(row: FixScheduleResult): readonly string[] {
  if (row.invariants === undefined) {
    return [];
  }
  return Object.entries(row.invariants)
    .filter(([, ok]) => !ok)
    .map(([name]) => name);
}

function shortImageName(image: string): string {
  return image.replace(/^docker\.io\/library\//, "");
}

function omitFieldErrors(prev: ByopFieldErrors, fields?: readonly ("label" | "content" | "form")[]): ByopFieldErrors {
  if (fields === undefined) {
    return {};
  }
  const next: { label?: string; content?: string; form?: string } = { ...prev };
  for (const field of fields) {
    delete next[field];
  }
  return next;
}

function getVerdictBadge(report: ContainerGradeResponse): { readonly label: string; readonly className: string } {
  if (report.timedOut) {
    return { label: "TIMEOUT", className: "badge badge-warn mono" };
  }
  if (!report.online) {
    return { label: "GRADER OFFLINE", className: "badge badge-fail mono" };
  }
  if (!report.ok) {
    return { label: "ERROR", className: "badge badge-fail mono" };
  }
  if (report.passed) {
    return { label: "PASS", className: "badge badge-ok mono" };
  }
  return { label: "FAIL", className: "badge badge-fail mono" };
}

export function ByopView({ scenario, state, allocateRequestId, onUpdateStateForScenario }: ByopViewProps) {
  const idBase = useId();
  const submitFn = useServerFn(gradeSubmissionFn);
  const checkHealthFn = useServerFn(checkGraderHealthFn);

  const [hydrated, setHydrated] = useState(false);
  const [fileError, setFileError] = useState<string | null>(null);
  const [downloadingStarter, setDownloadingStarter] = useState(false);
  const [starterError, setStarterError] = useState<string | null>(null);
  const [health, setHealth] = useState<GraderHealthSnapshot | null>(null);
  const [checkingHealth, setCheckingHealth] = useState(false);

  const reportHeading = useRef<HTMLHeadingElement>(null);
  const previousReport = useRef(state.report);
  useEffect(() => {
    if (state.report && state.report !== previousReport.current) reportHeading.current?.focus();
    previousReport.current = state.report;
  }, [state.report]);

  const labelInputRef = useRef<HTMLInputElement | null>(null);
  const contentInputRef = useRef<HTMLTextAreaElement | null>(null);
  const errorSummaryRef = useRef<HTMLDivElement | null>(null);
  const mountedRef = useRef(true);
  const latestRevisionRef = useRef(state.draftRevision);
  const fileLoadTokenRef = useRef(0);
  const healthRequestIdRef = useRef(0);
  const handledFocusTickRef = useRef(state.errorFocusTick);

  latestRevisionRef.current = state.draftRevision;

  useEffect(() => {
    const rep = state.report;
    if (rep === null || !rep.online || !rep.ok || rep.runtime === null || rep.runtime.length === 0) {
      return;
    }
    const verifiedRuntime = rep.runtime;
    const verifiedImage = rep.image;
    healthRequestIdRef.current += 1;
    setCheckingHealth(false);
    setHealth((prev) => {
      if (prev?.online) {
        return prev;
      }
      return {
        online: true,
        runtime: verifiedRuntime,
        image: verifiedImage !== null && verifiedImage.length > 0 ? verifiedImage : "unknown",
        scenarios: [rep.scenario],
        graderOrigin: prev?.graderOrigin ?? DEFAULT_GRADER_URL,
      };
    });
  }, [state.report]);

  const refreshHealth = useCallback(async (): Promise<void> => {
    const reqId = healthRequestIdRef.current + 1;
    healthRequestIdRef.current = reqId;
    setCheckingHealth(true);
    try {
      const snapshot = await checkHealthFn();
      if (!mountedRef.current || healthRequestIdRef.current !== reqId) {
        return;
      }
      setHealth(snapshot);
    } catch (error) {
      if (!mountedRef.current || healthRequestIdRef.current !== reqId) {
        return;
      }
      const message = error instanceof Error ? error.message : "Could not check local grader health.";
      setHealth({
        online: false,
        error: message,
        startCommand: START_GRADER_COMMAND,
        graderOrigin: DEFAULT_GRADER_URL,
      });
    } finally {
      if (mountedRef.current && healthRequestIdRef.current === reqId) {
        setCheckingHealth(false);
      }
    }
  }, [checkHealthFn]);

  useEffect(() => {
    mountedRef.current = true;
    setHydrated(true);
    void refreshHealth();
    return () => {
      mountedRef.current = false;
      fileLoadTokenRef.current += 1;
      healthRequestIdRef.current += 1;
    };
  }, [scenario.id, refreshHealth]);

  useEffect(() => {
    if (state.errorFocusTick === 0) {
      handledFocusTickRef.current = 0;
      return;
    }
    if (state.errorFocusTick === handledFocusTickRef.current) {
      return;
    }
    handledFocusTickRef.current = state.errorFocusTick;
    if (state.errorFocusTarget === "label") {
      labelInputRef.current?.focus();
    } else if (state.errorFocusTarget === "content") {
      contentInputRef.current?.focus();
    } else {
      errorSummaryRef.current?.focus();
    }
  }, [state.errorFocusTick, state.errorFocusTarget]);

  const isPending = state.inFlightRequestId !== null;
  const graderOrigin = health?.graderOrigin ?? DEFAULT_GRADER_URL;
  const scenarioSlug = toGraderScenarioSlug(scenario.id);
  const starterFixFile = getStarterFileName(scenario.id);
  const starterDownloadPath = getAppStarterDownloadPath(scenario.id);
  const starterDownloadFilename = getStarterDownloadFilename(scenario.id);
  const cliCommand = getCliWorkflowCommand(scenario.id, state.agentTool, graderOrigin, state.kind);
  const noJsGradeCommand = `uv run python -m engine.cli grade --scenario ${scenarioSlug} --kind spec --file <path>`;
  const isReportStale =
    state.report !== null && (state.report.draft.label !== state.label || state.report.draft.content !== state.content);

  function bumpRevision(
    patch: Partial<Pick<ByopScenarioState, "kind" | "label" | "content" | "alternateDraft">>,
    clearFields?: readonly ("label" | "content" | "form")[],
  ): void {
    fileLoadTokenRef.current += 1;
    onUpdateStateForScenario(scenario.id, (prev) => {
      const nextErrors = omitFieldErrors(prev.fieldErrors, clearFields);
      const hasRemainingErrors =
        nextErrors.label !== undefined || nextErrors.content !== undefined || nextErrors.form !== undefined;
      return {
        ...prev,
        ...patch,
        draftRevision: prev.draftRevision + 1,
        inFlightRequestId: null,
        fieldErrors: nextErrors,
        ...(hasRemainingErrors ? {} : { errorFocusTarget: null, errorFocusTick: 0 }),
      };
    });
  }

  async function handleDownloadStarter(): Promise<void> {
    if (!hydrated || downloadingStarter) return;
    setDownloadingStarter(true);
    setStarterError(null);
    try {
      const response = await fetch(starterDownloadPath, { method: "GET" });
      if (!response.ok) {
        const errText = (await response.text()).trim();
        if (mountedRef.current) {
          setStarterError(errText.length > 0 ? errText : `Starter archive download failed (HTTP ${response.status}).`);
          if (response.status === 503) {
            void refreshHealth();
          }
        }
        return;
      }
      const bytes = new Uint8Array(await response.arrayBuffer());
      triggerBlobDownload(bytes, starterDownloadFilename, "application/gzip");
    } catch (error) {
      if (mountedRef.current) {
        const message = error instanceof Error ? error.message : "Starter archive download failed.";
        setStarterError(message);
      }
    } finally {
      if (mountedRef.current) {
        setDownloadingStarter(false);
      }
    }
  }

  function handleStarterLinkClick(event: MouseEvent<HTMLAnchorElement>): void {
    if (!hydrated) {
      return;
    }
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey || event.button !== 0) {
      return;
    }
    event.preventDefault();
    void handleDownloadStarter();
  }

  function handleDownloadPublicProbes(): void {
    const json = JSON.stringify(buildPublicProbesExport(scenario), null, 2);
    triggerBlobDownload(`${json}\n`, `proofrig-${scenario.id.toLowerCase()}-public-probes.json`, "application/json");
  }

  async function handleFileLoad(event: ChangeEvent<HTMLInputElement>): Promise<void> {
    const inputEl = event.currentTarget;
    const file = inputEl.files?.[0];
    // Reset immediately so cancelled or invalidated reads never leave the file picker stuck.
    inputEl.value = "";
    if (!file) return;

    const loadId = fileLoadTokenRef.current + 1;
    fileLoadTokenRef.current = loadId;
    const startScenarioId = scenario.id;
    const startRevision = latestRevisionRef.current;

    setFileError(null);
    if (file.size > MAX_SUBMISSION_BYTES) {
      setFileError("Selected file exceeds the 256 KiB UTF-8 byte limit.");
      return;
    }

    try {
      const buf = await file.arrayBuffer();
      if (!mountedRef.current || fileLoadTokenRef.current !== loadId || latestRevisionRef.current !== startRevision) {
        return;
      }
      if (buf.byteLength > MAX_SUBMISSION_BYTES) {
        setFileError("Selected file exceeds the 256 KiB UTF-8 byte limit.");
        return;
      }
      let decoded: string;
      try {
        decoded = strictUtf8Decoder.decode(buf);
      } catch {
        setFileError("Selected file is not valid UTF-8 text.");
        return;
      }
      if (decoded.includes("\0")) {
        setFileError("Selected file contains NUL bytes.");
        return;
      }

      onUpdateStateForScenario(startScenarioId, (prev) => {
        if (prev.draftRevision !== startRevision) {
          return prev;
        }
        return {
          ...prev,
          content: decoded,
          label: Array.from(file.name).slice(0, MAX_LABEL_CHARS).join(""),
          draftRevision: prev.draftRevision + 1,
          inFlightRequestId: null,
          fieldErrors: {},
          errorFocusTarget: null,
          errorFocusTick: 0,
        };
      });
    } catch {
      if (!mountedRef.current || fileLoadTokenRef.current !== loadId) {
        return;
      }
      setFileError("Unable to read the selected file.");
    }
  }

  function switchKind(kind: SubmissionKind) {
    setFileError(null);
    bumpRevision({
      ...state.alternateDraft,
      kind,
      alternateDraft: { label: state.label, content: state.content },
    });
  }

  function handleLoadSpecSample(variant: "starter" | "complete"): void {
    if (
      state.content !== scenario.sampleStarterSpecPy &&
      state.content !== scenario.samplePassingSpecPy &&
      state.content.trim() &&
      !window.confirm("Replace your edits with the example?")
    )
      return;
    const slug = toGraderScenarioSlug(scenario.id);
    if (variant === "complete") {
      bumpRevision({
        kind: "spec",
        content: scenario.samplePassingSpecPy,
        label: `${slug}-complete-spec`,
      });
    } else {
      bumpRevision({
        kind: "spec",
        content: scenario.sampleStarterSpecPy,
        label: `${slug}-starter-spec`,
      });
    }
    setFileError(null);
  }

  async function handleSubmit(event: FormEvent<HTMLFormElement>): Promise<void> {
    event.preventDefault();
    if (!hydrated || isPending) return;

    const submittedScenarioId = scenario.id;
    const submittedRevision = state.draftRevision;
    const parsed = SubmissionInputSchema.safeParse({
      scenarioId: submittedScenarioId,
      kind: state.kind,
      label: state.label,
      content: state.content,
    });

    if (!parsed.success) {
      const nextErrors: { label?: string; content?: string; form?: string } = {};
      for (const issue of parsed.error.issues) {
        const field = issue.path[0];
        if (field === "label" && nextErrors.label === undefined) {
          nextErrors.label = issue.message;
        } else if (field === "content" && nextErrors.content === undefined) {
          nextErrors.content = issue.message;
        } else if (nextErrors.form === undefined) {
          nextErrors.form = issue.message;
        }
      }
      const errorFocusTarget: ByopErrorFocusTarget =
        nextErrors.label !== undefined ? "label" : nextErrors.content !== undefined ? "content" : null;
      onUpdateStateForScenario(submittedScenarioId, (prev) =>
        prev.draftRevision !== submittedRevision
          ? prev
          : {
              ...prev,
              inFlightRequestId: null,
              report: null,
              fieldErrors: nextErrors,
              errorFocusTarget,
              errorFocusTick: prev.errorFocusTick + 1,
            },
      );
      return;
    }

    const requestId = allocateRequestId();
    onUpdateStateForScenario(submittedScenarioId, (prev) =>
      prev.draftRevision !== submittedRevision
        ? prev
        : { ...prev, inFlightRequestId: requestId, fieldErrors: {}, errorFocusTarget: null, errorFocusTick: 0 },
    );

    try {
      const result = await submitFn({ data: parsed.data });
      onUpdateStateForScenario(submittedScenarioId, (prev) => {
        if (prev.draftRevision !== submittedRevision || prev.inFlightRequestId !== requestId) {
          return prev;
        }
        return {
          ...prev,
          inFlightRequestId: null,
          report: { ...result, draft: parsed.data },
          fieldErrors: {},
          errorFocusTarget: null,
          errorFocusTick: 0,
        };
      });
      if (mountedRef.current) {
        if (result.online && result.ok && result.runtime !== null && result.runtime.length > 0) {
          const verifiedRuntime = result.runtime;
          const verifiedImage = result.image;
          healthRequestIdRef.current += 1;
          setCheckingHealth(false);
          setHealth((prev) => ({
            online: true,
            runtime: verifiedRuntime,
            image:
              verifiedImage !== null && verifiedImage.length > 0
                ? verifiedImage
                : prev?.online
                  ? prev.image
                  : "unknown",
            scenarios: prev?.online ? prev.scenarios : [result.scenario],
            graderOrigin: prev?.graderOrigin ?? DEFAULT_GRADER_URL,
          }));
        } else if (!result.online || !result.ok) {
          void refreshHealth();
        }
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : "Container grade request failed.";
      onUpdateStateForScenario(submittedScenarioId, (prev) => {
        if (prev.draftRevision !== submittedRevision || prev.inFlightRequestId !== requestId) {
          return prev;
        }
        return {
          ...prev,
          inFlightRequestId: null,
          report: null,
          fieldErrors: { form: message },
          errorFocusTarget: null,
          errorFocusTick: 1 + prev.errorFocusTick,
        };
      });
    }
  }

  const hasErrors =
    state.fieldErrors.label !== undefined ||
    state.fieldErrors.content !== undefined ||
    state.fieldErrors.form !== undefined;
  const contentBytes = utf8ByteLength(state.content);
  const verdictBadge = state.report?.submissionKind === state.kind ? getVerdictBadge(state.report) : null;

  return (
    <div className="byop-stack">
      <div className="spread challenge">
        <div>
          <h1 tabIndex={-1}>Try your own code</h1>
          <p className="intro">
            Write a Python check or fix <code>{starterFixFile}</code>. The local grader runs your file in a container
            with no network access.
          </p>
          <p className="hint">
            Start with the sample here or download the project and its tests. Save your edits locally before reloading
            this page.
          </p>
          <div className="download-actions">
            <a
              href={starterDownloadPath}
              download={starterDownloadFilename}
              className="btn btn-secondary"
              aria-disabled={downloadingStarter ? "true" : undefined}
              onClick={handleStarterLinkClick}
            >
              {downloadingStarter ? "Downloading starter..." : "Starter project (.tar.gz)"}
            </a>
            <button
              type="button"
              className="btn btn-secondary"
              disabled={!hydrated}
              onClick={handleDownloadPublicProbes}
            >
              Evidence (.json)
            </button>
          </div>
          {starterError !== null ? (
            <p role="alert" className="callout callout-fail">
              {starterError}
            </p>
          ) : null}

          <details className="disclosure">
            <summary>Work with a coding agent</summary>
            <p>Run these commands from the ProofRig repository.</p>
            <div className="cli-block-wrap">
              <div className="cli-toolbar">
                <div className="cli-tool-switch" role="group" aria-label="Select local coding agent CLI">
                  {AGENT_TOOLS.map((tool) => {
                    const isActive = state.agentTool === tool.id;
                    return (
                      <button
                        key={tool.id}
                        type="button"
                        className="btn btn-compact cli-tool-btn mono"
                        disabled={!hydrated}
                        aria-pressed={isActive}
                        onClick={() =>
                          onUpdateStateForScenario(scenario.id, (prev) => ({ ...prev, agentTool: tool.id }))
                        }
                      >
                        {isActive ? "✓ " : ""}
                        {tool.label}
                      </button>
                    );
                  })}
                </div>
                <CopyButton
                  text={cliCommand}
                  label="Copy commands"
                  accessibleLabel={`Copy commands for ${state.agentTool}`}
                />
              </div>
              <pre
                className="cli-pre mono"
                role="region"
                aria-label={`CLI workflow commands for ${state.agentTool}`}
                tabIndex={0}
              >
                <code>{cliCommand}</code>
              </pre>
            </div>
          </details>
          <section className="grader-status-panel" aria-labelledby={`${idBase}-status-heading`}>
            <div className="grader-status-row">
              <div className="grader-status-info">
                <h2 id={`${idBase}-status-heading`} className="grader-status-title">
                  Local grader
                </h2>
                {health === null ? (
                  <>
                    <div className="grader-status-meta js-only">
                      <span className="badge badge-neutral mono">CHECKING</span>
                      <span className="muted-sm mono">Checking connection…</span>
                    </div>
                    <noscript>
                      <div className="grader-status-meta">
                        <span className="badge badge-neutral mono">SCRIPTS OFF</span>
                        <span>
                          Enable JavaScript to check the local grader or run submissions here, or grade a local file
                          from the ProofRig repository with <code className="mono">{noJsGradeCommand}</code>.
                        </span>
                      </div>
                    </noscript>
                  </>
                ) : health.online ? (
                  <div className="grader-status-meta">
                    <span className="badge badge-ok mono">ONLINE</span>
                    <span className="mono grader-status-text">
                      {health.runtime} · {shortImageName(health.image)}
                    </span>
                  </div>
                ) : health.imageMissing === true ? (
                  <div className="grader-status-meta">
                    <span className="badge badge-fail mono">IMAGE MISSING</span>
                    {health.runtime !== undefined && health.image !== undefined ? (
                      <span className="mono grader-status-text">
                        {health.runtime} · {shortImageName(health.image)}
                      </span>
                    ) : null}
                    <p className="grader-status-error">{health.error}</p>
                  </div>
                ) : (
                  <div className="grader-status-meta">
                    <span className="badge badge-fail mono">OFFLINE</span>
                    <span>Start the grader from the ProofRig repository, then refresh.</span>
                    <details>
                      <summary>Connection details</summary>
                      <p className="muted-sm">{health.error}</p>
                    </details>
                    <span className="grader-start-cmd">
                      <code className="mono">{health.startCommand}</code>
                      <CopyButton
                        text={health.startCommand}
                        label="Copy command"
                        accessibleLabel="Copy command to start local grader API"
                      />
                    </span>
                  </div>
                )}
              </div>
              <button
                type="button"
                className="btn btn-secondary btn-compact"
                disabled={!hydrated || checkingHealth}
                onClick={() => {
                  void refreshHealth();
                }}
              >
                {checkingHealth ? "Refreshing..." : "Refresh"}
              </button>
            </div>
          </section>
        </div>
        <section aria-labelledby={`${idBase}-submit-heading`}>
          <h2 id={`${idBase}-submit-heading`} className="visually-hidden">
            Test your Python file
          </h2>
          <form
            method="post"
            noValidate
            aria-labelledby={`${idBase}-submit-heading`}
            onSubmit={(event) => {
              void handleSubmit(event);
            }}
            className="submission-form"
          >
            {hasErrors ? (
              <div ref={errorSummaryRef} tabIndex={-1} role="alert" className="callout callout-fail error-summary">
                <span className="badge badge-fail mono">INVALID</span>{" "}
                {state.fieldErrors.form ?? "Check the highlighted fields below and submit again."}
              </div>
            ) : null}

            <fieldset className="radio-fieldset">
              <legend className="field-label">What are you testing?</legend>
              <div className="radio-row">
                <label className="radio-label">
                  <input
                    type="radio"
                    name="submissionKind"
                    value="spec"
                    disabled={!hydrated}
                    checked={state.kind === "spec"}
                    onChange={() => switchKind("spec")}
                  />
                  <span>Checks (spec.py)</span>
                </label>
                <label className="radio-label">
                  <input
                    type="radio"
                    name="submissionKind"
                    value="fix"
                    disabled={!hydrated}
                    checked={state.kind === "fix"}
                    onChange={() => switchKind("fix")}
                  />
                  <span>Service fix ({starterFixFile})</span>
                </label>
              </div>
            </fieldset>

            <div className="field-group">
              <label htmlFor={`${idBase}-label`} className="field-label">
                Submission label
              </label>
              <input
                ref={labelInputRef}
                id={`${idBase}-label`}
                name="label"
                type="text"
                required
                value={state.label}
                autoComplete="off"
                autoCorrect="off"
                autoCapitalize="none"
                spellCheck={false}
                aria-invalid={state.fieldErrors.label !== undefined ? "true" : "false"}
                aria-describedby={state.fieldErrors.label !== undefined ? `${idBase}-label-err` : undefined}
                className="text-input mono"
                onChange={(e) => bumpRevision({ label: e.target.value }, ["label", "form"])}
              />
              {state.fieldErrors.label !== undefined ? (
                <span id={`${idBase}-label-err`} className="field-error">
                  {state.fieldErrors.label}
                </span>
              ) : null}
            </div>

            <div className="field-group">
              <div className="textarea-head">
                <label htmlFor={`${idBase}-content`} className="field-label">
                  {state.kind === "spec" ? "Python checks (spec.py)" : `Python service fix (${starterFixFile})`}
                </label>
                {state.kind === "spec" && (
                  <div className="sample-btn-row">
                    <button
                      type="button"
                      className="btn btn-link btn-compact"
                      disabled={!hydrated}
                      onClick={() => handleLoadSpecSample("starter")}
                    >
                      Load starter
                    </button>
                    <button
                      type="button"
                      className="btn btn-link btn-compact"
                      disabled={!hydrated}
                      onClick={() => handleLoadSpecSample("complete")}
                    >
                      Load passing example
                    </button>
                  </div>
                )}
              </div>
              <textarea
                ref={contentInputRef}
                id={`${idBase}-content`}
                name="content"
                required
                rows={11}
                placeholder={
                  state.kind === "fix" ? `Paste your edited ${starterFixFile} or load the file below.` : undefined
                }
                value={state.content}
                autoCorrect="off"
                autoCapitalize="none"
                spellCheck={false}
                aria-invalid={state.fieldErrors.content !== undefined ? "true" : "false"}
                aria-describedby={
                  state.fieldErrors.content !== undefined
                    ? `${idBase}-content-help ${idBase}-content-err`
                    : `${idBase}-content-help`
                }
                className="code-textarea mono"
                onChange={(e) => bumpRevision({ content: e.target.value }, ["content", "form"])}
              />
              <span id={`${idBase}-content-help`} className="muted-sm mono">
                {contentBytes} / {MAX_SUBMISSION_BYTES} UTF-8 bytes.{" "}
                {state.kind === "spec" ? (
                  <>
                    Define <code>def spec(t)</code> or <code>def check(t)</code>.
                  </>
                ) : (
                  <>
                    Keep the original service class name in <code>{starterFixFile}</code>.
                  </>
                )}
              </span>
              {state.fieldErrors.content !== undefined ? (
                <span id={`${idBase}-content-err`} className="field-error">
                  {state.fieldErrors.content}
                </span>
              ) : null}
            </div>

            <div className="file-load-row">
              <label htmlFor={`${idBase}-file`} className="field-label">
                Or load a Python file (.py)
              </label>
              <input
                id={`${idBase}-file`}
                type="file"
                accept=".py"
                disabled={!hydrated}
                aria-invalid={fileError !== null ? "true" : "false"}
                aria-describedby={fileError !== null ? `${idBase}-file-err` : undefined}
                className="file-input"
                onChange={(event) => {
                  void handleFileLoad(event);
                }}
              />
              {fileError !== null ? (
                <span id={`${idBase}-file-err`} role="alert" aria-live="assertive" className="field-error">
                  {fileError}
                </span>
              ) : null}
            </div>

            <div className="builder-actions">
              <button type="submit" className="btn btn-primary" disabled={!hydrated || isPending}>
                {isPending ? "Grading…" : "Run local grader"}
              </button>
            </div>
            <noscript>
              <p className="muted-sm">
                Enable JavaScript to execute submissions against the local grader API. Draft code is never placed in a
                query string.
              </p>
            </noscript>
          </form>
        </section>
      </div>

      {state.report !== null && verdictBadge !== null ? (
        <section className="panel" aria-labelledby={`${idBase}-report-heading`} role="status" aria-live="polite">
          <div className="panel-head">
            <div>
              <h2 tabIndex={-1} ref={reportHeading} id={`${idBase}-report-heading`} className="panel-title">
                Local grader result
              </h2>
              <p className="panel-subtitle mono">
                {scenario.id} · {state.report.submissionKind === "spec" ? "Python checks" : "Service fix"}
                {state.report.runtime && ` · ${state.report.runtime}`}
                {state.report.image && ` · ${shortImageName(state.report.image)}`}
                {state.report.wallTimeMs !== null && ` · ${state.report.wallTimeMs.toFixed(1)} ms`}
              </p>
              {state.report.submissionId !== undefined || state.report.containerName !== undefined ? (
                <p className="panel-subtitle mono verdict-ids">
                  {state.report.submissionId !== undefined ? (
                    <span>
                      Submission <span className="mixed-id">{state.report.submissionId}</span>
                    </span>
                  ) : null}
                  {state.report.submissionId !== undefined && state.report.containerName !== undefined ? " · " : null}
                  {state.report.containerName !== undefined ? (
                    <span>
                      Container <span className="mixed-id">{state.report.containerName}</span>
                    </span>
                  ) : null}
                </p>
              ) : null}
            </div>
            <div className="panel-meta-row">
              {isReportStale ? <span className="badge badge-warn mono">STALE DRAFT</span> : null}
              <span className={verdictBadge.className}>{verdictBadge.label}</span>
            </div>
          </div>

          {isReportStale ? (
            <p className="callout callout-warn">
              <span className="badge badge-warn mono">STALE</span> You edited the draft after this container run
              finished. Submit again to refresh the verdict.
            </p>
          ) : null}

          {!state.report.online && !state.report.timedOut ? (
            <div className="callout callout-fail verdict-error-box">
              <p className="verdict-error-text">
                The grader did not respond. Start it locally and run the same file again.
              </p>
              {state.report.error && (
                <details>
                  <summary>Connection details</summary>
                  <p>{state.report.error}</p>
                </details>
              )}
              <div className="grader-start-cmd">
                <code className="mono">{START_GRADER_COMMAND}</code>
                <CopyButton
                  text={START_GRADER_COMMAND}
                  label="Copy command"
                  accessibleLabel="Copy command to start local grader API"
                />
              </div>
            </div>
          ) : state.report.error !== null ? (
            <p className="callout callout-fail verdict-error-text">{state.report.error}</p>
          ) : null}

          {state.report.report?.kind === "spec" ? (
            <>
              <div
                className={`grade-summary-bar tray verdict-summary${state.report.report.consistent !== undefined ? " has-consistency" : ""}`}
              >
                <div className="grade-stat">
                  <span className="reading-label">Defects caught</span>
                  <span className="grade-num mono">
                    {state.report.report.defects_caught}/{state.report.report.defects_total}
                  </span>
                </div>
                <div className="grade-stat">
                  <span className="reading-label">Valid accepted</span>
                  <span className="grade-num mono">
                    {state.report.report.valid_accepted}/{state.report.report.valid_total}
                  </span>
                </div>
                <div className="grade-stat">
                  <span className="reading-label">
                    {pluralize(state.report.report.false_approvals.length, "False approval", "False approvals")}
                  </span>
                  <span
                    className={`grade-num mono ${state.report.report.false_approvals.length > 0 ? "text-fail" : ""}`}
                  >
                    {state.report.report.false_approvals.length}
                  </span>
                </div>
                <div className="grade-stat">
                  <span className="reading-label">
                    {pluralize(state.report.report.false_rejections.length, "False rejection", "False rejections")}
                  </span>
                  <span
                    className={`grade-num mono ${state.report.report.false_rejections.length > 0 ? "text-fail" : ""}`}
                  >
                    {state.report.report.false_rejections.length}
                  </span>
                </div>
                {state.report.report.consistent !== undefined ? (
                  <div className="grade-stat">
                    <span className="reading-label">Consistent</span>
                    <span className={`grade-num mono ${state.report.report.consistent ? "" : "text-fail"}`}>
                      {state.report.report.consistent ? "Yes" : "No"}
                    </span>
                  </div>
                ) : null}
              </div>

              {state.report.report.consistent === false ? (
                <p className="callout callout-fail">
                  <span className="badge badge-fail mono">NONDETERMINISTIC</span> This spec returned different verdicts
                  for identical telemetry inputs across repeated calls. Make <code>spec(t)</code> a pure function of{" "}
                  <code>t</code>.
                </p>
              ) : null}

              <div className="report-grid verdict-lists">
                <div>
                  <h3 className="arch-subhead">False approvals ({state.report.report.false_approvals.length})</h3>
                  {state.report.report.false_approvals.length === 0 ? (
                    <p className="muted-sm">None. Every defective mutant was rejected.</p>
                  ) : (
                    <ul className="signal-list mono">
                      {state.report.report.false_approvals.map((name) => (
                        <li key={name}>
                          <span className="badge badge-fail mono">MISS</span> {name}
                        </li>
                      ))}
                    </ul>
                  )}
                </div>
                <div>
                  <h3 className="arch-subhead">False rejections ({state.report.report.false_rejections.length})</h3>
                  {state.report.report.false_rejections.length === 0 ? (
                    <p className="muted-sm">None. Every valid implementation passed.</p>
                  ) : (
                    <ul className="signal-list mono">
                      {state.report.report.false_rejections.map((name) => (
                        <li key={name}>
                          <span className="badge badge-warn mono">REJECT</span> {name}
                        </li>
                      ))}
                    </ul>
                  )}
                </div>
              </div>
            </>
          ) : null}

          {state.report.report?.kind === "fix" ? (
            <div className="verdict-fix-section">
              {state.report.report.implementation !== undefined ? (
                <p className="byop-prose mono">Implementation: {state.report.report.implementation}</p>
              ) : null}
              <div className="table-wrapper">
                <table className="data-table matrix-table">
                  <thead>
                    <tr>
                      <th scope="col">Schedule</th>
                      <th scope="col">Result</th>
                      {getFixMetricColumns(state.report.scenario).map((col) => (
                        <th key={col.label} scope="col" className="num-col">
                          {col.label}
                        </th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {state.report.report.schedules.map((sched) => {
                      const metricCols = getFixMetricColumns(state.report?.scenario ?? "pr01");
                      const failedChecks = getFailedInvariantNames(sched);
                      const telemetry = sched.telemetry ?? {};
                      return (
                        <tr key={sched.schedule} className={sched.passed ? undefined : "row-exception"}>
                          <th scope="row" className="sched-cell mono">
                            <span>{sched.schedule}</span>
                            {failedChecks.length > 0 ? (
                              <div className="muted-sm">Failed: {failedChecks.join(", ")}</div>
                            ) : null}
                          </th>
                          <td data-label="Result">
                            <span className={sched.passed ? "badge badge-ok mono" : "badge badge-fail mono"}>
                              {sched.passed ? "PASS" : "FAIL"}
                            </span>
                          </td>
                          {metricCols.map((col) => (
                            <td key={col.label} data-label={col.label} className="num-col mono">
                              {col.format(telemetry)}
                            </td>
                          ))}
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            </div>
          ) : null}

          {state.report.stderrTail.length > 0 ? (
            <details className="stderr-details">
              <summary className="stderr-summary mono">
                stderr_tail{state.report.stderrTruncated ? " (truncated)" : ""}
              </summary>
              <pre className="cli-pre mono" role="region" aria-label="Container stderr output" tabIndex={0}>
                <code>{state.report.stderrTail}</code>
              </pre>
            </details>
          ) : null}
        </section>
      ) : null}
    </div>
  );
}
