import { useServerFn } from "@tanstack/react-start";
import { useEffect, useId, useRef, useState, type ChangeEvent, type FormEvent } from "react";
import type { ScenarioFixture, ScenarioId } from "../data/schema";
import {
  buildPublicProbesExport,
  buildStarterTar,
  getCliWorkflowCommand,
  triggerBlobDownload,
  type LocalAgentTool,
} from "../lib/bundle";
import { pluralize } from "../lib/grading";
import {
  MAX_SUBMISSION_BYTES,
  SubmissionInputSchema,
  utf8ByteLength,
  type SubmissionKind,
  type SubmissionPreviewCompleted,
} from "../lib/submission";
import { gradeSubmissionFn } from "../server/grade-submission";
import { CopyButton } from "./CopyButton";

export type ByopErrorFocusTarget = "label" | "content" | null;

export interface ByopFieldErrors {
  readonly label?: string;
  readonly content?: string;
  readonly form?: string;
}

export interface ByopScenarioState {
  readonly agentTool: LocalAgentTool;
  readonly kind: SubmissionKind;
  readonly label: string;
  readonly content: string;
  readonly draftRevision: number;
  readonly inFlightRequestId: number | null;
  readonly report: SubmissionPreviewCompleted | null;
  readonly reportRevision: number | null;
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

export function ByopView({ scenario, state, allocateRequestId, onUpdateStateForScenario }: ByopViewProps) {
  const idBase = useId();
  const submitFn = useServerFn(gradeSubmissionFn);

  const [hydrated, setHydrated] = useState(false);
  const [fileError, setFileError] = useState<string | null>(null);

  const labelInputRef = useRef<HTMLInputElement | null>(null);
  const contentInputRef = useRef<HTMLTextAreaElement | null>(null);
  const errorSummaryRef = useRef<HTMLDivElement | null>(null);
  const mountedRef = useRef(true);
  const latestRevisionRef = useRef(state.draftRevision);
  const fileLoadTokenRef = useRef(0);
  const handledFocusTickRef = useRef(state.errorFocusTick);

  latestRevisionRef.current = state.draftRevision;

  useEffect(() => {
    mountedRef.current = true;
    setHydrated(true);
    const activeScenarioId = scenario.id;
    return () => {
      mountedRef.current = false;
      fileLoadTokenRef.current += 1;
      onUpdateStateForScenario(activeScenarioId, (prev) =>
        prev.inFlightRequestId === null ? prev : { ...prev, inFlightRequestId: null },
      );
    };
  }, [scenario.id, onUpdateStateForScenario]);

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
  const cliCommand = getCliWorkflowCommand(scenario.id, state.agentTool);
  const isReportStale =
    state.report !== null && (state.reportRevision === null || state.reportRevision !== state.draftRevision);

  function bumpRevision(
    patch: Partial<Pick<ByopScenarioState, "kind" | "label" | "content">>,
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

  function handleDownloadTar(): void {
    const bytes = buildStarterTar(scenario);
    triggerBlobDownload(bytes, `proofrig-${scenario.id.toLowerCase()}-authoring-pack.tar`, "application/x-tar");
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
      setFileError("Selected file exceeds the 64 KB UTF-8 byte limit.");
      return;
    }

    try {
      const buf = await file.arrayBuffer();
      if (!mountedRef.current || fileLoadTokenRef.current !== loadId || latestRevisionRef.current !== startRevision) {
        return;
      }
      if (buf.byteLength > MAX_SUBMISSION_BYTES) {
        setFileError("Selected file exceeds the 64 KB UTF-8 byte limit.");
        return;
      }
      let decoded: string;
      try {
        decoded = strictUtf8Decoder.decode(buf);
      } catch {
        setFileError("Selected file is not valid UTF-8 text.");
        return;
      }

      onUpdateStateForScenario(startScenarioId, (prev) => {
        if (prev.draftRevision !== startRevision) {
          return prev;
        }
        return {
          ...prev,
          content: decoded,
          label: file.name.slice(0, 80),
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

  function handleLoadSample(nextKind: SubmissionKind, variant: "starter" | "passing"): void {
    if (nextKind === "patch_diff") {
      bumpRevision({
        kind: nextKind,
        content: scenario.samplePatchDiff,
        label: `${scenario.code.toLowerCase()}-sample-patch`,
      });
    } else if (variant === "passing") {
      bumpRevision({
        kind: nextKind,
        content: scenario.samplePassingSpecPy,
        label: `${scenario.code.toLowerCase()}-complete-spec`,
      });
    } else {
      bumpRevision({
        kind: nextKind,
        content: scenario.sampleStarterSpecPy,
        label: `${scenario.code.toLowerCase()}-starter-spec`,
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
              reportRevision: null,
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
      if (result.status === "validation_error") {
        const errorFocusTarget: ByopErrorFocusTarget =
          result.fieldErrors.label !== undefined
            ? "label"
            : result.fieldErrors.content !== undefined
              ? "content"
              : null;
        onUpdateStateForScenario(submittedScenarioId, (prev) => {
          if (prev.draftRevision !== submittedRevision || prev.inFlightRequestId !== requestId) {
            return prev;
          }
          return {
            ...prev,
            inFlightRequestId: null,
            report: null,
            reportRevision: null,
            fieldErrors: {
              ...(result.fieldErrors.label !== undefined ? { label: result.fieldErrors.label } : {}),
              ...(result.fieldErrors.content !== undefined ? { content: result.fieldErrors.content } : {}),
              form: result.errors[0] ?? "Submission failed format validation.",
            },
            errorFocusTarget,
            errorFocusTick: prev.errorFocusTick + 1,
          };
        });
        return;
      }

      onUpdateStateForScenario(submittedScenarioId, (prev) => {
        if (prev.draftRevision !== submittedRevision || prev.inFlightRequestId !== requestId) {
          return prev;
        }
        return {
          ...prev,
          inFlightRequestId: null,
          report: result,
          reportRevision: submittedRevision,
          fieldErrors: {},
          errorFocusTarget: null,
          errorFocusTick: 0,
        };
      });
    } catch (error) {
      const message = error instanceof Error ? error.message : "Preview check request failed.";
      onUpdateStateForScenario(submittedScenarioId, (prev) => {
        if (prev.draftRevision !== submittedRevision || prev.inFlightRequestId !== requestId) {
          return prev;
        }
        return {
          ...prev,
          inFlightRequestId: null,
          report: null,
          reportRevision: null,
          fieldErrors: { form: message },
          errorFocusTarget: null,
          errorFocusTick: prev.errorFocusTick + 1,
        };
      });
    }
  }

  const hasErrors =
    state.fieldErrors.label !== undefined ||
    state.fieldErrors.content !== undefined ||
    state.fieldErrors.form !== undefined;
  const contentBytes = utf8ByteLength(state.content);

  return (
    <div className="byop-stack">
      <div className="byop-top-grid">
        <section className="panel" aria-labelledby={`${idBase}-starter-heading`}>
          <div className="panel-head">
            <div>
              <h2 id={`${idBase}-starter-heading`} className="panel-title">
                Offline authoring pack
              </h2>
              <p className="panel-subtitle">
                Work locally with your own coding agent. Zero browser API keys are collected or stored.
              </p>
            </div>
            <span className="badge badge-neutral mono">{scenario.code}</span>
          </div>

          <p className="byop-prose">
            Download an offline spec and diff pack containing <code>README.md</code>, <code>pr_buggy.diff</code>,{" "}
            <code>spec.py</code>, and <code>public_probes.json</code>. Hidden mutant classifications are excluded.
          </p>

          <div className="download-actions">
            <button type="button" className="btn btn-primary" onClick={handleDownloadTar}>
              Download authoring pack (.tar)
            </button>
            <button type="button" className="btn btn-secondary" onClick={handleDownloadPublicProbes}>
              Download public probes (.json)
            </button>
          </div>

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
                      aria-pressed={isActive}
                      onClick={() => onUpdateStateForScenario(scenario.id, (prev) => ({ ...prev, agentTool: tool.id }))}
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
                accessibleLabel={`Copy ${state.agentTool} commands`}
              />
            </div>
            <pre className="cli-pre mono" tabIndex={0}>
              <code>{cliCommand}</code>
            </pre>
          </div>
        </section>

        <section className="panel" aria-labelledby={`${idBase}-submit-heading`}>
          <div className="panel-head">
            <div>
              <h2 id={`${idBase}-submit-heading`} className="panel-title">
                Static signal preview
              </h2>
              <p className="panel-subtitle">Checks text patterns against recorded {scenario.code} results.</p>
            </div>
            <span className="badge badge-warn mono">NOT EXECUTED</span>
          </div>

          <p className="callout callout-neutral byop-mode-note">
            This preview checks your text for invariant patterns and compares them with recorded results. It does not
            execute your code.
          </p>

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
              <legend className="field-label">Submission kind</legend>
              <div className="radio-row">
                <label className="radio-label">
                  <input
                    type="radio"
                    name="submissionKind"
                    value="spec_py"
                    checked={state.kind === "spec_py"}
                    onChange={() => bumpRevision({ kind: "spec_py" }, ["content", "form"])}
                  />
                  <span>Invariant spec (spec.py)</span>
                </label>
                <label className="radio-label">
                  <input
                    type="radio"
                    name="submissionKind"
                    value="patch_diff"
                    checked={state.kind === "patch_diff"}
                    onChange={() => bumpRevision({ kind: "patch_diff" }, ["content", "form"])}
                  />
                  <span>Fix patch (unified diff)</span>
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
                  {state.kind === "spec_py" ? "Python invariant spec" : "Unified diff patch"}
                </label>
                <div className="sample-btn-row">
                  <button
                    type="button"
                    className="btn btn-link btn-compact"
                    onClick={() => handleLoadSample("spec_py", "starter")}
                  >
                    Load starter
                  </button>
                  <button
                    type="button"
                    className="btn btn-link btn-compact"
                    onClick={() => handleLoadSample("spec_py", "passing")}
                  >
                    Load complete
                  </button>
                  <button
                    type="button"
                    className="btn btn-link btn-compact"
                    onClick={() => handleLoadSample("patch_diff", "passing")}
                  >
                    Load patch
                  </button>
                </div>
              </div>
              <textarea
                ref={contentInputRef}
                id={`${idBase}-content`}
                name="content"
                required
                rows={11}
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
                {contentBytes} / {MAX_SUBMISSION_BYTES} UTF-8 bytes. Specs must define <code>def spec(t)</code> or{" "}
                <code>def check(t)</code>. Patches must have valid hunk headers.
              </span>
              {state.fieldErrors.content !== undefined ? (
                <span id={`${idBase}-content-err`} className="field-error">
                  {state.fieldErrors.content}
                </span>
              ) : null}
            </div>

            <div className="file-load-row">
              <label htmlFor={`${idBase}-file`} className="field-label">
                Load local file (.py, .diff, .patch, .txt)
              </label>
              <input
                id={`${idBase}-file`}
                type="file"
                accept=".py,.diff,.patch,.txt"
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
                {isPending ? "Checking patterns..." : "Run static signal preview"}
              </button>
            </div>
            <noscript>
              <p className="muted-sm">
                Enable JavaScript to run the static signal preview. Submission stays disabled without JavaScript so
                draft contents are never sent in a query string.
              </p>
            </noscript>
          </form>
        </section>
      </div>

      {state.report !== null ? (
        <section className="panel" aria-labelledby={`${idBase}-report-heading`} role="status" aria-live="polite">
          <div className="panel-head">
            <div>
              <h2 id={`${idBase}-report-heading`} className="panel-title">
                Static signal preview report: {state.report.submissionLabel}
              </h2>
              <p className="panel-subtitle mono">
                {state.report.scenarioId} · {state.report.kind} · {state.report.contentByteLength} bytes · revision{" "}
                {state.reportRevision ?? 0} · {state.report.submittedAtIso}
              </p>
            </div>
            <div className="panel-meta-row">
              {isReportStale ? <span className="badge badge-warn mono">STALE DRAFT</span> : null}
              <span className="badge badge-neutral mono">{state.report.executionStatus}</span>
            </div>
          </div>

          {isReportStale ? (
            <p className="callout callout-warn">
              <span className="badge badge-warn mono">STALE</span> You edited the draft after this preview ran. Submit
              again to refresh signals and simulated matrix coverage.
            </p>
          ) : null}

          <p className="callout callout-neutral">{state.report.modeNotice}</p>

          <div className="report-grid">
            <div>
              <h3 className="arch-subhead">Detected invariant signals ({state.report.detectedRuleIds.length})</h3>
              {state.report.detectedRuleIds.length === 0 ? (
                <p className="muted-sm">No matching patterns detected.</p>
              ) : (
                <ul className="signal-list mono">
                  {state.report.detectedRuleIds.map((id) => (
                    <li key={id}>
                      <span className="badge badge-ok mono">SEEN</span> {id}
                    </li>
                  ))}
                </ul>
              )}
            </div>
            <div>
              <h3 className="arch-subhead">Missing invariant signals ({state.report.missingRuleIds.length})</h3>
              {state.report.missingRuleIds.length === 0 ? (
                <p className="muted-sm">Every configured invariant pattern appeared in the text.</p>
              ) : (
                <ul className="signal-list mono">
                  {state.report.missingRuleIds.map((id) => (
                    <li key={id}>
                      <span className="badge badge-fail mono">MISS</span> {id}
                    </li>
                  ))}
                </ul>
              )}
            </div>
          </div>

          <div className="sim-coverage-section">
            <h3 className="arch-subhead">Simulated matrix coverage from detected patterns (not executed)</h3>
            <div className="grade-summary-bar tray">
              <div className="grade-stat">
                <span className="reading-label">Simulated defects caught</span>
                <span className="grade-num mono">
                  {state.report.simulatedCoverage.defectsCaught}/{state.report.simulatedCoverage.defectsTotal}
                </span>
              </div>
              <div className="grade-stat">
                <span className="reading-label">Simulated valid accepted</span>
                <span className="grade-num mono">
                  {state.report.simulatedCoverage.validAccepted}/{state.report.simulatedCoverage.validTotal}
                </span>
              </div>
              <div className="grade-stat">
                <span className="reading-label">
                  {pluralize(
                    state.report.simulatedCoverage.falseApprovals.length,
                    "Simulated false approval",
                    "Simulated false approvals",
                  )}
                </span>
                <span
                  className={`grade-num mono ${state.report.simulatedCoverage.falseApprovals.length > 0 ? "text-fail" : ""}`}
                >
                  {state.report.simulatedCoverage.falseApprovals.length === 0
                    ? "0"
                    : state.report.simulatedCoverage.falseApprovals.join(", ")}
                </span>
              </div>
              <div className="grade-stat">
                <span className="reading-label">Ground-truth leakage scan</span>
                <span className={`grade-num mono ${state.report.leakageViolation ? "text-fail" : ""}`}>
                  {state.report.leakageViolation ? "FLAGGED" : "CLEAR"}
                </span>
              </div>
            </div>
          </div>

          {state.report.diagnostics.length > 0 ? (
            <div className="tray report-diagnostics">
              <h3 className="arch-subhead">Diagnostics</h3>
              <ul>
                {state.report.diagnostics.map((line) => (
                  <li key={line}>{line}</li>
                ))}
              </ul>
            </div>
          ) : null}
        </section>
      ) : null}
    </div>
  );
}
