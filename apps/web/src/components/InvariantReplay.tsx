import { Fragment, useId, useState, type CSSProperties } from "react";
import type {
  ImplementationGrade,
  ImplementationRecord,
  MutationGradeSummary,
  ScenarioFixture,
  ScheduleRun,
  TelemetryMetricColumn,
  UserInvariantSelection,
} from "../data/schema";
import { pluralize } from "../lib/grading";

interface SliderStyle extends CSSProperties {
  "--slider-progress": string;
}

interface InvariantBuilderProps {
  readonly scenario: ScenarioFixture;
  readonly selection: UserInvariantSelection;
  readonly hasRun: boolean;
  readonly isDirty: boolean;
  readonly onToggleRule: (ruleId: string) => void;
  readonly onThresholdChange: (nextVal: number) => void;
  readonly onRunReplay: () => void;
  readonly onReset: () => void;
  readonly onEnableAll: () => void;
}

export function InvariantBuilder({
  scenario,
  selection,
  hasRun,
  isDirty,
  onToggleRule,
  onThresholdChange,
  onRunReplay,
  onReset,
  onEnableAll,
}: InvariantBuilderProps) {
  const idBase = useId();
  const enabledSet = new Set(selection.enabledRuleIds);
  const thresholdPct =
    ((selection.thresholdValue - scenario.threshold.min) /
      Math.max(1, scenario.threshold.max - scenario.threshold.min)) *
    100;
  const thresholdStyle: SliderStyle = { "--slider-progress": `${thresholdPct}%` };

  return (
    <section className="panel" aria-labelledby={`${idBase}-builder-heading`}>
      <div className="panel-head">
        <div>
          <h2 id={`${idBase}-builder-heading`} className="panel-title">
            Invariant builder
          </h2>
          <p className="panel-subtitle">Specify black-box checks using observable telemetry only.</p>
        </div>
        <span className="badge badge-neutral mono">
          {selection.enabledRuleIds.length}/{scenario.invariants.length} active
        </span>
      </div>

      <fieldset className="invariant-fieldset">
        <legend className="visually-hidden">Select black-box invariants for {scenario.code}</legend>

        {scenario.invariants.map((rule) => {
          const isChecked = enabledSet.has(rule.id);
          const inputId = `${idBase}-rule-${rule.id}`;
          const descId = `${idBase}-desc-${rule.id}`;
          return (
            <div key={rule.id} className="invariant-row">
              <input
                id={inputId}
                type="checkbox"
                checked={isChecked}
                aria-describedby={descId}
                className="invariant-checkbox"
                onChange={() => onToggleRule(rule.id)}
              />
              <div className="invariant-body">
                <label htmlFor={inputId} className="invariant-label">
                  {rule.label}
                </label>
                <code className="invariant-code mono">{rule.predicateCode}</code>
                <p id={descId} className="invariant-desc">
                  {rule.description}
                </p>
              </div>
            </div>
          );
        })}
      </fieldset>

      <div className="threshold-box tray">
        <div className="threshold-head">
          <label htmlFor={`${idBase}-threshold`} className="invariant-label">
            {scenario.threshold.label}
          </label>
          <span className="mono threshold-value">
            {selection.thresholdValue} {scenario.threshold.unit}
          </span>
        </div>
        <input
          id={`${idBase}-threshold`}
          type="range"
          min={scenario.threshold.min}
          max={scenario.threshold.max}
          step={scenario.threshold.step}
          value={selection.thresholdValue}
          aria-valuetext={`${selection.thresholdValue} ${scenario.threshold.unit}`}
          className="range-input"
          style={thresholdStyle}
          onChange={(e) => onThresholdChange(Number(e.target.value))}
        />
        <p className="invariant-desc">{scenario.threshold.description}</p>
      </div>

      {hasRun && isDirty ? (
        <p className="callout callout-warn builder-dirty-note" role="status">
          <span className="badge badge-warn mono">MODIFIED</span> Draft changed, re-run replay to update the matrix
          below.
        </p>
      ) : null}

      <div className="builder-actions">
        <button type="button" className="btn btn-primary" onClick={onRunReplay}>
          {hasRun ? (isDirty ? "Re-run replay (draft changed)" : "Re-run replay") : "Run replay"}
        </button>
        <button type="button" className="btn btn-secondary" onClick={onEnableAll}>
          Enable all
        </button>
        <button type="button" className="btn btn-link" onClick={onReset}>
          Reset starter
        </button>
      </div>
    </section>
  );
}

interface ReplayMatrixProps {
  readonly scenario: ScenarioFixture;
  readonly hasRun: boolean;
  readonly isDirty: boolean;
  readonly evaluatedSelection: UserInvariantSelection | null;
  readonly grade: MutationGradeSummary | null;
}

function formatMetricValue(col: TelemetryMetricColumn, run: ScheduleRun): string {
  const raw = run.metrics[col.key];
  if (raw === undefined || raw === null) {
    const elapsed = run.metrics["elapsed_ms"];
    if (col.key === "p99_ms" && elapsed !== undefined && elapsed !== null) {
      return `tot ${elapsed.toFixed(1)}`;
    }
    return "n/a";
  }
  switch (col.format) {
    case "int":
      return String(Math.round(raw));
    case "ms":
      return raw.toFixed(1);
    case "pct":
      return `${raw.toFixed(1)}%`;
    case "gbps":
      return raw.toFixed(1);
    case "ratio_total": {
      const total = run.metrics["total_orders"];
      return total !== undefined && total !== null
        ? `${Math.round(raw)}/${Math.round(total)}`
        : String(Math.round(raw));
    }
    default: {
      const unreachable: never = col.format;
      throw new Error(`Unsupported metric format: ${String(unreachable)}`);
    }
  }
}

function outcomeBadge(outcome: ImplementationGrade["outcome"]): { label: string; className: string } {
  switch (outcome) {
    case "caught":
      return { label: "CAUGHT", className: "badge-neutral" };
    case "accepted":
      return { label: "PASS", className: "badge-ok" };
    case "false_approval":
      return { label: "FALSE APPROVAL", className: "badge-fail" };
    case "false_rejection":
      return { label: "FALSE REJECT", className: "badge-warn" };
    default: {
      const unreachable: never = outcome;
      throw new Error(`Unsupported outcome: ${String(unreachable)}`);
    }
  }
}

export function ReplayMatrix({ scenario, hasRun, isDirty, evaluatedSelection, grade }: ReplayMatrixProps) {
  const idBase = useId();
  const [expandedImplId, setExpandedImplId] = useState<string | null>(null);
  const totalSchedules = scenario.implementations[0]?.runs.length ?? 0;

  function findImpl(implId: string): ImplementationRecord | undefined {
    return scenario.implementations.find((item) => item.id === implId);
  }

  return (
    <section id="replay-matrix" className="panel replay-matrix-panel" aria-labelledby={`${idBase}-matrix-heading`}>
      <div className="panel-head">
        <div>
          <h2 id={`${idBase}-matrix-heading`} className="panel-title">
            Hidden-mutant replay matrix
          </h2>
          <p className="panel-subtitle">
            {scenario.implementations.length} {pluralize(scenario.implementations.length, "implementation")} graded
            against recorded results across {totalSchedules} {pluralize(totalSchedules, "schedule")}.
            {evaluatedSelection !== null
              ? ` Snapshot threshold: ${evaluatedSelection.thresholdValue} ${scenario.threshold.unit}.`
              : ""}
          </p>
        </div>
        {hasRun && grade !== null ? (
          <div className="panel-meta-row">
            {isDirty ? <span className="badge badge-warn mono">STALE SNAPSHOT</span> : null}
            <span className={`badge ${grade.passed ? "badge-ok" : "badge-fail"} mono`}>
              {grade.passed ? "PASS" : "FAIL"}
            </span>
          </div>
        ) : (
          <span className="badge badge-neutral mono">NOT RUN</span>
        )}
      </div>

      {!hasRun || grade === null ? (
        <div className="empty-replay tray">
          <p className="empty-replay-text">
            Inspect the diff and recorded probes above, then click <strong>Run replay</strong> to grade your invariant
            checks against all defective mutants and both valid architectures.
          </p>
        </div>
      ) : (
        <>
          {isDirty ? (
            <p className="callout callout-warn">
              <span className="badge badge-warn mono">MODIFIED</span> Results below reflect the previous replay
              snapshot. Click <strong>Re-run replay (draft changed)</strong> to apply your latest edits.
            </p>
          ) : null}

          <div className="grade-summary-bar tray" role="status" aria-live="polite">
            <div className="grade-stat">
              <span className="reading-label">Defects caught</span>
              <span className="grade-num mono">
                {grade.defectsCaught}/{grade.defectsTotal}
              </span>
            </div>
            <div className="grade-stat">
              <span className="reading-label">Valid accepted</span>
              <span className="grade-num mono">
                {grade.validAccepted}/{grade.validTotal}
              </span>
            </div>
            <div className="grade-stat">
              <span className="reading-label">
                {pluralize(grade.falseApprovals.length, "False approval", "False approvals")}
              </span>
              <span className={`grade-num mono ${grade.falseApprovals.length > 0 ? "text-fail" : ""}`}>
                {grade.falseApprovals.length === 0 ? "0" : grade.falseApprovals.join(", ")}
              </span>
            </div>
            <div className="grade-stat">
              <span className="reading-label">
                {pluralize(grade.falseRejections.length, "False rejection", "False rejections")}
              </span>
              <span className={`grade-num mono ${grade.falseRejections.length > 0 ? "text-warn" : ""}`}>
                {grade.falseRejections.length === 0 ? "0" : grade.falseRejections.join(", ")}
              </span>
            </div>
          </div>

          {grade.falseApprovals.length > 0 ? (
            <p className="callout callout-fail">
              <span className="badge badge-fail mono">FAIL</span> This snapshot approved {grade.falseApprovals.length}{" "}
              defective {pluralize(grade.falseApprovals.length, "implementation")}:{" "}
              <code className="mono">{grade.falseApprovals.join(", ")}</code>. Adjust your checks or include the
              withheld schedule and re-run replay.
            </p>
          ) : null}

          {grade.falseRejections.length > 0 ? (
            <p className="callout callout-warn">
              <span className="badge badge-warn mono">WARN</span> This snapshot rejected {grade.falseRejections.length}{" "}
              valid {pluralize(grade.falseRejections.length, "architecture")}:{" "}
              <code className="mono">{grade.falseRejections.join(", ")}</code>. Relax overly tight bounds and re-run
              replay.
            </p>
          ) : null}

          {grade.passed ? (
            <p className="callout callout-ok">
              <span className="badge badge-ok mono">PASS</span> All {grade.defectsTotal} defective{" "}
              {pluralize(grade.defectsTotal, "mutant")} caught and both valid architectures ({grade.validAccepted}/
              {grade.validTotal}) accepted across every schedule.
            </p>
          ) : null}

          <div className="table-wrapper" tabIndex={0} role="region" aria-labelledby={`${idBase}-table-caption`}>
            <table className="data-table matrix-table">
              <caption id={`${idBase}-table-caption`} className="visually-hidden">
                {scenario.code} mutation grading telemetry matrix
              </caption>
              <thead>
                <tr>
                  <th scope="col">Implementation</th>
                  <th scope="col">Schedule</th>
                  {scenario.metricColumns.map((col) => (
                    <th key={col.key} scope="col" className="num-col">
                      {col.shortLabel}
                    </th>
                  ))}
                  <th scope="col">Cues</th>
                  <th scope="col">Verdict</th>
                </tr>
              </thead>
              <tbody>
                {grade.implementationGrades.map((implGrade) => {
                  const impl = findImpl(implGrade.implId);
                  if (!impl) {
                    return null;
                  }
                  const badge = outcomeBadge(implGrade.outcome);
                  const isExpanded = expandedImplId === impl.id;

                  return (
                    <Fragment key={impl.id}>
                      {impl.runs.map((run, runIndex) => {
                        const evalRow = implGrade.scheduleResults[runIndex];
                        const isSkipped = evalRow?.skipped ?? false;
                        const isFirst = runIndex === 0;
                        return (
                          <tr
                            key={`${impl.id}-${run.scheduleId}`}
                            className={[
                              isFirst ? "row-group-start" : "",
                              implGrade.outcome === "false_approval" ? "row-exception" : "",
                              isSkipped ? "row-skipped" : "",
                            ]
                              .filter(Boolean)
                              .join(" ")}
                          >
                            <th scope="row" className="impl-cell">
                              {isFirst ? (
                                <button
                                  type="button"
                                  className="impl-expand-btn mono"
                                  aria-expanded={isExpanded}
                                  onClick={() => setExpandedImplId(isExpanded ? null : impl.id)}
                                >
                                  <span className="mixed-id">{impl.label}</span>
                                  <span className="impl-role-hint">
                                    {impl.expectedSafe ? "valid reference" : "mutant"}
                                  </span>
                                </button>
                              ) : (
                                <span className="impl-continuation mono muted-sm">
                                  <span className="visually-hidden">{impl.label}</span>
                                </span>
                              )}
                            </th>
                            <td data-label="Schedule" className="mono sched-cell">
                              {run.scheduleLabel}
                              {run.isWithheld ? <span className="withheld-tag">withheld</span> : null}
                              {isSkipped ? <span className="skipped-tag">skipped</span> : null}
                            </td>
                            {scenario.metricColumns.map((col) => (
                              <td key={col.key} data-label={col.shortLabel} className="mono num-col">
                                {formatMetricValue(col, run)}
                              </td>
                            ))}
                            <td data-label="Cues" className="cue-cell">
                              <span className="cue-group">
                                {run.cues.map((cue) => (
                                  <span
                                    key={cue}
                                    className={`badge mono ${
                                      cue === "PASS"
                                        ? "badge-ok"
                                        : cue === "SLOW" || cue === "WARN" || cue === "INFO"
                                          ? "badge-warn"
                                          : "badge-fail"
                                    }`}
                                  >
                                    {cue}
                                  </span>
                                ))}
                              </span>
                            </td>
                            <td data-label="Verdict" className="verdict-cell">
                              {isFirst ? (
                                <span className={`badge mono ${badge.className}`}>{badge.label}</span>
                              ) : (
                                <span className="mono muted-sm">
                                  {isSkipped ? "SKIPPED" : evalRow?.passed ? "RUN OK" : "RUN FAIL"}
                                </span>
                              )}
                            </td>
                          </tr>
                        );
                      })}
                      {isExpanded ? (
                        <tr className="impl-detail-row">
                          <td colSpan={scenario.metricColumns.length + 4}>
                            <div className="tray impl-detail-box">
                              <strong className="mono">{impl.label}</strong>: {impl.shortMechanism}
                            </div>
                          </td>
                        </tr>
                      ) : null}
                    </Fragment>
                  );
                })}
              </tbody>
            </table>
          </div>
        </>
      )}
    </section>
  );
}
