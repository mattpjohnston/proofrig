import { Fragment, useId, useState } from "react";
import type {
  ImplementationGrade,
  ImplementationRecord,
  MutationGradeSummary,
  ScenarioFixture,
  ScheduleRun,
  TelemetryMetricColumn,
  UserInvariantSelection,
} from "../data/schema";
import { badgeClassForCue } from "../lib/cues";
interface ReplayMatrixProps {
  readonly scenario: ScenarioFixture;
  readonly selection: UserInvariantSelection;
  readonly grade: MutationGradeSummary;
}

export function formatColumnTarget(
  scenario: ScenarioFixture,
  col: TelemetryMetricColumn,
  selection: UserInvariantSelection,
): string | null {
  const enabledSet = new Set(selection.enabledRuleIds);
  const parts: string[] = [];

  for (const rule of scenario.invariants) {
    if (rule.kind === "schedule_gate") {
      continue;
    }
    const activePredicates = enabledSet.has(rule.id) ? rule.predicates : (rule.relaxedPredicates ?? []);
    for (const pred of activePredicates) {
      if (pred.metric !== col.key) {
        continue;
      }
      const opSymbol =
        pred.op === "eq" || pred.op === "eq_metric"
          ? "="
          : pred.op === "lte"
            ? "<="
            : pred.op === "lt"
              ? "<"
              : pred.op === "gte"
                ? ">="
                : ">";
      const scopePrefix =
        pred.scheduleScope === "standard_only" ? "std " : pred.scheduleScope === "withheld_only" ? "withheld " : "";

      let rhs: string | null = null;
      if (pred.useThreshold) {
        rhs = `${selection.thresholdValue} ${scenario.threshold.unit}`;
      } else if (pred.metricRef !== undefined) {
        const refCol = scenario.metricColumns.find((c) => c.key === pred.metricRef);
        const refLabel = refCol
          ? refCol.shortLabel
          : pred.metricRef === "total_orders"
            ? "total"
            : pred.metricRef === "min_throughput_tok_s"
              ? "floor"
              : pred.metricRef;
        rhs = refLabel;
      } else if (pred.value !== undefined) {
        const unitSuffix = col.unit ? (col.unit === "x" || col.unit === "%" ? col.unit : ` ${col.unit}`) : "";
        rhs = `${pred.value}${unitSuffix}`;
      }
      if (rhs === null) {
        continue;
      }
      const entry = `${scopePrefix}${opSymbol} ${rhs}`;
      if (!parts.includes(entry)) {
        parts.push(entry);
      }
    }
  }
  return parts.length > 0 ? parts.join(" · ") : null;
}

export function formatMetricValue(col: TelemetryMetricColumn, run: ScheduleRun): string {
  const raw = run.metrics[col.key];
  if (raw === undefined || raw === null) {
    const elapsed = run.metrics["elapsed_ms"];
    if (col.key === "p99_ms" && elapsed !== undefined && elapsed !== null) {
      return `tot ${elapsed.toFixed(1)} ms`;
    }
    return "n/a";
  }
  switch (col.format) {
    case "int": {
      const rounded = String(Math.round(raw));
      return col.unit ? `${rounded} ${col.unit}` : rounded;
    }
    case "ms":
      return `${raw.toFixed(1)} ${col.unit ?? "ms"}`;
    case "pct":
      return `${raw.toFixed(1)}%`;
    case "gbps": {
      const formatted = raw.toFixed(1);
      if (col.unit === "x") {
        return `${formatted}x`;
      }
      return col.unit ? `${formatted} ${col.unit}` : formatted;
    }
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

export function ReplayMatrix({ scenario, selection, grade }: ReplayMatrixProps) {
  const idBase = useId();
  const [expandedImplId, setExpandedImplId] = useState<string | null>(null);
  const totalSchedules = scenario.implementations[0]?.runs.length ?? 0;
  const colTargets = new Map<string, string | null>(
    scenario.metricColumns.map((col) => [col.key, formatColumnTarget(scenario, col, selection)]),
  );

  function findImpl(implId: string): ImplementationRecord | undefined {
    return scenario.implementations.find((item) => item.id === implId);
  }

  return (
    <section id="replay-matrix" className="panel replay-matrix-panel" aria-labelledby={`${idBase}-matrix-heading`}>
      <div className="panel-head">
        <div>
          <h2 id={`${idBase}-matrix-heading`} className="panel-title">
            Results by implementation
          </h2>
          <p className="panel-subtitle">
            {scenario.implementations.length} implementations across {totalSchedules} recorded schedules. Skipped runs
            don’t affect the verdict. Select a name to see how it works.
          </p>
        </div>
      </div>
      <div className="table-wrapper" tabIndex={0} role="region" aria-labelledby={`${idBase}-table-caption`}>
        <table className="data-table matrix-table">
          <caption id={`${idBase}-table-caption`} className="visually-hidden">
            {scenario.code} mutation grading telemetry matrix
          </caption>
          <thead>
            <tr>
              <th scope="col">Implementation</th>
              <th scope="col">Schedule</th>
              {scenario.metricColumns.map((col) => {
                const target = colTargets.get(col.key) ?? null;
                return (
                  <th key={col.key} scope="col" className="num-col">
                    <span>{col.shortLabel}</span>
                    {target ? <span className="col-target mono">{target}</span> : null}
                  </th>
                );
              })}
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
                              <span className="impl-role-hint">{impl.expectedSafe ? "valid reference" : "mutant"}</span>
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
                        {scenario.metricColumns.map((col) => {
                          const target = colTargets.get(col.key) ?? null;
                          const mobileLabel = target ? `${col.shortLabel} (${target})` : col.shortLabel;
                          return (
                            <td key={col.key} data-label={mobileLabel} className="mono num-col">
                              {formatMetricValue(col, run)}
                            </td>
                          );
                        })}
                        <td data-label="Cues" className="cue-cell">
                          <span className="cue-group">
                            {run.cues.map((cue) => (
                              <span key={cue} className={`badge mono ${badgeClassForCue(cue)}`}>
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
    </section>
  );
}
