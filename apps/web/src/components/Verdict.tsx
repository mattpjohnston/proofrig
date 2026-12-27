import { Link } from "@tanstack/react-router";
import type { MutationGradeSummary, ScenarioFixture, UserInvariantSelection } from "../data/schema";
import { getFullSelection, gradeInvariantSelection, pluralize, selectionsEqual } from "../lib/grading";

interface VerdictProps {
  readonly scenario: ScenarioFixture;
  readonly selection: UserInvariantSelection;
  readonly grade: MutationGradeSummary;
}

export function Verdict({ scenario, selection, grade }: VerdictProps) {
  const plan = scenario.plans.find((item) => selectionsEqual(item, selection));
  const proposed = grade.implementationGrades.find((item) => item.implId === "M0_buggy_ai_pr");
  const missed = scenario.implementations.filter((impl) => grade.falseApprovals.includes(impl.id));
  const reference = gradeInvariantSelection(scenario, getFullSelection(scenario));
  const timing = scenario.invariants
    .filter((rule) => selection.enabledRuleIds.includes(rule.id))
    .flatMap((rule) => rule.predicates)
    .find((predicate) => predicate.useThreshold);
  const safeTimes = scenario.implementations
    .filter((impl) => impl.expectedSafe)
    .flatMap((impl) => {
      const results = grade.implementationGrades.find((item) => item.implId === impl.id)?.scheduleResults;
      const times = impl.runs.flatMap((run) => {
        const result = results?.find((item) => item.scheduleId === run.scheduleId);
        const value = timing && run.metrics[timing.metric];
        return result && !result.skipped && typeof value === "number" ? [value] : [];
      });
      return times.length ? [{ id: impl.id, time: Math.max(...times) }] : [];
    });
  const gaps = new Set<string>();
  let limitMiss = false;
  for (const impl of reference.implementationGrades) {
    if (!grade.falseApprovals.includes(impl.implId)) continue;
    for (const run of impl.scheduleResults) {
      if (run.passed) continue;
      const gate = scenario.invariants.find((rule) => rule.gatedScheduleId === run.scheduleId);
      if (gate && !selection.enabledRuleIds.includes(gate.id)) gaps.add(gate.label);
      for (const id of run.failedRuleIds) {
        const rule = scenario.invariants.find((item) => item.id === id);
        if (rule && !selection.enabledRuleIds.includes(id)) gaps.add(rule.label);
        else if (rule?.predicates.some((predicate) => predicate.useThreshold)) limitMiss = true;
      }
    }
  }

  return (
    <div className="spread verdict">
      <div>
        <p className={grade.passed ? "outcome pass" : "outcome"}>
          {grade.passed ? "✓ Review complete" : "Review incomplete"}
        </p>
        <h1 tabIndex={-1}>Don’t ship this patch.</h1>
        <p className="intro">
          {proposed?.approvedBySpec
            ? "Your checks let the proposed patch through."
            : "Your checks caught the proposed patch."}{" "}
          {scenario.change}
        </p>
        <div className="actions">
          {!grade.passed && (
            <Link
              className="action"
              to="/"
              search={(prev) => ({ ...prev, step: "checks", checks: selection.enabledRuleIds.join(",") || "none" })}
            >
              Try again
            </Link>
          )}
          <Link className={grade.passed ? "action" : "quiet"} to="/" search={(prev) => ({ ...prev, view: "byop" })}>
            Try your own code
          </Link>
          {grade.passed && (
            <Link
              className="quiet"
              to="/"
              search={(prev) => ({ ...prev, step: "checks", checks: selection.enabledRuleIds.join(",") || "none" })}
            >
              Edit test plan
            </Link>
          )}
        </div>
      </div>
      <div>
        <p className="plan-name">
          {plan?.title ?? "Custom plan"} ·{" "}
          {timing ? `${selection.thresholdValue} ${scenario.threshold.unit}` : "No time limit"}
        </p>
        <dl className="score">
          <div>
            <dt>Faulty versions caught</dt>
            <dd className="mono">
              {grade.defectsCaught} / {grade.defectsTotal}
            </dd>
          </div>
          <div>
            <dt>Safe fixes accepted</dt>
            <dd className="mono">
              {grade.validAccepted} / {grade.validTotal}
            </dd>
          </div>
        </dl>
        {grade.passed && (
          <>
            <h2>Nothing slipped through this check suite</h2>
            <p>
              Your checks caught all {grade.defectsCaught} of {grade.defectsTotal} listed faulty versions across this
              scenario’s recorded schedules.{" "}
              {safeTimes.length > 0 && (
                <>
                  Both safe fixes met your deadline. Their slowest recorded time was{" "}
                  {Math.max(...safeTimes.map((item) => item.time))} {scenario.threshold.unit}.
                </>
              )}
            </p>
          </>
        )}
        {missed.length > 0 && (
          <>
            <h2>What got through</h2>
            <ul className="missed">
              {missed.map((impl) => (
                <li key={impl.id}>
                  <span className="mono">{impl.id.split("_")[0]}</span>
                  {impl.failure ?? impl.shortMechanism}
                </li>
              ))}
            </ul>
            {gaps.size > 0 && (
              <>
                <h3>{pluralize(gaps.size, "Check")} to revisit</h3>
                <ul>
                  {[...gaps].map((label) => (
                    <li key={label}>{label}</li>
                  ))}
                </ul>
              </>
            )}
          </>
        )}
        {grade.falseRejections.length > 0 && (
          <>
            <h2>Safe fixes you blocked</h2>
            <ul>
              {grade.falseRejections.map((id) => {
                const name = scenario.causal.architectures.find((item) => item.id === id)?.name;
                const time = safeTimes.find((item) => item.id === id)?.time;
                return (
                  <li key={id}>
                    <strong>{name ?? id}</strong>
                    {time !== undefined &&
                      ` reached ${time} ms and missed your ${selection.thresholdValue} ms deadline.`}
                  </li>
                );
              })}
            </ul>
          </>
        )}
        {limitMiss && <p>Your time limit let a slow version pass. Compare its recorded time with the target.</p>}
      </div>
    </div>
  );
}
