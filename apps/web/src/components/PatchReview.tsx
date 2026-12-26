import { getRouteApi, Link } from "@tanstack/react-router";
import type { ScenarioFixture, UserInvariantSelection } from "../data/schema";
import { gradeInvariantSelection, selectionsEqual } from "../lib/grading";
import type { Review } from "../routes/index";
import { CausalBreakdown } from "./CausalBreakdown";
import { DiffInspector } from "./DiffInspector";
import { Exhibit } from "./Exhibit";
import { IncidentSequence } from "./IncidentSequence";
import { ProbeConsole } from "./ProbeConsole";
import { ReplayChart } from "./ReplayChart";
import { ReplayMatrix } from "./ReplayMatrix";
import { Verdict } from "./Verdict";

const route = getRouteApi("/");

interface ReviewProps {
  readonly review: Review;
  readonly scenario: ScenarioFixture;
  readonly flaggedIndices: readonly number[];
  readonly onFlags: (indices: readonly number[]) => void;
}

function Investigate({
  scenario,
  flaggedIndices,
  toggleFlag,
}: {
  readonly scenario: ScenarioFixture;
  readonly flaggedIndices: readonly number[];
  readonly toggleFlag: (index: number) => void;
}) {
  const lineIndex = scenario.diffLines.findIndex((line) => line.featured);
  const line = scenario.diffLines[lineIndex];
  const flagged = flaggedIndices.includes(lineIndex);
  const traces = scenario.probes.flatMap((probe) => probe.traceRows);
  return (
    <div className="spread">
      <div>
        <h1 tabIndex={-1}>{scenario.finding}</h1>
        <p className="intro">{scenario.change}</p>
        {line && (
          <figure className="patch-line">
            <figcaption>
              <span className="mono">
                {scenario.prFilePath.split("/").at(-1)} · line {line.newLineNo}
              </span>
              <button type="button" className="quiet" aria-pressed={flagged} onClick={() => toggleFlag(lineIndex)}>
                <svg
                  aria-hidden="true"
                  width="15"
                  height="16"
                  viewBox="0 0 15 16"
                  stroke="currentColor"
                  strokeWidth="1.5"
                  fill={flagged ? "currentColor" : "none"}
                >
                  <path d="M2 16V2h5l1 2h5v7H8L7 9H2" />
                </svg>
                {flagged ? "Flagged" : "Flag line"}
              </button>
            </figcaption>
            <code>+ {line.text.trim()}</code>
          </figure>
        )}
        <p className="hint">Open a finding to see the recorded evidence.</p>
      </div>
      <div>
        <ol className="clues">
          {scenario.clues.map((clue, index) => {
            const trace = traces.find((row) => row.id === clue.traceId);
            return (
              <li key={clue.traceId}>
                <details>
                  <summary>
                    <span className="mono">{String(index + 1).padStart(2, "0")}</span>
                    <span>
                      <strong>{clue.title}</strong>
                      <span>{clue.detail}</span>
                    </span>
                  </summary>
                  {trace && (
                    <div className="excerpt">
                      <code>
                        {trace.actor} · logged at {trace.timeMs} ms
                      </code>
                      <ul>
                        {trace.evidence.map((item) => (
                          <li key={item}>
                            <code>{item}</code>
                          </li>
                        ))}
                      </ul>
                    </div>
                  )}
                </details>
              </li>
            );
          })}
        </ol>
        <Link className="action" to="/" search={(prev) => ({ ...prev, step: "checks" })}>
          Choose a test plan
        </Link>
      </div>
    </div>
  );
}

interface ChecksProps {
  readonly scenario: ScenarioFixture;
  readonly selection: UserInvariantSelection;
  readonly invalid: boolean;
}

function Checks({ scenario, selection, invalid }: ChecksProps) {
  const navigate = route.useNavigate();
  const { threshold, invariants } = scenario;
  const { enabledRuleIds, thresholdValue } = selection;
  const chosen = scenario.plans.find((plan) => selectionsEqual(plan, selection));
  const custom = !chosen && enabledRuleIds.length > 0;
  const timingRule = invariants.find((rule) => rule.predicates.some((predicate) => predicate.useThreshold));
  const timed = timingRule && enabledRuleIds.includes(timingRule.id);

  function change({ enabledRuleIds: ids, thresholdValue: limit }: UserInvariantSelection) {
    void navigate({
      replace: true,
      resetScroll: false,
      search: (prev) => ({ ...prev, scenario: scenario.id, step: "checks", checks: ids.join(",") || "none", limit }),
    });
  }

  return (
    <div className="spread">
      <div>
        <h1 tabIndex={-1}>Which test plan would you run?</h1>
        {invalid && (
          <p role="alert" className="callout callout-fail">
            Invalid test plan link. Choose a plan or set your own checks and time limit before replaying.
          </p>
        )}
        <p className="intro">{scenario.planContext}</p>
        <p className="hint">Choose a plan that catches every faulty version and lets both safe fixes pass.</p>
      </div>
      <div>
        <fieldset className="checks plans">
          <legend className="visually-hidden">Test plans for {scenario.shortTitle}</legend>
          {scenario.plans.map((plan) => (
            <label key={plan.title}>
              <input
                type="radio"
                name="plan"
                value={plan.title}
                checked={plan === chosen}
                onChange={() => change(plan)}
              />
              <span>
                <strong>
                  {plan.title}
                  <span className="mono">
                    {plan.thresholdValue} {threshold.unit}
                  </span>
                </strong>
                <small>{plan.description}</small>
              </span>
            </label>
          ))}
        </fieldset>
        <details className="disclosure settings">
          <summary>
            Customise checks and time limit
            {custom && (
              <span className="mono">Custom · {timed ? `${thresholdValue} ${threshold.unit}` : "No time limit"}</span>
            )}
          </summary>
          <fieldset className="checks">
            <legend className="visually-hidden">Checks for {scenario.shortTitle}</legend>
            {invariants.map((rule) => {
              const checked = enabledRuleIds.includes(rule.id);
              return (
                <label key={rule.id}>
                  <input
                    type="checkbox"
                    checked={checked}
                    onChange={() =>
                      change({
                        ...selection,
                        enabledRuleIds: checked
                          ? enabledRuleIds.filter((id) => id !== rule.id)
                          : [...enabledRuleIds, rule.id],
                      })
                    }
                  />
                  <span>
                    {rule.label}
                    {!checked && rule.relaxedDescription && <small>{rule.relaxedDescription}</small>}
                  </span>
                </label>
              );
            })}
          </fieldset>
          <label className="threshold-head" htmlFor="limit">
            {threshold.label}{" "}
            <output htmlFor="limit" className="mono">
              {thresholdValue} {threshold.unit}
            </output>
          </label>
          <input
            type="range"
            id="limit"
            min={threshold.min}
            max={threshold.max}
            step={threshold.step}
            value={thresholdValue}
            aria-valuetext={`${thresholdValue} ${threshold.unit}`}
            onChange={(event) => change({ ...selection, thresholdValue: event.currentTarget.valueAsNumber })}
          />
          <p>{timingRule && !timed ? `To apply the limit, select “${timingRule.label}”.` : threshold.description}</p>
          <details className="disclosure">
            <summary>Exact rules</summary>
            <dl>
              {invariants.map((rule) => (
                <div key={rule.id}>
                  <dt>{rule.label}</dt>
                  <dd>
                    <code>{rule.predicateCode}</code>
                  </dd>
                </div>
              ))}
            </dl>
          </details>
        </details>
        <noscript>
          <p>Replay needs JavaScript. You can still download the starter project under “Try your own code”.</p>
        </noscript>
        <div className="actions">
          <button
            type="button"
            className="action"
            disabled={enabledRuleIds.length === 0}
            onClick={() => void navigate({ search: (prev) => ({ ...prev, step: "verdict", limit: thresholdValue }) })}
          >
            Run recorded replay
          </button>
          <Link className="quiet" to="/" search={(prev) => ({ ...prev, view: "byop" })}>
            Try your own code
          </Link>
        </div>
      </div>
    </div>
  );
}

export function PatchReview({ scenario, review, flaggedIndices, onFlags }: ReviewProps) {
  const { step, selection, invalid } = review;
  if (!step) {
    const faulty = scenario.implementations.filter((impl) => !impl.expectedSafe).length;
    const safe = scenario.implementations.length - faulty;
    return (
      <div className="opening">
        <div className="question">
          <h1 tabIndex={-1}>
            Would you ship <br />
            this patch?
          </h1>
          <p className="intro">{scenario.briefing}</p>
        </div>
        <Exhibit id={scenario.id} />
        <div className="goal">
          <p>
            Choose a test plan, then run a recorded replay. To win, catch all {faulty} faulty versions and let{" "}
            {safe === 2 ? "both" : safe} safe fixes pass.
          </p>
          <Link className="action" to="/" search={(prev) => ({ ...prev, scenario: scenario.id, step: "evidence" })}>
            <svg
              aria-hidden="true"
              width="20"
              height="20"
              viewBox="0 0 20 20"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.8"
            >
              <circle cx="8" cy="8" r="6" />
              <path d="m12 12 6 6" />
            </svg>
            {scenario.investigate}
          </Link>
        </div>
      </div>
    );
  }

  function toggleFlag(index: number) {
    onFlags(flaggedIndices.includes(index) ? flaggedIndices.filter((i) => i !== index) : [...flaggedIndices, index]);
  }

  const grade = step === "verdict" ? gradeInvariantSelection(scenario, selection) : null;

  return (
    <>
      <nav className="progress" aria-label="Patch review">
        <Link to="/" search={(prev) => ({ ...prev, step: undefined })}>
          Brief
        </Link>
        {step === "evidence" ? (
          <span aria-current="step">Evidence</span>
        ) : (
          <Link to="/" search={(prev) => ({ ...prev, step: "evidence" })}>
            Evidence
          </Link>
        )}
        {step === "verdict" ? (
          <Link
            to="/"
            search={(prev) => ({ ...prev, step: "checks", checks: selection.enabledRuleIds.join(",") || "none" })}
          >
            Test plan
          </Link>
        ) : (
          <span aria-current={step === "checks" ? "step" : undefined}>Test plan</span>
        )}
        <span aria-current={step === "verdict" ? "step" : undefined}>Verdict</span>
      </nav>
      {step === "evidence" && (
        <Investigate scenario={scenario} flaggedIndices={flaggedIndices} toggleFlag={toggleFlag} />
      )}
      {step === "checks" && <Checks scenario={scenario} selection={selection} invalid={invalid} />}
      {grade && <Verdict scenario={scenario} selection={selection} grade={grade} />}
      <section className="tools" aria-label="Review details">
        {grade && (
          <>
            <details className="disclosure">
              <summary>Compare two safe fixes</summary>
              <CausalBreakdown scenario={scenario} />
            </details>
            <details className="disclosure">
              <summary>All recorded results</summary>
              <ReplayMatrix scenario={scenario} selection={selection} grade={grade} />
            </details>
          </>
        )}
        <details className="disclosure">
          <summary>
            {grade ? "Patch with review notes" : "Inspect the patch"}{" "}
            <span className="mono">
              {flaggedIndices.length ? `${flaggedIndices.length} flagged` : scenario.prFilePath.split("/").at(-1)}
            </span>
          </summary>
          <DiffInspector
            scenario={scenario}
            flaggedIndices={flaggedIndices}
            revealNotes={grade !== null}
            onToggleFlag={toggleFlag}
            onClearFlags={() => onFlags([])}
          />
        </details>
        <details className="disclosure" open={scenario.id === "PR-01"}>
          <summary>Recorded fault sequence</summary>
          <IncidentSequence scenario={scenario} />
        </details>
        <details className="disclosure">
          <summary>Recorded probes and traces</summary>
          <ProbeConsole scenario={scenario} />
        </details>
        <details className="disclosure">
          <summary>Explore the timing chart</summary>
          <ReplayChart scenario={scenario} activeThresholdValue={selection.thresholdValue} />
        </details>
      </section>
    </>
  );
}
