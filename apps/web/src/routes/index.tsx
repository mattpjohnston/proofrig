import { Link, createFileRoute } from "@tanstack/react-router";
import { useCallback, useRef, useState } from "react";
import { z } from "zod";
import { ArenaView, type ArenaScenarioState } from "../components/ArenaView";
import { ByopView, type ByopScenarioState } from "../components/ByopView";
import { SCENARIO_BY_ID, SCENARIOS } from "../data/scenarios";
import { SCENARIO_IDS, type ScenarioId } from "../data/schema";
import { getDefaultSelection, getFullSelection } from "../lib/grading";

const SearchSchema = z.object({
  scenario: z.enum(SCENARIO_IDS).optional().catch(undefined),
  view: z.enum(["arena", "byop"]).optional().catch(undefined),
});

export const Route = createFileRoute("/")({
  validateSearch: (raw) => SearchSchema.parse(raw),
  component: ProofRigHomePage,
});

function createInitialArenaState(): Record<ScenarioId, ArenaScenarioState> {
  return {
    "PR-01": {
      flaggedIndices: [],
      draftSelection: getDefaultSelection(SCENARIO_BY_ID["PR-01"]),
      evaluatedSelection: null,
      debriefRevealed: false,
    },
    "PR-02": {
      flaggedIndices: [],
      draftSelection: getDefaultSelection(SCENARIO_BY_ID["PR-02"]),
      evaluatedSelection: null,
      debriefRevealed: false,
    },
    "PR-03": {
      flaggedIndices: [],
      draftSelection: getDefaultSelection(SCENARIO_BY_ID["PR-03"]),
      evaluatedSelection: null,
      debriefRevealed: false,
    },
  };
}

function createInitialByopState(): Record<ScenarioId, ByopScenarioState> {
  return {
    "PR-01": {
      agentTool: "claude",
      kind: "spec_py",
      label: "pr-01-local-spec",
      content: SCENARIO_BY_ID["PR-01"].sampleStarterSpecPy,
      draftRevision: 0,
      inFlightRequestId: null,
      report: null,
      reportRevision: null,
      fieldErrors: {},
      errorFocusTarget: null,
      errorFocusTick: 0,
    },
    "PR-02": {
      agentTool: "claude",
      kind: "spec_py",
      label: "pr-02-local-spec",
      content: SCENARIO_BY_ID["PR-02"].sampleStarterSpecPy,
      draftRevision: 0,
      inFlightRequestId: null,
      report: null,
      reportRevision: null,
      fieldErrors: {},
      errorFocusTarget: null,
      errorFocusTick: 0,
    },
    "PR-03": {
      agentTool: "claude",
      kind: "spec_py",
      label: "pr-03-local-spec",
      content: SCENARIO_BY_ID["PR-03"].sampleStarterSpecPy,
      draftRevision: 0,
      inFlightRequestId: null,
      report: null,
      reportRevision: null,
      fieldErrors: {},
      errorFocusTarget: null,
      errorFocusTick: 0,
    },
  };
}

function formatFooterSummary(): string {
  const liveIds = SCENARIOS.filter((s) => s.source === "live-engine").map((s) => s.id);
  const previewIds = SCENARIOS.filter((s) => s.source === "preview-fixture").map((s) => s.id);
  const parts: string[] = [];
  if (liveIds.length > 0) {
    parts.push(`${liveIds.join(", ")} recorded engine capture`);
  }
  if (previewIds.length > 0) {
    parts.push(`${previewIds.join(", ")} preview fixtures`);
  }
  return parts.join(" · ");
}

function ProofRigHomePage() {
  const search = Route.useSearch();
  const scenarioId = search.scenario ?? "PR-01";
  const view = search.view ?? "arena";
  const scenario = SCENARIO_BY_ID[scenarioId];

  const [arenaStates, setArenaStates] = useState<Record<ScenarioId, ArenaScenarioState>>(createInitialArenaState);
  const [byopStates, setByopStates] = useState<Record<ScenarioId, ByopScenarioState>>(createInitialByopState);
  const nextByopRequestIdRef = useRef(0);

  const allocateByopRequestId = useCallback((): number => {
    nextByopRequestIdRef.current += 1;
    return nextByopRequestIdRef.current;
  }, []);

  const arenaState = arenaStates[scenarioId];
  const byopState = byopStates[scenarioId];

  const mutantCount = scenario.implementations.filter((item) => !item.expectedSafe).length;
  const validCount = scenario.implementations.filter((item) => item.expectedSafe).length;
  const scheduleCount = scenario.implementations[0]?.runs.length ?? 0;

  function updateArena(updater: (prev: ArenaScenarioState) => ArenaScenarioState): void {
    setArenaStates((prev) => ({
      ...prev,
      [scenarioId]: updater(prev[scenarioId]),
    }));
  }

  const updateByopForScenario = useCallback(
    (targetScenarioId: ScenarioId, updater: (prev: ByopScenarioState) => ByopScenarioState): void => {
      setByopStates((prev) => {
        const current = prev[targetScenarioId];
        const next = updater(current);
        if (next === current) {
          return prev;
        }
        return {
          ...prev,
          [targetScenarioId]: next,
        };
      });
    },
    [],
  );

  return (
    <>
      <a href="#workspace-heading" className="skip-link visually-hidden">
        Skip to workspace
      </a>

      <header className="app-header">
        <div className="header-inner">
          <Link to="/" search={{ scenario: scenarioId, view: "arena" }} className="brand-group">
            <svg className="brand-mark" width="20" height="20" viewBox="0 0 20 20" fill="none" aria-hidden="true">
              <rect x="2" y="2" width="16" height="16" rx="2" stroke="#181715" strokeWidth="1.5" />
              <path d="M6 13V7H10.5M6 10H9.5" stroke="#181715" strokeWidth="1.5" strokeLinecap="square" />
              <circle cx="13.5" cy="12.5" r="2" fill="#1d4ed8" />
            </svg>
            <span className="brand-name">ProofRig</span>
            <span className="brand-meta mono">v1.0 local preview</span>
          </Link>

          <nav className="top-nav" aria-label="Workspace view">
            <Link
              to="/"
              search={{ scenario: scenarioId, view: "arena" }}
              className="top-nav-link"
              aria-current={view === "arena" ? "page" : undefined}
            >
              Arena replay
            </Link>
            <Link
              to="/"
              search={{ scenario: scenarioId, view: "byop" }}
              className="top-nav-link"
              aria-current={view === "byop" ? "page" : undefined}
            >
              BYOP starter and grader
            </Link>
          </nav>
        </div>
      </header>

      <nav className="scenario-bar" aria-label="Scenarios">
        <div className="scenario-bar-inner">
          {SCENARIOS.map((item) => (
            <Link
              key={item.id}
              to="/"
              search={{ scenario: item.id, view }}
              className="scenario-tab"
              aria-current={item.id === scenarioId ? "page" : undefined}
            >
              <span className="scenario-code mono">{item.code}</span>
              <span>{item.shortTitle}</span>
              <span
                className={`scenario-source-tag mono${item.source === "live-engine" ? " scenario-source-live" : ""}`}
              >
                {item.source === "live-engine" ? "engine" : "fixture"}
              </span>
            </Link>
          ))}
        </div>
      </nav>

      <main className="workspace-main">
        <div className="brief-header">
          <div className="brief-text">
            <span className="brief-kicker mono">
              {scenario.code} · {scenario.domain} · source: {scenario.sourceLabel}
            </span>
            <h1 id="workspace-heading" tabIndex={-1} className="page-title">
              {scenario.title}
            </h1>
            <p className="page-lead">{scenario.briefing}</p>
            <p className="fixture-banner">{scenario.sourceNote}</p>
          </div>

          <dl className="brief-metrics" aria-label="Scenario evaluation counts">
            <div className="brief-metric-cell">
              <dt>Mutants</dt>
              <dd className="mono">{mutantCount}</dd>
            </div>
            <div className="brief-metric-cell">
              <dt>Valid</dt>
              <dd className="mono">{validCount}</dd>
            </div>
            <div className="brief-metric-cell">
              <dt>Schedules</dt>
              <dd className="mono">{scheduleCount}</dd>
            </div>
          </dl>
        </div>

        {view === "arena" ? (
          <ArenaView
            key={scenario.id}
            scenario={scenario}
            state={arenaState}
            onToggleFlag={(lineIndex) =>
              updateArena((prev) => ({
                ...prev,
                flaggedIndices: prev.flaggedIndices.includes(lineIndex)
                  ? prev.flaggedIndices.filter((item) => item !== lineIndex)
                  : [...prev.flaggedIndices, lineIndex],
              }))
            }
            onClearFlags={() => updateArena((prev) => ({ ...prev, flaggedIndices: [] }))}
            onToggleRule={(ruleId) =>
              updateArena((prev) => {
                const exists = prev.draftSelection.enabledRuleIds.includes(ruleId);
                const nextRules = exists
                  ? prev.draftSelection.enabledRuleIds.filter((id) => id !== ruleId)
                  : [...prev.draftSelection.enabledRuleIds, ruleId];
                return {
                  ...prev,
                  draftSelection: { ...prev.draftSelection, enabledRuleIds: nextRules },
                };
              })
            }
            onThresholdChange={(nextVal) =>
              updateArena((prev) => ({
                ...prev,
                draftSelection: { ...prev.draftSelection, thresholdValue: nextVal },
              }))
            }
            onRunReplay={() =>
              updateArena((prev) => ({
                ...prev,
                evaluatedSelection: {
                  enabledRuleIds: [...prev.draftSelection.enabledRuleIds],
                  thresholdValue: prev.draftSelection.thresholdValue,
                },
                debriefRevealed: true,
              }))
            }
            onReset={() =>
              updateArena((prev) => ({
                ...prev,
                draftSelection: getDefaultSelection(scenario),
                evaluatedSelection: null,
              }))
            }
            onEnableAll={() =>
              updateArena((prev) => {
                const full = getFullSelection(scenario);
                return {
                  ...prev,
                  draftSelection: full,
                  evaluatedSelection: full,
                  debriefRevealed: true,
                };
              })
            }
            onToggleDebrief={() =>
              updateArena((prev) => ({
                ...prev,
                debriefRevealed: !prev.debriefRevealed,
              }))
            }
          />
        ) : (
          <ByopView
            key={scenario.id}
            scenario={scenario}
            state={byopState}
            allocateRequestId={allocateByopRequestId}
            onUpdateStateForScenario={updateByopForScenario}
          />
        )}
      </main>

      <footer className="app-footer">
        <div className="footer-inner">
          <span>ProofRig. Zero browser API keys. Local preview only.</span>
          <span className="mono">{formatFooterSummary()}</span>
        </div>
      </footer>
    </>
  );
}
