import { Link, createFileRoute } from "@tanstack/react-router";
import { useCallback, useEffect, useRef, useState } from "react";
import { z } from "zod";
import { ByopView, type ByopScenarioState } from "../components/ByopView";
import { PatchReview } from "../components/PatchReview";
import { SCENARIO_BY_ID, SCENARIOS } from "../data/scenarios";
import { SCENARIO_IDS, type ScenarioId } from "../data/schema";
import { toGraderScenarioSlug } from "../lib/submission";

const SearchSchema = z.object({
  scenario: z.enum(SCENARIO_IDS).optional().catch(undefined),
  view: z.enum(["arena", "byop"]).optional().catch(undefined),
  step: z.enum(["evidence", "checks", "verdict"]).optional().catch(undefined),
  checks: z.string().max(512).optional().catch(undefined),
  limit: z.number().int().optional().catch(undefined),
});

type Search = z.infer<typeof SearchSchema>;

export const Route = createFileRoute("/")({
  validateSearch: (raw) => SearchSchema.parse(raw),
  component: ProofRigHomePage,
});

function initialChallenge(id: ScenarioId): ByopScenarioState {
  return {
    agentTool: "claude",
    kind: "spec",
    label: `${toGraderScenarioSlug(id)}-starter-spec`,
    content: SCENARIO_BY_ID[id].sampleStarterSpecPy,
    alternateDraft: { label: `${toGraderScenarioSlug(id)}-fix`, content: "" },
    draftRevision: 0,
    inFlightRequestId: null,
    report: null,
    reportRevision: null,
    fieldErrors: {},
    errorFocusTarget: null,
    errorFocusTick: 0,
  };
}

function ProofRigHomePage() {
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const scenarioId = search.scenario ?? "PR-01";
  const scenario = SCENARIO_BY_ID[scenarioId];
  const challenge = search.view === "byop";
  const lastVisit = useRef<Partial<Record<ScenarioId, Search>>>({});
  const [flags, setFlags] = useState<Partial<Record<ScenarioId, readonly number[]>>>({});
  const [byopStates, setByopStates] = useState(() => ({
    "PR-01": initialChallenge("PR-01"),
    "PR-02": initialChallenge("PR-02"),
    "PR-03": initialChallenge("PR-03"),
  }));
  const nextRequestId = useRef(0);
  const allocateRequestId = useCallback(() => ++nextRequestId.current, []);
  const updateChallenge = useCallback((id: ScenarioId, update: (prev: ByopScenarioState) => ByopScenarioState) => {
    setByopStates((prev) => ({ ...prev, [id]: update(prev[id]) }));
  }, []);

  useEffect(() => {
    lastVisit.current[scenarioId] = search;
  }, [scenarioId, search]);

  const screen = challenge ? "challenge" : search.step;
  const previous = useRef(screen);
  useEffect(() => {
    if (screen !== previous.current) {
      document.querySelector("h1")?.focus({ preventScroll: true });
      previous.current = screen;
    }
  }, [screen]);

  return (
    <>
      <a href="#review" className="skip-link visually-hidden">
        Skip to review
      </a>
      <header className="mast">
        <div className="wrap">
          <Link
            to="/"
            search={{ ...search, scenario: scenarioId, step: undefined, view: "arena" }}
            className="wordmark"
            aria-label="ProofRig case introduction"
          >
            <svg width="33" height="34" viewBox="0 0 33 34" fill="none" aria-hidden="true">
              <path fill="currentColor" fillRule="evenodd" d="M1 2h19a11 11 0 1 1 0 22h-6v8H7V17h13a4 4 0 1 0 0-8H1Z" />
              <path fill="var(--mark)" d="M1 12h16l-7 7H1Z" />
            </svg>
            ProofRig
          </Link>
          <span className="mast-context">Patch review</span>
          <label className="switch">
            <span>Case</span>
            <select
              aria-label="Switch case"
              value={scenarioId}
              onChange={(e) => {
                const id = SCENARIO_IDS.find((item) => item === e.target.value);
                if (id) {
                  const saved = lastVisit.current[id];
                  void navigate({
                    search: {
                      ...saved,
                      scenario: id,
                      view: challenge ? "byop" : "arena",
                    },
                  });
                }
              }}
            >
              {SCENARIOS.map((item) => (
                <option key={item.id} value={item.id}>
                  {item.id.slice(-2)}　{item.shortTitle}
                </option>
              ))}
            </select>
            <svg width="14" height="8" viewBox="0 0 14 8" fill="none" aria-hidden="true">
              <path d="m1 1 6 6 6-6" stroke="currentColor" strokeWidth="1.6" />
            </svg>
          </label>
        </div>
      </header>
      <main className="wrap" id="review" tabIndex={-1}>
        {challenge ? (
          <>
            <Link className="back" to="/" search={{ ...search, view: "arena" }}>
              ← Back to the review
            </Link>
            <ByopView
              key={scenarioId}
              scenario={scenario}
              state={byopStates[scenarioId]}
              allocateRequestId={allocateRequestId}
              onUpdateStateForScenario={updateChallenge}
            />
          </>
        ) : (
          <PatchReview
            key={scenarioId}
            scenario={scenario}
            flaggedIndices={flags[scenarioId] ?? []}
            onFlags={(indices) => setFlags((prev) => ({ ...prev, [scenarioId]: indices }))}
          />
        )}
      </main>
    </>
  );
}
