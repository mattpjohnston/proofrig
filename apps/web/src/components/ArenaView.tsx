import type { ScenarioFixture, UserInvariantSelection } from "../data/schema";
import { gradeInvariantSelection, selectionsEqual } from "../lib/grading";
import { CausalBreakdown } from "./CausalBreakdown";
import { DiffInspector } from "./DiffInspector";
import { InvariantBuilder, ReplayMatrix } from "./InvariantReplay";
import { ProbeConsole } from "./ProbeConsole";
import { ReplayChart } from "./ReplayChart";

export interface ArenaScenarioState {
  readonly flaggedIndices: readonly number[];
  readonly draftSelection: UserInvariantSelection;
  readonly evaluatedSelection: UserInvariantSelection | null;
  readonly debriefRevealed: boolean;
}

interface ArenaViewProps {
  readonly scenario: ScenarioFixture;
  readonly state: ArenaScenarioState;
  readonly onToggleFlag: (lineIndex: number) => void;
  readonly onClearFlags: () => void;
  readonly onToggleRule: (ruleId: string) => void;
  readonly onThresholdChange: (nextVal: number) => void;
  readonly onRunReplay: () => void;
  readonly onReset: () => void;
  readonly onEnableAll: () => void;
  readonly onToggleDebrief: () => void;
}

export function ArenaView({
  scenario,
  state,
  onToggleFlag,
  onClearFlags,
  onToggleRule,
  onThresholdChange,
  onRunReplay,
  onReset,
  onEnableAll,
  onToggleDebrief,
}: ArenaViewProps) {
  const hasRun = state.evaluatedSelection !== null;
  const isDirty = state.evaluatedSelection !== null && !selectionsEqual(state.draftSelection, state.evaluatedSelection);
  const grade = state.evaluatedSelection !== null ? gradeInvariantSelection(scenario, state.evaluatedSelection) : null;

  return (
    <div className="arena-stack">
      <div className="arena-grid">
        <div className="arena-col">
          <DiffInspector
            scenario={scenario}
            flaggedIndices={state.flaggedIndices}
            revealNotes={hasRun}
            onToggleFlag={onToggleFlag}
            onClearFlags={onClearFlags}
          />
          <ReplayChart scenario={scenario} activeThresholdValue={state.draftSelection.thresholdValue} />
        </div>

        <div className="arena-col">
          <ProbeConsole scenario={scenario} />
          <InvariantBuilder
            scenario={scenario}
            selection={state.draftSelection}
            hasRun={hasRun}
            isDirty={isDirty}
            onToggleRule={onToggleRule}
            onThresholdChange={onThresholdChange}
            onRunReplay={onRunReplay}
            onReset={onReset}
            onEnableAll={onEnableAll}
          />
        </div>
      </div>

      <ReplayMatrix
        scenario={scenario}
        hasRun={hasRun}
        isDirty={isDirty}
        evaluatedSelection={state.evaluatedSelection}
        grade={grade}
      />

      <CausalBreakdown scenario={scenario} revealed={state.debriefRevealed} onToggleReveal={onToggleDebrief} />
    </div>
  );
}
