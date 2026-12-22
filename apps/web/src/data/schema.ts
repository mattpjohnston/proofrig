export const SCENARIO_IDS = ["PR-01", "PR-02", "PR-03"] as const;

export type ScenarioId = (typeof SCENARIO_IDS)[number];

export type ViewMode = "arena" | "byop";

export type FixtureSource = "live-engine" | "preview-fixture";

export type Severity = "ok" | "warn" | "fail";

export type CueLabel =
  | "PASS"
  | "FAIL"
  | "ORPHAN"
  | "DUP"
  | "5XX"
  | "SLOW"
  | "OOM"
  | "LEAK"
  | "CORRUPT"
  | "STALL"
  | "WARN"
  | "INFO";

export interface DiffLine {
  readonly kind: "hunk" | "context" | "add" | "remove";
  readonly oldLineNo: number | null;
  readonly newLineNo: number | null;
  readonly text: string;
  readonly postReplayNote?: string;
  readonly featured?: boolean;
}

export interface ProbeReading {
  readonly label: string;
  readonly value: string;
  readonly unit?: string;
  readonly severity: Severity;
  readonly cue: CueLabel;
}

export interface ProbeTraceRow {
  readonly id: string;
  readonly timeMs: number;
  readonly actor: string;
  readonly event: string;
  readonly status: string;
  readonly severity: Severity;
  readonly cue: CueLabel;
  readonly summary: string;
  readonly evidence: readonly string[];
}

export interface ProbeDefinition {
  readonly id: string;
  readonly label: string;
  readonly command: string;
  readonly description: string;
  readonly readings: readonly ProbeReading[];
  readonly traceRows: readonly ProbeTraceRow[];
}

export interface ChartSeries {
  readonly id: string;
  readonly label: string;
  readonly strokeRole: "ink" | "cobalt" | "amber" | "crimson";
  readonly dashed: boolean;
  readonly points: readonly (number | null)[];
}

export interface ChartMarker {
  readonly index: number;
  readonly label: string;
  readonly cue: CueLabel;
}

export interface ReplayChartSpec {
  readonly title: string;
  readonly subtitle: string;
  readonly xLabel: string;
  readonly xUnit: string;
  readonly xValues: readonly number[];
  readonly yLabel: string;
  readonly yUnit: string;
  readonly yMin: number;
  readonly yMax: number;
  readonly threshold?: {
    readonly label: string;
    readonly value: number;
  };
  readonly markers: readonly ChartMarker[];
  readonly series: readonly ChartSeries[];
  readonly pointNotes: readonly string[];
}

export type MetricCheckOp = "eq" | "lt" | "lte" | "gt" | "gte" | "eq_metric";

export interface MetricPredicate {
  readonly metric: string;
  readonly op: MetricCheckOp;
  readonly value?: number;
  readonly metricRef?: string;
  readonly useThreshold?: boolean;
  readonly scheduleScope?: "all" | "standard_only" | "withheld_only";
}

export interface InvariantRule {
  readonly id: string;
  readonly label: string;
  readonly predicateCode: string;
  readonly description: string;
  readonly defaultEnabled: boolean;
  readonly kind: "metric_check" | "schedule_gate";
  readonly gatedScheduleId?: string;
  readonly predicates: readonly MetricPredicate[];
  readonly relaxedPredicates?: readonly MetricPredicate[];
  readonly relaxedDescription?: string;
}

export interface ThresholdConfig {
  readonly id: string;
  readonly label: string;
  readonly unit: string;
  readonly min: number;
  readonly max: number;
  readonly step: number;
  readonly defaultValue: number;
  readonly description: string;
}

export interface TelemetryMetricColumn {
  readonly key: string;
  readonly label: string;
  readonly shortLabel: string;
  readonly format: "int" | "ms" | "pct" | "gbps" | "ratio_total";
  readonly unit?: string;
}

export interface ScheduleRun {
  readonly scheduleId: string;
  readonly scheduleLabel: string;
  readonly isWithheld: boolean;
  readonly metrics: Readonly<Record<string, number | null>>;
  readonly cues: readonly CueLabel[];
}

export interface ImplementationRecord {
  readonly id: string;
  readonly label: string;
  readonly expectedSafe: boolean;
  readonly failure?: string;
  readonly shortMechanism: string;
  readonly runs: readonly ScheduleRun[];
}

export interface ArchitectureComparison {
  readonly id: string;
  readonly name: string;
  readonly strategy: string;
  readonly primaryMetricLabel: string;
  readonly primaryMetricValue: string;
  readonly secondaryMetrics: readonly { readonly label: string; readonly value: string }[];
  readonly strengths: readonly string[];
  readonly tradeoffs: readonly string[];
}

export interface CausalBreakdownData {
  readonly heading: string;
  readonly summary: string;
  readonly paragraphs: readonly string[];
  readonly blindAgentFinding?: string;
  readonly architectures: readonly [ArchitectureComparison, ArchitectureComparison];
}

export interface TestPlan extends UserInvariantSelection {
  readonly title: string;
  readonly description: string;
}

export interface ScenarioFixture {
  readonly schemaVersion: 1;
  readonly id: ScenarioId;
  readonly code: ScenarioId;
  readonly shortTitle: string;
  readonly title: string;
  readonly domain: string;
  readonly source: FixtureSource;
  readonly sourceLabel: string;
  readonly probeCaptureLabel: string;
  readonly sourceNote: string;
  readonly briefing: string;
  readonly investigate: string;
  readonly finding: string;
  readonly change: string;
  readonly clues: readonly { readonly traceId: string; readonly title: string; readonly detail: string }[];
  readonly prTitle: string;
  readonly prBranch: string;
  readonly prFilePath: string;
  readonly prUnitTestNote: string;
  readonly diffLines: readonly DiffLine[];
  readonly probes: readonly ProbeDefinition[];
  readonly chart: ReplayChartSpec;
  readonly threshold: ThresholdConfig;
  readonly planContext: string;
  readonly plans: readonly [TestPlan, TestPlan, TestPlan];
  readonly invariants: readonly InvariantRule[];
  readonly metricColumns: readonly TelemetryMetricColumn[];
  readonly implementations: readonly ImplementationRecord[];
  readonly causal: CausalBreakdownData;
  readonly sampleStarterSpecPy: string;
  readonly samplePassingSpecPy: string;
  readonly samplePatchDiff: string;
}

export interface UserInvariantSelection {
  readonly enabledRuleIds: readonly string[];
  readonly thresholdValue: number;
}

export type ImplOutcomeKind = "caught" | "false_approval" | "accepted" | "false_rejection";

export interface ScheduleEvaluation {
  readonly scheduleId: string;
  readonly scheduleLabel: string;
  readonly skipped: boolean;
  readonly passed: boolean;
  readonly failedRuleIds: readonly string[];
}

export interface ImplementationGrade {
  readonly implId: string;
  readonly implLabel: string;
  readonly expectedSafe: boolean;
  readonly approvedBySpec: boolean;
  readonly outcome: ImplOutcomeKind;
  readonly scheduleResults: readonly ScheduleEvaluation[];
}

export interface MutationGradeSummary {
  readonly scenarioId: ScenarioId;
  readonly passed: boolean;
  readonly defectsCaught: number;
  readonly defectsTotal: number;
  readonly validAccepted: number;
  readonly validTotal: number;
  readonly falseApprovals: readonly string[];
  readonly falseRejections: readonly string[];
  readonly implementationGrades: readonly ImplementationGrade[];
}

export interface PublicProbesExport {
  readonly schemaVersion: 1;
  readonly scenarioId: ScenarioId;
  readonly title: string;
  readonly source: FixtureSource;
  readonly probeCaptureLabel: string;
  readonly threshold: ThresholdConfig;
  readonly observableColumns: readonly TelemetryMetricColumn[];
  readonly probes: readonly ProbeDefinition[];
}
