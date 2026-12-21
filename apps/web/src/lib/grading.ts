import type {
  DiffLine,
  ImplementationGrade,
  MetricPredicate,
  MutationGradeSummary,
  ScenarioFixture,
  ScheduleEvaluation,
  ScheduleRun,
  UserInvariantSelection,
} from "../data/schema";

export class FixtureValidationError extends Error {
  readonly issues: readonly string[];

  constructor(issues: readonly string[]) {
    super(`Invalid scenario fixture: ${issues.join("; ")}`);
    this.name = "FixtureValidationError";
    this.issues = issues;
  }
}

export interface DiffHunkHeader {
  readonly oldStart: number;
  readonly oldCount: number;
  readonly newStart: number;
  readonly newCount: number;
}

export interface ParsedUnifiedDiff {
  readonly issues: readonly string[];
  readonly addedLines: readonly string[];
  readonly hunkCount: number;
}

const HUNK_HEADER_RE = /^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@(?: .*)?$/;

export function parseHunkHeader(line: string): DiffHunkHeader | null {
  const match = HUNK_HEADER_RE.exec(line);
  if (!match) {
    return null;
  }
  const oldStart = Number(match[1]);
  const oldCount = match[2] !== undefined ? Number(match[2]) : 1;
  const newStart = Number(match[3]);
  const newCount = match[4] !== undefined ? Number(match[4]) : 1;
  if (
    !Number.isInteger(oldStart) ||
    !Number.isInteger(oldCount) ||
    !Number.isInteger(newStart) ||
    !Number.isInteger(newCount) ||
    oldStart < 0 ||
    oldCount < 0 ||
    newStart < 0 ||
    newCount < 0
  ) {
    return null;
  }
  return { oldStart, oldCount, newStart, newCount };
}

export function validateStructuredDiffLines(diffLines: readonly DiffLine[], label: string): string[] {
  const issues: string[] = [];
  let activeHeader: DiffHunkHeader | null = null;
  let seenOld = 0;
  let seenNew = 0;
  let hunkCount = 0;

  const finalizeHunk = () => {
    if (activeHeader === null) {
      return;
    }
    if (seenOld !== activeHeader.oldCount || seenNew !== activeHeader.newCount) {
      issues.push(
        `${label} hunk ${hunkCount} header (-${activeHeader.oldStart},${activeHeader.oldCount} +${activeHeader.newStart},${activeHeader.newCount}) does not match body counts (-${seenOld} +${seenNew})`,
      );
    }
  };

  for (const line of diffLines) {
    if (line.kind === "hunk") {
      finalizeHunk();
      hunkCount += 1;
      const parsed = parseHunkHeader(line.text);
      if (parsed === null) {
        issues.push(`${label} hunk ${hunkCount} has malformed header: ${line.text}`);
        activeHeader = null;
      } else {
        activeHeader = parsed;
      }
      seenOld = 0;
      seenNew = 0;
      continue;
    }

    if (activeHeader === null) {
      issues.push(`${label} contains diff line outside any hunk header`);
      continue;
    }

    if (line.kind === "context") {
      if (line.oldLineNo !== activeHeader.oldStart + seenOld) {
        issues.push(
          `${label} hunk ${hunkCount} context oldLineNo expected ${activeHeader.oldStart + seenOld}, got ${String(line.oldLineNo)}`,
        );
      }
      if (line.newLineNo !== activeHeader.newStart + seenNew) {
        issues.push(
          `${label} hunk ${hunkCount} context newLineNo expected ${activeHeader.newStart + seenNew}, got ${String(line.newLineNo)}`,
        );
      }
      seenOld += 1;
      seenNew += 1;
    } else if (line.kind === "remove") {
      if (line.oldLineNo !== activeHeader.oldStart + seenOld) {
        issues.push(
          `${label} hunk ${hunkCount} remove oldLineNo expected ${activeHeader.oldStart + seenOld}, got ${String(line.oldLineNo)}`,
        );
      }
      if (line.newLineNo !== null) {
        issues.push(`${label} hunk ${hunkCount} remove line must have null newLineNo`);
      }
      seenOld += 1;
    } else {
      if (line.newLineNo !== activeHeader.newStart + seenNew) {
        issues.push(
          `${label} hunk ${hunkCount} add newLineNo expected ${activeHeader.newStart + seenNew}, got ${String(line.newLineNo)}`,
        );
      }
      if (line.oldLineNo !== null) {
        issues.push(`${label} hunk ${hunkCount} add line must have null oldLineNo`);
      }
      seenNew += 1;
    }
  }

  finalizeHunk();
  if (hunkCount === 0) {
    issues.push(`${label} must contain at least one hunk header`);
  }
  return issues;
}

type DiffParseState = "await_old_header" | "await_new_header" | "await_hunk" | "in_hunk" | "await_next";

const GIT_FILE_METADATA_PREFIXES: readonly string[] = [
  "index ",
  "new file mode ",
  "deleted file mode ",
  "old mode ",
  "new mode ",
  "similarity index ",
  "dissimilarity index ",
  "rename from ",
  "rename to ",
  "copy from ",
  "copy to ",
];

function isGitFileMetadata(line: string): boolean {
  return GIT_FILE_METADATA_PREFIXES.some((prefix) => line.startsWith(prefix));
}

export function parseUnifiedDiffText(rawDiff: string): ParsedUnifiedDiff {
  const issues: string[] = [];
  const addedLines: string[] = [];
  const normalized = rawDiff.replace(/\r\n/g, "\n");
  const lines = normalized.split("\n");
  // Drop a single trailing empty line after the final newline.
  if (lines.length > 0 && lines[lines.length - 1] === "") {
    lines.pop();
  }

  let state: DiffParseState = "await_old_header";
  let hunkCount = 0;
  let remainingOld = 0;
  let remainingNew = 0;
  let inFileSection = false;
  let fileHasHunk = false;

  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i] ?? "";
    const lineNum = i + 1;

    switch (state) {
      case "await_old_header": {
        if (line === "") {
          break;
        }
        if (line.startsWith("diff --git ")) {
          if (inFileSection && !fileHasHunk) {
            issues.push(`Previous file section before line ${lineNum} is missing headers or hunks.`);
          }
          inFileSection = true;
          fileHasHunk = false;
          break;
        }
        if (isGitFileMetadata(line)) {
          inFileSection = true;
          fileHasHunk = false;
          break;
        }
        if (line.startsWith("--- ") && line.length > 4) {
          inFileSection = true;
          fileHasHunk = false;
          state = "await_new_header";
          break;
        }
        if (line.startsWith("@@")) {
          issues.push(`Hunk header at line ${lineNum} appeared before --- / +++ file headers.`);
          break;
        }
        issues.push(`Expected --- file header at line ${lineNum}.`);
        break;
      }

      case "await_new_header": {
        if (line.startsWith("+++ ") && line.length > 4) {
          state = "await_hunk";
          break;
        }
        issues.push(`Expected +++ file header at line ${lineNum}.`);
        state = "await_old_header";
        break;
      }

      case "await_hunk": {
        if (line.startsWith("@@")) {
          hunkCount += 1;
          fileHasHunk = true;
          const parsed = parseHunkHeader(line);
          if (parsed === null) {
            issues.push(`Malformed hunk header at line ${lineNum}: ${line}`);
            break;
          }
          remainingOld = parsed.oldCount;
          remainingNew = parsed.newCount;
          state = remainingOld === 0 && remainingNew === 0 ? "await_next" : "in_hunk";
          break;
        }
        issues.push(`Expected @@ hunk header after file headers at line ${lineNum}.`);
        break;
      }

      case "in_hunk": {
        if (line === "\\ No newline at end of file") {
          break;
        }
        // Parse every line strictly as hunk body while counts remain, even lines starting with "--- " or "+++ ".
        if (line.startsWith("+")) {
          if (remainingNew <= 0) {
            issues.push(`Hunk ${hunkCount} has extra added line at line ${lineNum}.`);
          } else {
            remainingNew -= 1;
            addedLines.push(line.slice(1));
          }
        } else if (line.startsWith("-")) {
          if (remainingOld <= 0) {
            issues.push(`Hunk ${hunkCount} has extra removed line at line ${lineNum}.`);
          } else {
            remainingOld -= 1;
          }
        } else if (line.startsWith(" ")) {
          if (remainingOld <= 0 || remainingNew <= 0) {
            issues.push(`Hunk ${hunkCount} has extra context line at line ${lineNum}.`);
          } else {
            remainingOld -= 1;
            remainingNew -= 1;
          }
        } else {
          issues.push(`Invalid hunk body prefix at line ${lineNum}.`);
          // Force exit from stuck hunk without silently treating garbage as headers.
          remainingOld = 0;
          remainingNew = 0;
        }

        if (remainingOld === 0 && remainingNew === 0) {
          state = "await_next";
        }
        break;
      }

      case "await_next": {
        if (line === "\\ No newline at end of file") {
          break;
        }
        if (line === "") {
          state = "await_old_header";
          break;
        }
        if (line.startsWith("diff --git ")) {
          inFileSection = true;
          fileHasHunk = false;
          state = "await_old_header";
          break;
        }
        if (isGitFileMetadata(line)) {
          inFileSection = true;
          fileHasHunk = false;
          state = "await_old_header";
          break;
        }
        if (line.startsWith("--- ") && line.length > 4) {
          inFileSection = true;
          fileHasHunk = false;
          state = "await_new_header";
          break;
        }
        if (line.startsWith("@@")) {
          hunkCount += 1;
          fileHasHunk = true;
          const parsed = parseHunkHeader(line);
          if (parsed === null) {
            issues.push(`Malformed hunk header at line ${lineNum}: ${line}`);
            break;
          }
          remainingOld = parsed.oldCount;
          remainingNew = parsed.newCount;
          state = remainingOld === 0 && remainingNew === 0 ? "await_next" : "in_hunk";
          break;
        }
        issues.push(`Unexpected line ${lineNum} after completed hunk (counts already exhausted).`);
        break;
      }

      default: {
        const unreachable: never = state;
        throw new Error(`Unsupported diff parse state: ${String(unreachable)}`);
      }
    }
  }

  if (state === "await_new_header") {
    issues.push("Unified diff ended after --- header without matching +++ header.");
  } else if (state === "await_hunk" || (inFileSection && !fileHasHunk)) {
    issues.push("File section ended without file headers and a valid @@ hunk header.");
  } else if (state === "in_hunk" && (remainingOld > 0 || remainingNew > 0)) {
    issues.push(`Hunk ${hunkCount} ended early with ${remainingOld} old and ${remainingNew} new lines remaining.`);
  }

  if (hunkCount === 0 && !issues.some((msg) => msg.includes("valid @@ hunk header"))) {
    issues.push("Unified diff must contain at least one valid @@ hunk header.");
  }

  return { issues, addedLines, hunkCount };
}

export function validateUnifiedDiffText(rawDiff: string): string[] {
  return [...parseUnifiedDiffText(rawDiff).issues];
}

function assertUniqueIds(items: readonly { readonly id: string }[], label: string, issues: string[]): Set<string> {
  const seen = new Set<string>();
  for (const item of items) {
    if (seen.has(item.id)) {
      issues.push(`Duplicate ${label} id: ${item.id}`);
    }
    seen.add(item.id);
  }
  return seen;
}

function isPredicateApplicable(predicate: MetricPredicate, scheduleId: string, gatedIds: ReadonlySet<string>): boolean {
  if (predicate.scheduleScope === "standard_only" && gatedIds.has(scheduleId)) {
    return false;
  }
  if (predicate.scheduleScope === "withheld_only" && !gatedIds.has(scheduleId)) {
    return false;
  }
  return true;
}

function validatePredicateTarget(scenarioId: string, ruleId: string, pred: MetricPredicate, issues: string[]): void {
  const targetFlags =
    (pred.useThreshold === true ? 1 : 0) + (pred.metricRef !== undefined ? 1 : 0) + (pred.value !== undefined ? 1 : 0);

  if (targetFlags !== 1) {
    issues.push(
      `${scenarioId} rule ${ruleId} predicate on "${pred.metric}" must specify exactly one comparison target (value, metricRef, or useThreshold)`,
    );
    return;
  }
  if (pred.value !== undefined && !Number.isFinite(pred.value)) {
    issues.push(`${scenarioId} rule ${ruleId} predicate on "${pred.metric}" has non-finite value`);
  }
  if (pred.op === "eq_metric" && pred.metricRef === undefined) {
    issues.push(`${scenarioId} rule ${ruleId} eq_metric predicate on "${pred.metric}" requires metricRef`);
  }
}

export function validateScenarioFixture(scenario: ScenarioFixture): readonly string[] {
  const issues: string[] = [];

  if (scenario.schemaVersion !== 1) {
    issues.push(`Unsupported schemaVersion: ${String(scenario.schemaVersion)}`);
  }

  assertUniqueIds(scenario.probes, "probe", issues);
  assertUniqueIds(scenario.invariants, "invariant", issues);
  assertUniqueIds(scenario.implementations, "implementation", issues);
  assertUniqueIds(scenario.chart.series, "chart series", issues);

  if (
    !Number.isFinite(scenario.threshold.min) ||
    !Number.isFinite(scenario.threshold.max) ||
    !Number.isFinite(scenario.threshold.step) ||
    !Number.isFinite(scenario.threshold.defaultValue) ||
    scenario.threshold.min >= scenario.threshold.max ||
    scenario.threshold.step <= 0 ||
    scenario.threshold.defaultValue < scenario.threshold.min ||
    scenario.threshold.defaultValue > scenario.threshold.max
  ) {
    issues.push(`Invalid threshold bounds for ${scenario.id}`);
  }

  const defectiveCount = scenario.implementations.filter((impl) => !impl.expectedSafe).length;
  const validCount = scenario.implementations.filter((impl) => impl.expectedSafe).length;
  if (defectiveCount === 0) {
    issues.push(`${scenario.id} must include at least one defective implementation`);
  }
  if (validCount === 0) {
    issues.push(`${scenario.id} must include at least one valid implementation`);
  }

  const firstImpl = scenario.implementations[0];
  const expectedSchedules = firstImpl ? firstImpl.runs.map((r) => r.scheduleId) : [];
  if (expectedSchedules.length === 0) {
    issues.push(`${scenario.id} implementations must contain at least one schedule run`);
  }

  const expectedScheduleSet = new Set(expectedSchedules);
  if (expectedScheduleSet.size !== expectedSchedules.length) {
    issues.push(`${scenario.id} baseline implementation contains duplicate scheduleIds`);
  }

  const gatedIds = new Set<string>();
  for (const rule of scenario.invariants) {
    if (rule.kind === "schedule_gate") {
      if (rule.gatedScheduleId === undefined || rule.gatedScheduleId.trim().length === 0) {
        issues.push(`${scenario.id} schedule_gate rule ${rule.id} must specify gatedScheduleId`);
      } else {
        gatedIds.add(rule.gatedScheduleId);
        if (!expectedScheduleSet.has(rule.gatedScheduleId)) {
          issues.push(`${scenario.id} gates unknown scheduleId: ${rule.gatedScheduleId}`);
        }
      }
    } else if (rule.kind === "metric_check") {
      if (rule.predicates.length === 0) {
        issues.push(`${scenario.id} metric_check rule ${rule.id} must specify at least one predicate`);
      }
      for (const pred of rule.predicates) {
        validatePredicateTarget(scenario.id, rule.id, pred, issues);
      }
      for (const pred of rule.relaxedPredicates ?? []) {
        validatePredicateTarget(scenario.id, rule.id, pred, issues);
      }
    } else {
      const unreachable: never = rule.kind;
      issues.push(`${scenario.id} rule ${rule.id} has unknown kind: ${String(unreachable)}`);
    }

    if (rule.signalMatchers.length === 0) {
      issues.push(`${scenario.id} rule ${rule.id} must specify at least one signal matcher`);
    }
    for (const matcher of rule.signalMatchers) {
      if (matcher.pattern.trim().length === 0) {
        issues.push(`${scenario.id} rule ${rule.id} has empty signal regex`);
        continue;
      }
      try {
        const compiled = new RegExp(matcher.pattern, matcher.flags);
        if (
          compiled.test("") ||
          compiled.test("def check(t):\n    return True\n") ||
          compiled.test("def check(t):\n    return t.unrelated == 0\n") ||
          compiled.test("t.unrelated") ||
          compiled.test("xyz123")
        ) {
          issues.push(`${scenario.id} rule ${rule.id} signal regex is overly broad: ${matcher.pattern}`);
        }
      } catch {
        issues.push(`${scenario.id} rule ${rule.id} has invalid signal regex: ${matcher.pattern}`);
      }
    }
  }

  for (const impl of scenario.implementations) {
    const runIds = new Set<string>();
    for (const run of impl.runs) {
      if (runIds.has(run.scheduleId)) {
        issues.push(`${scenario.id} ${impl.id} duplicates schedule ${run.scheduleId}`);
      }
      runIds.add(run.scheduleId);

      for (const rule of scenario.invariants) {
        if (rule.kind === "schedule_gate") {
          continue;
        }
        const allPredicates = [...rule.predicates, ...(rule.relaxedPredicates ?? [])];
        for (const pred of allPredicates) {
          if (!isPredicateApplicable(pred, run.scheduleId, gatedIds)) {
            continue;
          }
          const metricVal = run.metrics[pred.metric];
          if (metricVal === undefined || metricVal === null || !Number.isFinite(metricVal)) {
            issues.push(
              `${scenario.id} ${impl.id}/${run.scheduleId} missing required metric "${pred.metric}" for rule ${rule.id}`,
            );
          }
          if (pred.metricRef !== undefined) {
            const refVal = run.metrics[pred.metricRef];
            if (refVal === undefined || refVal === null || !Number.isFinite(refVal)) {
              issues.push(
                `${scenario.id} ${impl.id}/${run.scheduleId} missing required metricRef "${pred.metricRef}" for rule ${rule.id}`,
              );
            }
          }
        }
      }
    }

    if (runIds.size !== expectedScheduleSet.size) {
      issues.push(
        `${scenario.id} ${impl.id} has incomplete schedule coverage (${runIds.size}/${expectedScheduleSet.size})`,
      );
    } else {
      for (const schedId of expectedScheduleSet) {
        if (!runIds.has(schedId)) {
          issues.push(`${scenario.id} ${impl.id} is missing schedule ${schedId}`);
        }
      }
    }
  }

  const { chart } = scenario;
  if (chart.xValues.length < 2) {
    issues.push(`${scenario.id} chart requires at least 2 xValues`);
  }
  if (chart.yMax <= chart.yMin) {
    issues.push(`${scenario.id} chart yMax must exceed yMin`);
  }
  if (chart.pointNotes.length !== chart.xValues.length) {
    issues.push(`${scenario.id} chart pointNotes length must match xValues length`);
  }
  for (const series of chart.series) {
    if (series.points.length !== chart.xValues.length) {
      issues.push(`${scenario.id} chart series ${series.id} length must match xValues length`);
    }
  }
  for (const marker of chart.markers) {
    if (!Number.isInteger(marker.index) || marker.index < 0 || marker.index >= chart.xValues.length) {
      issues.push(`${scenario.id} chart marker index out of bounds: ${String(marker.index)}`);
    }
  }

  issues.push(...validateStructuredDiffLines(scenario.diffLines, `${scenario.id} diffLines`));
  issues.push(
    ...validateUnifiedDiffText(scenario.samplePatchDiff).map((msg) => `${scenario.id} samplePatchDiff: ${msg}`),
  );

  return issues;
}

function evaluatePredicate(
  predicate: MetricPredicate,
  run: ScheduleRun,
  thresholdValue: number,
  gatedIds: ReadonlySet<string>,
): boolean {
  if (!isPredicateApplicable(predicate, run.scheduleId, gatedIds)) {
    return true;
  }

  const rawValue = run.metrics[predicate.metric];
  // Fail-closed: missing or null measurements on applicable schedules always fail.
  if (rawValue === undefined || rawValue === null || !Number.isFinite(rawValue)) {
    return false;
  }

  let target: number | undefined;
  if (predicate.useThreshold) {
    target = thresholdValue;
  } else if (predicate.metricRef !== undefined) {
    const refVal = run.metrics[predicate.metricRef];
    if (refVal === undefined || refVal === null || !Number.isFinite(refVal)) {
      return false;
    }
    target = refVal;
  } else {
    target = predicate.value;
  }

  if (target === undefined || !Number.isFinite(target)) {
    return false;
  }

  switch (predicate.op) {
    case "eq":
    case "eq_metric":
      return rawValue === target;
    case "lt":
      return rawValue < target;
    case "lte":
      return rawValue <= target;
    case "gt":
      return rawValue > target;
    case "gte":
      return rawValue >= target;
    default: {
      const unreachable: never = predicate.op;
      throw new Error(`Unsupported operator: ${String(unreachable)}`);
    }
  }
}

export function getDefaultSelection(scenario: ScenarioFixture): UserInvariantSelection {
  return {
    enabledRuleIds: scenario.invariants.filter((rule) => rule.defaultEnabled).map((rule) => rule.id),
    thresholdValue: scenario.threshold.defaultValue,
  };
}

export function getFullSelection(scenario: ScenarioFixture): UserInvariantSelection {
  return {
    enabledRuleIds: scenario.invariants.map((rule) => rule.id),
    thresholdValue: scenario.threshold.defaultValue,
  };
}

export function selectionsEqual(a: UserInvariantSelection, b: UserInvariantSelection): boolean {
  if (a.thresholdValue !== b.thresholdValue) {
    return false;
  }
  if (a.enabledRuleIds.length !== b.enabledRuleIds.length) {
    return false;
  }
  const aSet = new Set(a.enabledRuleIds);
  return b.enabledRuleIds.every((id) => aSet.has(id));
}

export function gradeInvariantSelection(
  scenario: ScenarioFixture,
  selection: UserInvariantSelection,
): MutationGradeSummary {
  const fixtureIssues = validateScenarioFixture(scenario);
  if (fixtureIssues.length > 0) {
    throw new FixtureValidationError(fixtureIssues);
  }
  if (
    !Number.isFinite(selection.thresholdValue) ||
    selection.thresholdValue < scenario.threshold.min ||
    selection.thresholdValue > scenario.threshold.max
  ) {
    throw new FixtureValidationError([
      `Threshold ${String(selection.thresholdValue)} is outside [${scenario.threshold.min}, ${scenario.threshold.max}]`,
    ]);
  }

  const enabledSet = new Set(selection.enabledRuleIds);
  const gatedScheduleIds = new Set<string>();
  const skippedScheduleIds = new Set<string>();

  for (const rule of scenario.invariants) {
    if (rule.kind === "schedule_gate" && rule.gatedScheduleId !== undefined) {
      gatedScheduleIds.add(rule.gatedScheduleId);
      if (!enabledSet.has(rule.id)) {
        skippedScheduleIds.add(rule.gatedScheduleId);
      }
    }
  }

  const falseApprovals: string[] = [];
  const falseRejections: string[] = [];
  const implementationGrades: ImplementationGrade[] = [];
  let defectsCaught = 0;
  let defectsTotal = 0;
  let validAccepted = 0;
  let validTotal = 0;

  for (const impl of scenario.implementations) {
    const scheduleResults: ScheduleEvaluation[] = [];
    let approvedBySpec = true;

    for (const run of impl.runs) {
      if (skippedScheduleIds.has(run.scheduleId)) {
        scheduleResults.push({
          scheduleId: run.scheduleId,
          scheduleLabel: run.scheduleLabel,
          skipped: true,
          passed: true,
          failedRuleIds: [],
        });
        continue;
      }

      const failedRuleIds: string[] = [];
      for (const rule of scenario.invariants) {
        if (rule.kind === "schedule_gate") {
          continue;
        }
        const activePredicates = enabledSet.has(rule.id) ? rule.predicates : (rule.relaxedPredicates ?? []);
        const rulePassed = activePredicates.every((pred) =>
          evaluatePredicate(pred, run, selection.thresholdValue, gatedScheduleIds),
        );
        if (!rulePassed) {
          failedRuleIds.push(rule.id);
        }
      }

      const runPassed = failedRuleIds.length === 0;
      if (!runPassed) {
        approvedBySpec = false;
      }

      scheduleResults.push({
        scheduleId: run.scheduleId,
        scheduleLabel: run.scheduleLabel,
        skipped: false,
        passed: runPassed,
        failedRuleIds,
      });
    }

    let outcome: ImplementationGrade["outcome"];
    if (impl.expectedSafe) {
      validTotal += 1;
      if (approvedBySpec) {
        validAccepted += 1;
        outcome = "accepted";
      } else {
        falseRejections.push(impl.id);
        outcome = "false_rejection";
      }
    } else {
      defectsTotal += 1;
      if (approvedBySpec) {
        falseApprovals.push(impl.id);
        outcome = "false_approval";
      } else {
        defectsCaught += 1;
        outcome = "caught";
      }
    }

    implementationGrades.push({
      implId: impl.id,
      implLabel: impl.label,
      expectedSafe: impl.expectedSafe,
      approvedBySpec,
      outcome,
      scheduleResults,
    });
  }

  return {
    scenarioId: scenario.id,
    passed: falseApprovals.length === 0 && falseRejections.length === 0,
    defectsCaught,
    defectsTotal,
    validAccepted,
    validTotal,
    falseApprovals,
    falseRejections,
    implementationGrades,
  };
}

export function pluralize(count: number, singular: string, plural?: string): string {
  return count === 1 ? singular : (plural ?? `${singular}s`);
}
