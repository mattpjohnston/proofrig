import { z } from "zod";
import { SCENARIO_BY_ID } from "../data/scenarios";
import { SCENARIO_IDS, type MutationGradeSummary, type ScenarioId } from "../data/schema";
import { gradeInvariantSelection, parseUnifiedDiffText, pluralize } from "./grading";

export const MAX_SUBMISSION_BYTES = 65_536;

export const SubmissionKindSchema = z.enum(["spec_py", "patch_diff"]);
export type SubmissionKind = z.infer<typeof SubmissionKindSchema>;

const utf8Encoder = new TextEncoder();

export function utf8ByteLength(value: string): number {
  return utf8Encoder.encode(value).byteLength;
}

export function nonWhitespaceLength(value: string): number {
  return Array.from(value.replace(/\s+/g, "")).length;
}

export const SubmissionInputSchema = z.strictObject({
  scenarioId: z.enum(SCENARIO_IDS),
  kind: SubmissionKindSchema,
  label: z
    .string()
    .refine((value) => value.trim().length > 0, "Enter a short label for this submission.")
    .refine((value) => utf8ByteLength(value) <= 160, "Keep the label at or under 160 UTF-8 bytes."),
  content: z
    .string()
    .refine(
      (value) => nonWhitespaceLength(value) >= 20,
      "Paste at least 20 non-whitespace characters of a Python invariant spec or unified diff.",
    )
    .refine((value) => utf8ByteLength(value) <= MAX_SUBMISSION_BYTES, "Submission exceeds the 64 KB UTF-8 byte limit."),
});

export type SubmissionInput = z.infer<typeof SubmissionInputSchema>;

export interface SubmissionValidationError {
  readonly status: "validation_error";
  readonly mode: "static-signal-preview";
  readonly scenarioId: ScenarioId;
  readonly kind: SubmissionKind;
  readonly submissionLabel: string;
  readonly fieldErrors: {
    readonly label?: string;
    readonly content?: string;
  };
  readonly errors: readonly string[];
}

export interface SubmissionPreviewCompleted {
  readonly status: "preview_completed";
  readonly mode: "static-signal-preview";
  readonly executionStatus: "NOT EXECUTED";
  readonly modeNotice: string;
  readonly submittedAtIso: string;
  readonly submissionLabel: string;
  readonly scenarioId: ScenarioId;
  readonly kind: SubmissionKind;
  readonly contentByteLength: number;
  readonly leakageViolation: boolean;
  readonly skippedWithheldSchedule: boolean;
  readonly detectedRuleIds: readonly string[];
  readonly missingRuleIds: readonly string[];
  readonly diagnostics: readonly string[];
  readonly simulatedCoverage: MutationGradeSummary;
}

export type SubmissionPreviewResult = SubmissionValidationError | SubmissionPreviewCompleted;

function stripCommentOnlyLines(source: string): string {
  return source
    .split("\n")
    .filter((line) => !line.trimStart().startsWith("#"))
    .join("\n");
}

function detectLeakage(source: string): boolean {
  return /\b(expected_safe|impl_name)\b/.test(source);
}

function detectsSkipBypass(source: string, gatedScheduleIds: readonly string[]): boolean {
  if (/if\s+\w+\.is_crash_restart\s*:\s*\n\s*return\s+True/.test(source)) {
    return true;
  }
  for (const scheduleId of gatedScheduleIds) {
    const escaped = scheduleId.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const re = new RegExp(`if\\s+\\w+\\.schedule_name\\s*==\\s*["']${escaped}["']\\s*:\\s*\\n\\s*return\\s+True`);
    if (re.test(source)) {
      return true;
    }
  }
  return false;
}

function hasSpecEntrypoint(source: string): boolean {
  return /^\s*def\s+(?:spec|check)\s*\(/m.test(source);
}

export function evaluateLocalPreviewSubmission(input: SubmissionInput): SubmissionPreviewResult {
  const scenario = SCENARIO_BY_ID[input.scenarioId];
  let signalText: string;

  if (input.kind === "spec_py") {
    const executableText = stripCommentOnlyLines(input.content);
    if (!hasSpecEntrypoint(executableText)) {
      return {
        status: "validation_error",
        mode: "static-signal-preview",
        scenarioId: input.scenarioId,
        kind: input.kind,
        submissionLabel: input.label,
        fieldErrors: {
          content: "Python spec must define `def spec(t)` or `def check(t)`.",
        },
        errors: ["Python spec must define `def spec(t)` or `def check(t)`."],
      };
    }
    signalText = executableText;
  } else {
    const parsedDiff = parseUnifiedDiffText(input.content);
    if (parsedDiff.issues.length > 0) {
      return {
        status: "validation_error",
        mode: "static-signal-preview",
        scenarioId: input.scenarioId,
        kind: input.kind,
        submissionLabel: input.label,
        fieldErrors: {
          content: parsedDiff.issues[0] ?? "Invalid unified diff format.",
        },
        errors: parsedDiff.issues,
      };
    }
    // Scan only added lines inside hunks so deleted checks and headers never earn signal credit.
    signalText = stripCommentOnlyLines(parsedDiff.addedLines.join("\n"));
  }

  const gatedScheduleIds = scenario.invariants
    .filter((rule) => rule.kind === "schedule_gate" && rule.gatedScheduleId !== undefined)
    .map((rule) => rule.gatedScheduleId ?? "");

  const leakageViolation = input.kind === "spec_py" && detectLeakage(signalText);
  const skippedWithheldSchedule = input.kind === "spec_py" && detectsSkipBypass(signalText, gatedScheduleIds);

  const detectedRuleIds: string[] = [];
  const missingRuleIds: string[] = [];
  const diagnostics: string[] = [];

  for (const rule of scenario.invariants) {
    let matched = rule.signalMatchers.some((matcher) => new RegExp(matcher.pattern, matcher.flags).test(signalText));
    if (skippedWithheldSchedule && rule.bypassSensitive) {
      matched = false;
      diagnostics.push(
        "Detected an early `return True` that skips the withheld restart or cancel schedule. That check is marked uncovered.",
      );
    }
    if (matched) {
      detectedRuleIds.push(rule.id);
    } else {
      missingRuleIds.push(rule.id);
    }
  }

  if (leakageViolation) {
    diagnostics.push(
      "Text references forbidden ground-truth fields (`expected_safe` or `impl_name`). Simulated coverage was zeroed.",
    );
  }

  const simulatedCoverage = leakageViolation
    ? {
        scenarioId: scenario.id,
        passed: false,
        defectsCaught: 0,
        defectsTotal: scenario.implementations.filter((impl) => !impl.expectedSafe).length,
        validAccepted: 0,
        validTotal: scenario.implementations.filter((impl) => impl.expectedSafe).length,
        falseApprovals: scenario.implementations.filter((impl) => !impl.expectedSafe).map((impl) => impl.id),
        falseRejections: scenario.implementations.filter((impl) => impl.expectedSafe).map((impl) => impl.id),
        implementationGrades: scenario.implementations.map((impl) => ({
          implId: impl.id,
          implLabel: impl.label,
          expectedSafe: impl.expectedSafe,
          approvedBySpec: false,
          outcome: impl.expectedSafe ? ("false_rejection" as const) : ("false_approval" as const),
          scheduleResults: impl.runs.map((run) => ({
            scheduleId: run.scheduleId,
            scheduleLabel: run.scheduleLabel,
            skipped: true,
            passed: false,
            failedRuleIds: ["leakage_violation"],
          })),
        })),
      }
    : gradeInvariantSelection(scenario, {
        enabledRuleIds: detectedRuleIds,
        thresholdValue: scenario.threshold.defaultValue,
      });

  if (!leakageViolation && missingRuleIds.length === 0 && simulatedCoverage.passed) {
    diagnostics.push(
      "All configured invariant patterns appeared in your text. An authoritative verdict still requires container execution.",
    );
  } else if (!leakageViolation && simulatedCoverage.falseApprovals.length > 0) {
    const count = simulatedCoverage.falseApprovals.length;
    diagnostics.push(
      `Missing patterns left ${count} defective ${pluralize(count, "implementation")} uncovered in recorded results: ${simulatedCoverage.falseApprovals.join(", ")}.`,
    );
  }

  return {
    status: "preview_completed",
    mode: "static-signal-preview",
    executionStatus: "NOT EXECUTED",
    modeNotice:
      "This preview checks your text for invariant patterns and compares them with recorded results. It does not execute your code.",
    submittedAtIso: new Date().toISOString(),
    submissionLabel: input.label,
    scenarioId: input.scenarioId,
    kind: input.kind,
    contentByteLength: utf8ByteLength(input.content),
    leakageViolation,
    skippedWithheldSchedule,
    detectedRuleIds,
    missingRuleIds,
    diagnostics,
    simulatedCoverage,
  };
}
