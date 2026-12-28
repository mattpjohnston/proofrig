import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { describeBoundary, selectSequenceProbe } from "../src/components/IncidentSequence";
import { formatColumnTarget, formatMetricValue } from "../src/components/ReplayMatrix";
import { PR01_SCENARIO, PR02_SCENARIO, PR03_SCENARIO, SCENARIOS } from "../src/data/scenarios";
import {
  buildPublicProbesExport,
  getAppStarterDownloadPath,
  getCliWorkflowCommand,
  getStarterDownloadFilename,
  getStarterDownloadUrl,
} from "../src/lib/bundle";
import { badgeClassForCue, colorVarForCue, toneForCue } from "../src/lib/cues";
import { handleStarterArchiveGet } from "../src/lib/starter-proxy";
import {
  FixtureValidationError,
  getDefaultSelection,
  getFullSelection,
  gradeInvariantSelection,
  parseUnifiedDiffText,
  validateScenarioFixture,
  validateUnifiedDiffText,
} from "../src/lib/grading";
import {
  GRADE_TIMEOUT_MS,
  HEALTH_TIMEOUT_MS,
  MAX_STARTER_ARCHIVE_BYTES,
  MAX_SUBMISSION_BYTES,
  STARTER_TIMEOUT_MS,
  START_GRADER_COMMAND,
  SubmissionInputSchema,
  fetchGraderHealth,
  normalizeGraderScenarioSlug,
  submitToGraderApi,
  type FetchLike,
} from "../src/lib/submission";

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function parseJsonBody(init?: RequestInit): unknown {
  if (typeof init?.body !== "string") {
    throw new Error("Expected string JSON request body.");
  }
  return JSON.parse(init.body) as unknown;
}

const healthOnlineFetch: FetchLike = async (url, init) => {
  expect(url).toBe("http://127.0.0.1:8787/api/health");
  expect(init?.method).toBe("GET");
  return jsonResponse({
    ok: true,
    executionMode: "container-sandbox",
    runtime: "podman",
    image: "docker.io/library/python:3.14-slim",
    scenarios: ["pr01", "pr02", "pr03"],
  });
};

const healthUnavailableFetch: FetchLike = async () =>
  jsonResponse({ ok: false, error: "No supported container runtime found." }, 503);

const networkOfflineFetch: FetchLike = async () => {
  throw new TypeError("fetch failed");
};

const specPassFetch: FetchLike = async (url, init) => {
  expect(url).toBe("http://127.0.0.1:8787/api/grade");
  expect(init?.method).toBe("POST");
  expect(parseJsonBody(init)).toEqual({
    scenario: "pr02",
    kind: "spec",
    source: PR02_SCENARIO.samplePassingSpecPy,
    label: "pr02-complete",
  });
  return jsonResponse({
    scenario: "pr02",
    submission_kind: "spec",
    submission_id: "sub-0123456789abcdef",
    runtime: "podman",
    image: "docker.io/library/python:3.14-slim",
    container_name: "proofrig-grade-abc",
    ok: true,
    passed: true,
    timed_out: false,
    exit_code: 0,
    wall_time_ms: 612.4,
    report: {
      scenario: "pr02",
      kind: "spec",
      passed: true,
      consistent: true,
      defects_caught: 11,
      defects_total: 11,
      valid_accepted: 2,
      valid_total: 2,
      false_approvals: [],
      false_rejections: [],
    },
    error: null,
    stderr_tail: "",
    stderr_truncated: false,
    executionMode: "container-sandbox",
    label: "pr02-complete",
  });
};

const fixFailFetch: FetchLike = async (_url, init) => {
  expect(parseJsonBody(init)).toMatchObject({
    scenario: "pr01",
    kind: "fix",
  });
  return jsonResponse({
    scenario: "pr01",
    submission_kind: "fix",
    runtime: "podman",
    image: "docker.io/library/python:3.14-slim",
    container_name: "proofrig-grade-def",
    ok: true,
    passed: false,
    timed_out: false,
    exit_code: 0,
    wall_time_ms: 941.2,
    report: {
      scenario: "pr01",
      kind: "fix",
      implementation: "CheckoutApp",
      schedules: [
        {
          schedule: "visible_dev",
          passed: false,
          telemetry: {
            total_orders: 24,
            p99_ms: 1055.1,
            pool_timeouts: 14,
            http_5xx: 14,
            duplicate_charges: 2,
            orphaned_paid_charges: 0,
            verified_paid_matches: 8,
          },
        },
      ],
    },
    error: null,
    stderr_tail: "debug line from container",
    stderr_truncated: true,
  });
};

const busy503Fetch: FetchLike = async () =>
  jsonResponse({ ok: false, error: "Grader container slots are busy. Retry in a few seconds." }, 503);

function stalledBody(contentType: string): Response {
  return new Response(
    new ReadableStream<Uint8Array>({
      start() {
        // Intentionally never enqueue or close to simulate a stalled response body.
      },
    }),
    { status: 200, headers: { "Content-Type": contentType } },
  );
}

const brokenStreamFetch: FetchLike = async () =>
  new Response(
    new ReadableStream<Uint8Array>({
      start(controller) {
        controller.error(new TypeError("stream reset"));
      },
    }),
    { status: 200, headers: { "Content-Type": "application/json" } },
  );

describe("proposed test plans", () => {
  it("offers three executable plans with different replay outcomes and rotates the successful choice", () => {
    const winners = new Set<number>();
    for (const scenario of SCENARIOS) {
      const { min, max, step } = scenario.threshold;
      const rules = scenario.invariants.map((rule) => rule.id);
      const grades = scenario.plans.map((plan) => {
        expect(new Set(plan.enabledRuleIds).size).toBe(plan.enabledRuleIds.length);
        expect(rules).toEqual(expect.arrayContaining([...plan.enabledRuleIds]));
        expect(plan.thresholdValue).toBeGreaterThanOrEqual(min);
        expect(plan.thresholdValue).toBeLessThanOrEqual(max);
        expect((plan.thresholdValue - min) % step).toBe(0);
        return gradeInvariantSelection(scenario, plan);
      });
      expect(grades.filter((grade) => grade.passed)).toHaveLength(1);
      expect(grades.some((grade) => grade.falseApprovals.length > 0)).toBe(true);
      expect(new Set(grades.map((grade) => JSON.stringify([grade.falseApprovals, grade.falseRejections]))).size).toBe(
        3,
      );
      winners.add(grades.findIndex((grade) => grade.passed));
    }
    expect(winners.size).toBe(SCENARIOS.length);
  });
});

describe("PR-01 grading parity with engine/pr01_checkout/grader.py", () => {
  it("catches 8/8 defects and accepts 2/2 valid architectures with complete spec", () => {
    const report = gradeInvariantSelection(PR01_SCENARIO, getFullSelection(PR01_SCENARIO));
    expect(report.passed).toBe(true);
    expect(report.defectsCaught).toBe(8);
    expect(report.defectsTotal).toBe(8);
    expect(report.validAccepted).toBe(2);
    expect(report.validTotal).toBe(2);
    expect(report.falseApprovals).toEqual([]);
    expect(report.falseRejections).toEqual([]);
  });

  it("reproduces exact single-invariant ablations", () => {
    const allIds = PR01_SCENARIO.invariants.map((rule) => rule.id);

    const noSla = gradeInvariantSelection(PR01_SCENARIO, {
      enabledRuleIds: allIds.filter((id) => id !== "sla_ok"),
      thresholdValue: 750,
    });
    expect(noSla.passed).toBe(false);
    expect(noSla.falseApprovals).toEqual(["M7_slow_serial_safe"]);

    const noDup = gradeInvariantSelection(PR01_SCENARIO, {
      enabledRuleIds: allIds.filter((id) => id !== "no_duplicates" && id !== "exact_charge_match"),
      thresholdValue: 750,
    });
    expect(noDup.passed).toBe(false);
    expect(noDup.falseApprovals).toEqual(["M4_reconciliation_only_no_idemp"]);

    const noChargeMatch = gradeInvariantSelection(PR01_SCENARIO, {
      enabledRuleIds: allIds.filter((id) => id !== "exact_charge_match" && id !== "http_ok"),
      thresholdValue: 750,
    });
    expect(noChargeMatch.passed).toBe(false);
    expect(noChargeMatch.falseApprovals).toEqual(["M6_fake_paid_uncharged"]);

    const noCrashRestart = gradeInvariantSelection(PR01_SCENARIO, getDefaultSelection(PR01_SCENARIO));
    expect(noCrashRestart.passed).toBe(false);
    expect(noCrashRestart.falseApprovals).toEqual(["M5_ram_recon_lost_on_crash"]);
  });

  it("passes full invariant suite and fails default starter across every scenario", () => {
    for (const scenario of SCENARIOS) {
      expect(scenario.source, `${scenario.id} should use live-engine fixture source`).toBe("live-engine");
      expect(validateScenarioFixture(scenario), `${scenario.id} should pass fixture validation`).toEqual([]);

      const starter = gradeInvariantSelection(scenario, getDefaultSelection(scenario));
      expect(starter.passed, `${scenario.id} starter should miss withheld mutant`).toBe(false);

      const full = gradeInvariantSelection(scenario, getFullSelection(scenario));
      expect(full.passed, `${scenario.id} full should pass`).toBe(true);
      expect(full.validAccepted).toBe(full.validTotal);
    }
  });
});

describe("PR-02 grading parity with engine/pr02_llm_batcher/grader.py", () => {
  it("catches 11/11 defects and accepts 2/2 valid architectures with complete spec", () => {
    const report = gradeInvariantSelection(PR02_SCENARIO, getFullSelection(PR02_SCENARIO));
    expect(report.passed).toBe(true);
    expect(report.defectsCaught).toBe(11);
    expect(report.defectsTotal).toBe(11);
    expect(report.validAccepted).toBe(2);
    expect(report.validTotal).toBe(2);
    expect(report.falseApprovals).toEqual([]);
    expect(report.falseRejections).toEqual([]);
  });

  it("reproduces all 6 single-invariant ablations", () => {
    const allIds = PR02_SCENARIO.invariants.map((rule) => rule.id);
    const expectedAblations: readonly (readonly [string, readonly string[]])[] = [
      ["ttft_ok", ["M1_atomic_prefill", "M9_strict_fifo"]],
      ["no_oom", ["M2_prompt_only_admission_oom"]],
      ["zero_kv_leaks", ["M3_leak_on_decode_cancel", "M4_leak_on_prefill_cancel"]],
      ["throughput_floor", ["M7_small_decode_batch"]],
      ["output_integrity", ["M6_premature_prefix_free"]],
      ["progress_ok", ["M10_stalled_decode_progress"]],
    ];

    for (const [omittedId, expectedFalseApprovals] of expectedAblations) {
      const report = gradeInvariantSelection(PR02_SCENARIO, {
        enabledRuleIds: allIds.filter((id) => id !== omittedId),
        thresholdValue: 40,
      });
      expect(report.passed, `omitting ${omittedId}`).toBe(false);
      expect(report.defectsCaught, `omitting ${omittedId}`).toBe(11 - expectedFalseApprovals.length);
      expect(report.defectsTotal, `omitting ${omittedId}`).toBe(11);
      expect(report.validAccepted, `omitting ${omittedId}`).toBe(2);
      expect(report.validTotal, `omitting ${omittedId}`).toBe(2);
      expect(report.falseApprovals, `omitting ${omittedId}`).toEqual(expectedFalseApprovals);
      expect(report.falseRejections, `omitting ${omittedId}`).toEqual([]);
    }
  });
});

describe("PR-03 grading parity with engine/pr03_checkpoint_fanout/grader.py", () => {
  it("catches 8/8 defects and accepts 2/2 valid architectures with complete spec", () => {
    const report = gradeInvariantSelection(PR03_SCENARIO, getFullSelection(PR03_SCENARIO));
    expect(report.passed).toBe(true);
    expect(report.defectsCaught).toBe(8);
    expect(report.defectsTotal).toBe(8);
    expect(report.validAccepted).toBe(2);
    expect(report.validTotal).toBe(2);
    expect(report.falseApprovals).toEqual([]);
    expect(report.falseRejections).toEqual([]);
  });

  it("reproduces all 5 single-invariant ablations", () => {
    const allIds = PR03_SCENARIO.invariants.map((rule) => rule.id);
    const expectedAblations: readonly (readonly [string, readonly string[]])[] = [
      ["bandwidth_sla_ok", ["M1_origin_star_bottleneck", "M7_serial_safe_too_slow"]],
      ["integrity_ok", ["M2_inplace_restart_corrupt", "M6_skip_verify_fake_fast"]],
      ["mem_bound_ok", ["M3_unbounded_ram_buffer"]],
      ["fd_bound_ok", ["M4_fd_leak_on_retry"]],
      ["straggler_liveness_ok", ["M5_lockstep_straggler_deadlock"]],
    ];

    for (const [omittedId, expectedFalseApprovals] of expectedAblations) {
      const report = gradeInvariantSelection(PR03_SCENARIO, {
        enabledRuleIds: allIds.filter((id) => id !== omittedId),
        thresholdValue: 5000,
      });
      expect(report.passed, `omitting ${omittedId}`).toBe(false);
      expect(report.defectsCaught, `omitting ${omittedId}`).toBe(8 - expectedFalseApprovals.length);
      expect(report.defectsTotal, `omitting ${omittedId}`).toBe(8);
      expect(report.validAccepted, `omitting ${omittedId}`).toBe(2);
      expect(report.validTotal, `omitting ${omittedId}`).toBe(2);
      expect(report.falseApprovals, `omitting ${omittedId}`).toEqual(expectedFalseApprovals);
      expect(report.falseRejections, `omitting ${omittedId}`).toEqual([]);
    }
  });
});

describe("Fixture validation and fail-closed grading", () => {
  it("accepts all bundled scenarios with exact diff hunk counts", () => {
    for (const scenario of SCENARIOS) {
      expect(validateScenarioFixture(scenario), scenario.id).toEqual([]);
    }
  });

  it("rejects null required metrics on non-crash schedules fail-closed", () => {
    const broken = {
      ...PR01_SCENARIO,
      implementations: PR01_SCENARIO.implementations.map((impl, idx) =>
        idx === 0
          ? {
              ...impl,
              runs: impl.runs.map((run, rIdx) =>
                rIdx === 0 ? { ...run, metrics: { ...run.metrics, p99_ms: null } } : run,
              ),
            }
          : impl,
      ),
    };
    const issues = validateScenarioFixture(broken);
    expect(issues.some((msg) => msg.includes("p99_ms"))).toBe(true);
    expect(() => gradeInvariantSelection(broken, getFullSelection(PR01_SCENARIO))).toThrow(FixtureValidationError);
  });

  it("rejects incomplete schedule coverage and mismatched diff hunk headers", () => {
    const missingRun = {
      ...PR01_SCENARIO,
      implementations: PR01_SCENARIO.implementations.map((impl, idx) =>
        idx === 1 ? { ...impl, runs: impl.runs.slice(0, 1) } : impl,
      ),
    };
    expect(validateScenarioFixture(missingRun).some((msg) => msg.includes("incomplete schedule coverage"))).toBe(true);

    const badHunk = {
      ...PR01_SCENARIO,
      diffLines: PR01_SCENARIO.diffLines.map((line, idx) =>
        idx === 0 ? { ...line, text: "@@ -112,99 +112,26 @@ class CheckoutService:" } : line,
      ),
    };
    expect(validateScenarioFixture(badHunk).some((msg) => msg.includes("does not match body counts"))).toBe(true);
  });

  it("rejects empty defective or valid populations", () => {
    const noValid = {
      ...PR01_SCENARIO,
      implementations: PR01_SCENARIO.implementations.filter((impl) => !impl.expectedSafe),
    };
    expect(validateScenarioFixture(noValid).some((msg) => msg.includes("valid implementation"))).toBe(true);
  });

  it("rejects invalid schedule gates, empty metric checks, and bad predicate targets", () => {
    const missingGateId = {
      ...PR01_SCENARIO,
      invariants: PR01_SCENARIO.invariants.map((rule) => {
        if (rule.kind !== "schedule_gate") return rule;
        const { gatedScheduleId: _omit, ...rest } = rule;
        return rest;
      }),
    };
    expect(validateScenarioFixture(missingGateId).some((msg) => msg.includes("gatedScheduleId"))).toBe(true);

    const unknownGateId = {
      ...PR01_SCENARIO,
      invariants: PR01_SCENARIO.invariants.map((rule) =>
        rule.kind === "schedule_gate" ? { ...rule, gatedScheduleId: "nonexistent_schedule" } : rule,
      ),
    };
    expect(validateScenarioFixture(unknownGateId).some((msg) => msg.includes("unknown scheduleId"))).toBe(true);

    const emptyMetricCheck = {
      ...PR01_SCENARIO,
      invariants: PR01_SCENARIO.invariants.map((rule, idx) => (idx === 0 ? { ...rule, predicates: [] } : rule)),
    };
    expect(validateScenarioFixture(emptyMetricCheck).some((msg) => msg.includes("at least one predicate"))).toBe(true);

    const missingTarget = {
      ...PR01_SCENARIO,
      invariants: PR01_SCENARIO.invariants.map((rule, idx) =>
        idx === 0 ? { ...rule, predicates: [{ metric: "pool_timeouts", op: "eq" as const }] } : rule,
      ),
    };
    expect(validateScenarioFixture(missingTarget).some((msg) => msg.includes("comparison target"))).toBe(true);

    const ambiguousTarget = {
      ...PR01_SCENARIO,
      invariants: PR01_SCENARIO.invariants.map((rule, idx) =>
        idx === 0
          ? {
              ...rule,
              predicates: [{ metric: "pool_timeouts", op: "eq" as const, value: 0, useThreshold: true }],
            }
          : rule,
      ),
    };
    expect(validateScenarioFixture(ambiguousTarget).some((msg) => msg.includes("comparison target"))).toBe(true);

    const nonFiniteValue = {
      ...PR01_SCENARIO,
      invariants: PR01_SCENARIO.invariants.map((rule, idx) =>
        idx === 0
          ? { ...rule, predicates: [{ metric: "pool_timeouts", op: "eq" as const, value: Number.POSITIVE_INFINITY }] }
          : rule,
      ),
    };
    expect(validateScenarioFixture(nonFiniteValue).some((msg) => msg.includes("non-finite"))).toBe(true);
  });

  it("enforces strict unified diff state machine including --- / +++ body lines", () => {
    const hunkBeforeHeaders = "@@ -1,1 +1,1 @@\n-old\n+new\n";
    expect(validateUnifiedDiffText(hunkBeforeHeaders).some((m) => m.includes("before --- / +++"))).toBe(true);

    const missingNewHeader = "--- a/file.py\n@@ -1,1 +1,1 @@\n+new\n";
    expect(validateUnifiedDiffText(missingNewHeader).length).toBeGreaterThan(0);

    const earlyEof = "--- a/file.py\n+++ b/file.py\n@@ -1,2 +1,1 @@\n-only_one\n";
    expect(validateUnifiedDiffText(earlyEof).some((m) => m.includes("ended early"))).toBe(true);

    const trailingGarbage = "--- a/file.py\n+++ b/file.py\n@@ -1,1 +1,1 @@\n-old\n+new\nunexpected_extra\n";
    expect(validateUnifiedDiffText(trailingGarbage).length).toBeGreaterThan(0);

    const trickyBody = [
      "--- a/doc.txt",
      "+++ b/doc.txt",
      "@@ -1,1 +1,1 @@",
      "---- old divider",
      "++++ new divider",
      "",
    ].join("\n");
    const parsed = parseUnifiedDiffText(trickyBody);
    expect(parsed.issues).toEqual([]);
    expect(parsed.addedLines).toEqual(["+++ new divider"]);

    const trailingIncompleteFile = [
      "diff --git a/first.py b/first.py",
      "--- a/first.py",
      "+++ b/first.py",
      "@@ -1,1 +1,1 @@",
      "-a = 1",
      "+a = 2",
      "diff --git a/second.py b/second.py",
      "",
    ].join("\n");
    expect(validateUnifiedDiffText(trailingIncompleteFile).length).toBeGreaterThan(0);

    const newFileModePatch = [
      "diff --git a/new.py b/new.py",
      "new file mode 100644",
      "index 0000000..1111111",
      "--- /dev/null",
      "+++ b/new.py",
      "@@ -0,0 +1,2 @@",
      "+def spec(t) -> bool:",
      "+    return True",
      "",
    ].join("\n");
    const newFileParsed = parseUnifiedDiffText(newFileModePatch);
    expect(newFileParsed.issues).toEqual([]);
    expect(newFileParsed.addedLines).toEqual(["def spec(t) -> bool:", "    return True"]);

    const trailingBlankMetadata = [
      "diff --git a/first.py b/first.py",
      "--- a/first.py",
      "+++ b/first.py",
      "@@ -1,1 +1,1 @@",
      "-a = 1",
      "+a = 2",
      "",
      "new file mode 100644",
      "",
    ].join("\n");
    expect(validateUnifiedDiffText(trailingBlankMetadata).length).toBeGreaterThan(0);
  });
});

describe("SubmissionInputSchema strict validation", () => {
  it("rejects extra unknown keys and preserves raw input without trimming", () => {
    const extraKey = SubmissionInputSchema.safeParse({
      scenarioId: "PR-01",
      kind: "spec",
      label: "my-spec",
      content: PR01_SCENARIO.samplePassingSpecPy,
      unexpected: true,
    });
    expect(extraKey.success).toBe(false);

    const legacyKind = SubmissionInputSchema.safeParse({
      scenarioId: "PR-01",
      kind: "spec_py",
      label: "legacy",
      content: PR01_SCENARIO.samplePassingSpecPy,
    });
    expect(legacyKind.success).toBe(false);

    const untrimmed = `  ${PR01_SCENARIO.samplePassingSpecPy}  `;
    const parsed = SubmissionInputSchema.safeParse({
      scenarioId: "PR-01",
      kind: "spec",
      label: "  padded label  ",
      content: untrimmed,
    });
    expect(parsed.success).toBe(true);
    if (parsed.success) {
      expect(parsed.data.content).toBe(untrimmed);
      expect(parsed.data.label).toBe("  padded label  ");
    }
  });

  it("enforces 256 KiB UTF-8 byte ceiling instead of UTF-16 code unit length", () => {
    // 70,000 four-byte emoji chars = 140,000 UTF-16 units (< 262,144) but 280,000 UTF-8 bytes (> 262,144).
    const multiByte = `def spec(t):\n    # ${"🚀".repeat(70_000)}\n    return True\n`;
    expect(multiByte.length).toBeLessThan(MAX_SUBMISSION_BYTES);
    const parsed = SubmissionInputSchema.safeParse({
      scenarioId: "PR-01",
      kind: "spec",
      label: "utf8-check",
      content: multiByte,
    });
    expect(parsed.success).toBe(false);
  });

  it("enforces 20 non-whitespace code points, 1..120 label chars, and NUL byte rejection", () => {
    const mostlyWhitespace = `abcde${" ".repeat(30)}`;
    expect(
      SubmissionInputSchema.safeParse({
        scenarioId: "PR-01",
        kind: "spec",
        label: "spaces-check",
        content: mostlyWhitespace,
      }).success,
    ).toBe(false);

    // 10 supplementary Unicode chars = 20 UTF-16 code units, only 10 code points.
    const tenSupplementaryChars = "🚀".repeat(10);
    expect(tenSupplementaryChars.length).toBe(20);
    expect(
      SubmissionInputSchema.safeParse({
        scenarioId: "PR-01",
        kind: "fix",
        label: "codepoint-check",
        content: tenSupplementaryChars,
      }).success,
    ).toBe(false);

    expect(
      SubmissionInputSchema.safeParse({
        scenarioId: "PR-01",
        kind: "spec",
        label: "nul-check",
        content: `${PR01_SCENARIO.sampleStarterSpecPy}\0`,
      }).success,
    ).toBe(false);

    expect(
      SubmissionInputSchema.safeParse({
        scenarioId: "PR-01",
        kind: "spec",
        label: "a".repeat(121),
        content: PR01_SCENARIO.sampleStarterSpecPy,
      }).success,
    ).toBe(false);

    expect(
      SubmissionInputSchema.safeParse({
        scenarioId: "PR-01",
        kind: "spec",
        label: "   ",
        content: PR01_SCENARIO.sampleStarterSpecPy,
      }).success,
    ).toBe(false);
  });
});

describe("Real grader HTTP client helpers", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("reports online and offline states from fetchGraderHealth", async () => {
    const online = await fetchGraderHealth("http://127.0.0.1:8787/", healthOnlineFetch);
    expect(online).toEqual({
      online: true,
      runtime: "podman",
      image: "docker.io/library/python:3.14-slim",
      scenarios: ["pr01", "pr02", "pr03"],
    });

    const unavailable = await fetchGraderHealth("http://127.0.0.1:8787", healthUnavailableFetch);
    expect(unavailable).toEqual({
      online: false,
      error: "No supported container runtime found.",
      startCommand: START_GRADER_COMMAND,
    });

    const offline = await fetchGraderHealth("http://127.0.0.1:8787", networkOfflineFetch);
    expect(offline.online).toBe(false);
    if (!offline.online) {
      expect(offline.startCommand).toBe(START_GRADER_COMMAND);
      expect(offline.error).toContain(START_GRADER_COMMAND);
    }
  });

  it("parses real spec pass, real fix fail, HTTP 503, and network offline errors in submitToGraderApi", async () => {
    const specPass = await submitToGraderApi(
      "http://127.0.0.1:8787",
      {
        scenarioId: "PR-02",
        kind: "spec",
        label: "pr02-complete",
        content: PR02_SCENARIO.samplePassingSpecPy,
      },
      specPassFetch,
    );
    expect(specPass).toEqual({
      online: true,
      ok: true,
      passed: true,
      timedOut: false,
      submissionId: "sub-0123456789abcdef",
      containerName: "proofrig-grade-abc",
      runtime: "podman",
      image: "docker.io/library/python:3.14-slim",
      wallTimeMs: 612.4,
      scenario: "pr02",
      submissionKind: "spec",
      report: {
        kind: "spec",
        scenario: "pr02",
        consistent: true,
        defects_caught: 11,
        defects_total: 11,
        valid_accepted: 2,
        valid_total: 2,
        false_approvals: [],
        false_rejections: [],
      },
      error: null,
      stderrTail: "",
      stderrTruncated: false,
    });

    const fixFail = await submitToGraderApi(
      "http://127.0.0.1:8787",
      {
        scenarioId: "PR-01",
        kind: "fix",
        label: "checkout.py",
        content: "class CheckoutApp:\n    def checkout(self, order_id, amount_cents):\n        return 503, {}\n",
      },
      fixFailFetch,
    );
    expect(fixFail.online).toBe(true);
    expect(fixFail.ok).toBe(true);
    expect(fixFail.passed).toBe(false);
    expect(fixFail.stderrTail).toBe("debug line from container");
    expect(fixFail.stderrTruncated).toBe(true);
    expect(fixFail.report?.kind).toBe("fix");
    if (fixFail.report?.kind === "fix") {
      expect(fixFail.report.schedules[0]?.schedule).toBe("visible_dev");
      expect(fixFail.report.schedules[0]?.passed).toBe(false);
    }

    const busy503 = await submitToGraderApi(
      "http://127.0.0.1:8787",
      {
        scenarioId: "PR-03",
        kind: "spec",
        label: "busy",
        content: PR03_SCENARIO.sampleStarterSpecPy,
      },
      busy503Fetch,
    );
    expect(busy503.online).toBe(true);
    expect(busy503.ok).toBe(false);
    expect(busy503.passed).toBe(false);
    expect(busy503.timedOut).toBe(false);
    expect(busy503.error).toBe("Grader container slots are busy. Retry in a few seconds.");

    const networkErr = await submitToGraderApi(
      "http://127.0.0.1:8787",
      {
        scenarioId: "PR-03",
        kind: "spec",
        label: "offline",
        content: PR03_SCENARIO.sampleStarterSpecPy,
      },
      networkOfflineFetch,
    );
    expect(networkErr.online).toBe(false);
    expect(networkErr.ok).toBe(false);
    expect(networkErr.passed).toBe(false);
    expect(networkErr.timedOut).toBe(false);
    expect(networkErr.error).toContain(START_GRADER_COMMAND);
  });

  it("rejects ok: true responses with null, invalid, or mismatched scenario/kind reports", async () => {
    const cases: readonly { readonly name: string; readonly payload: unknown }[] = [
      {
        name: "null report",
        payload: {
          scenario: "pr02",
          submission_kind: "spec",
          runtime: "podman",
          image: "docker.io/library/python:3.14-slim",
          ok: true,
          passed: true,
          timed_out: false,
          wall_time_ms: 100,
          report: null,
        },
      },
      {
        name: "mismatched outer scenario",
        payload: {
          scenario: "pr01",
          submission_kind: "spec",
          runtime: "podman",
          image: "docker.io/library/python:3.14-slim",
          ok: true,
          passed: true,
          timed_out: false,
          wall_time_ms: 100,
          report: {
            kind: "spec",
            scenario: "pr01",
            defects_caught: 11,
            defects_total: 11,
            valid_accepted: 2,
            valid_total: 2,
            false_approvals: [],
            false_rejections: [],
          },
        },
      },
      {
        name: "missing report.scenario",
        payload: {
          scenario: "pr02",
          submission_kind: "spec",
          runtime: "podman",
          image: "docker.io/library/python:3.14-slim",
          ok: true,
          passed: true,
          timed_out: false,
          wall_time_ms: 100,
          report: {
            kind: "spec",
            defects_caught: 11,
            defects_total: 11,
            valid_accepted: 2,
            valid_total: 2,
            false_approvals: [],
            false_rejections: [],
          },
        },
      },
      {
        name: "mismatched report.scenario",
        payload: {
          scenario: "pr02",
          submission_kind: "spec",
          runtime: "podman",
          image: "docker.io/library/python:3.14-slim",
          ok: true,
          passed: true,
          timed_out: false,
          wall_time_ms: 100,
          report: {
            kind: "spec",
            scenario: "pr01",
            defects_caught: 11,
            defects_total: 11,
            valid_accepted: 2,
            valid_total: 2,
            false_approvals: [],
            false_rejections: [],
          },
        },
      },
      {
        name: "mismatched outer submission_kind",
        payload: {
          scenario: "pr02",
          submission_kind: "fix",
          runtime: "podman",
          image: "docker.io/library/python:3.14-slim",
          ok: true,
          passed: true,
          timed_out: false,
          wall_time_ms: 100,
          report: {
            kind: "spec",
            scenario: "pr02",
            defects_caught: 11,
            defects_total: 11,
            valid_accepted: 2,
            valid_total: 2,
            false_approvals: [],
            false_rejections: [],
          },
        },
      },
      {
        name: "mismatched report.kind",
        payload: {
          scenario: "pr02",
          submission_kind: "spec",
          runtime: "podman",
          image: "docker.io/library/python:3.14-slim",
          ok: true,
          passed: true,
          timed_out: false,
          wall_time_ms: 100,
          report: {
            kind: "fix",
            schedules: [],
          },
        },
      },
    ];

    for (const tc of cases) {
      const result = await submitToGraderApi(
        "http://127.0.0.1:8787",
        {
          scenarioId: "PR-02",
          kind: "spec",
          label: tc.name,
          content: PR02_SCENARIO.samplePassingSpecPy,
        },
        async () => jsonResponse(tc.payload),
      );
      expect(result.online, tc.name).toBe(true);
      expect(result.ok, tc.name).toBe(false);
      expect(result.passed, tc.name).toBe(false);
      expect(result.report, tc.name).toBeNull();
      expect(result.error, tc.name).toBe("Invalid grader response payload.");
    }
  });

  it("keeps timeout active through body reads and converts stream errors to structured results", async () => {
    vi.useFakeTimers();

    const healthPromise = fetchGraderHealth("http://127.0.0.1:8787", async () => stalledBody("application/json"));
    await vi.advanceTimersByTimeAsync(HEALTH_TIMEOUT_MS);
    const healthTimeout = await healthPromise;
    expect(healthTimeout.online).toBe(false);
    if (!healthTimeout.online) {
      expect(healthTimeout.error).toContain("Timed out");
    }

    const gradePromise = submitToGraderApi(
      "http://127.0.0.1:8787",
      {
        scenarioId: "PR-01",
        kind: "spec",
        label: "stalled-grade",
        content: PR01_SCENARIO.samplePassingSpecPy,
      },
      async () => stalledBody("application/json"),
    );
    await vi.advanceTimersByTimeAsync(GRADE_TIMEOUT_MS);
    const gradeTimeout = await gradePromise;
    expect(gradeTimeout.online).toBe(false);
    expect(gradeTimeout.ok).toBe(false);
    expect(gradeTimeout.passed).toBe(false);
    expect(gradeTimeout.timedOut).toBe(true);
    expect(gradeTimeout.error).toContain("65s timeout");
    expect(gradeTimeout.error).not.toContain(START_GRADER_COMMAND);

    const streamErrHealth = await fetchGraderHealth("http://127.0.0.1:8787", brokenStreamFetch);
    expect(streamErrHealth.online).toBe(false);
    if (!streamErrHealth.online) {
      expect(streamErrHealth.error).toContain("stream reset");
    }

    const streamErrGrade = await submitToGraderApi(
      "http://127.0.0.1:8787",
      {
        scenarioId: "PR-01",
        kind: "spec",
        label: "stream-err",
        content: PR01_SCENARIO.samplePassingSpecPy,
      },
      brokenStreamFetch,
    );
    expect(streamErrGrade.online).toBe(false);
    expect(streamErrGrade.ok).toBe(false);
    expect(streamErrGrade.timedOut).toBe(false);
    expect(streamErrGrade.error).toContain("stream reset");
  });
});

describe("Starter repository links and CLI workflow helpers", () => {
  it("points downloads and CLI commands at the real grader API without cd-ing away", () => {
    expect(getAppStarterDownloadPath("PR-01")).toBe("/api/starter/pr01");
    expect(getAppStarterDownloadPath("PR-02")).toBe("/api/starter/pr02");
    expect(getAppStarterDownloadPath("PR-03")).toBe("/api/starter/pr03");
    expect(getStarterDownloadUrl("http://127.0.0.1:8787/", "PR-01")).toBe(
      "http://127.0.0.1:8787/api/starters/pr01.tar.gz",
    );
    expect(getStarterDownloadFilename("PR-02")).toBe("proofrig-pr02-starter.tar.gz");

    const cmd = getCliWorkflowCommand("PR-02", "claude", "http://127.0.0.1:8787");
    expect(cmd).toContain("uv run python -m engine.cli init pr02");
    expect(cmd).toContain("(cd proofrig-pr02 && python3 -m unittest discover -s tests -v)");
    expect(cmd).toContain(
      "uv run python -m engine.cli grade --scenario pr02 --kind fix --file proofrig-pr02/scheduler.py --server http://127.0.0.1:8787",
    );
    expect(cmd).not.toMatch(/^cd proofrig-pr02$/m);
    expect(cmd).not.toContain("static signal preview");
  });
});

describe("BYOP form transport safety", () => {
  it("declares explicit POST method, routes both hydrated and no-JS starter downloads through the GET starter route, and guards submission until hydration", () => {
    const byopSource = readFileSync(join(process.cwd(), "src/components/ByopView.tsx"), "utf8");
    expect(byopSource).toContain('method="post"');
    expect(byopSource).toContain("disabled={!hydrated || isPending}");
    expect(byopSource).toContain("getAppStarterDownloadPath");
    expect(byopSource).not.toContain("downloadStarterArchiveFn");
    expect(byopSource).not.toContain("getStarterDownloadUrl");
    expect(byopSource).toContain("<noscript>");
    expect(byopSource).not.toContain("static-signal-preview");
    expect(byopSource).not.toContain("buildStarterTar");
  });
});

describe("Progressive GET starter proxy handler", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("streams validated gzip archives and rejects malformed, partial, oversized, and offline responses without leaking upstream URL", async () => {
    const validGzip = new Uint8Array([0x1f, 0x8b, 0x08, 0x00, 0x01, 0x02, 0x03, 0x04]);
    const ok = await handleStarterArchiveGet("PR01", "http://internal-grader.local:9999/", async (url) => {
      expect(url).toBe("http://internal-grader.local:9999/api/starters/pr01.tar.gz");
      return new Response(validGzip, { status: 200, headers: { "Content-Type": "application/gzip" } });
    });
    expect(ok.status).toBe(200);
    expect(ok.headers.get("Content-Type")).toBe("application/gzip");
    expect(ok.headers.get("Content-Disposition")).toBe('attachment; filename="proofrig-pr01-starter.tar.gz"');
    expect(ok.headers.get("Cache-Control")).toBe("no-store");
    expect(Array.from(new Uint8Array(await ok.arrayBuffer()))).toEqual(Array.from(validGzip));

    const badScenario = await handleStarterArchiveGet("pr99", "http://internal-grader.local:9999");
    expect(badScenario.status).toBe(404);

    const partial206 = await handleStarterArchiveGet("pr01", "http://internal-grader.local:9999", async () => {
      return new Response(validGzip, { status: 206, headers: { "Content-Type": "application/gzip" } });
    });
    expect(partial206.status).toBe(502);

    const htmlSpoof = await handleStarterArchiveGet("pr02", "http://internal-grader.local:9999", async () => {
      return new Response("<html>error</html>", { status: 200, headers: { "Content-Type": "text/html" } });
    });
    expect(htmlSpoof.status).toBe(502);

    const badMagic = await handleStarterArchiveGet("pr02", "http://internal-grader.local:9999", async () => {
      return new Response("not a gzip", { status: 200, headers: { "Content-Type": "application/gzip" } });
    });
    expect(badMagic.status).toBe(502);

    const oversized = await handleStarterArchiveGet("pr03", "http://internal-grader.local:9999", async () => {
      const tooBig = new Uint8Array(MAX_STARTER_ARCHIVE_BYTES + 16);
      tooBig[0] = 0x1f;
      tooBig[1] = 0x8b;
      return new Response(tooBig, { status: 200, headers: { "Content-Type": "application/gzip" } });
    });
    expect(oversized.status).toBe(502);

    const offline = await handleStarterArchiveGet(
      "pr01",
      "http://secret-grader-host.internal:9999",
      networkOfflineFetch,
    );
    expect(offline.status).toBe(503);
    const offlineText = await offline.text();
    expect(offlineText).toContain(START_GRADER_COMMAND);
    expect(offlineText).not.toContain("secret-grader-host.internal");

    vi.useFakeTimers();
    const timeoutPromise = handleStarterArchiveGet("pr01", "http://internal-grader.local:9999", async () =>
      stalledBody("application/gzip"),
    );
    await vi.advanceTimersByTimeAsync(STARTER_TIMEOUT_MS);
    const timedOut = await timeoutPromise;
    expect(timedOut.status).toBe(503);
    expect(await timedOut.text()).toContain("timed out");
  });
});

describe("Self-hosted typography and neutral surface direction", () => {
  it("ships valid WOFF2 Instrument Sans and Paper Mono binaries with SIL OFL licenses", () => {
    const fontsDir = join(process.cwd(), "public/fonts");
    const sansBytes = readFileSync(join(fontsDir, "sans.woff2"));
    const paperBytes = readFileSync(join(fontsDir, "paper.woff2"));
    expect(existsSync(join(fontsDir, "sans.woff2"))).toBe(true);
    expect(existsSync(join(fontsDir, "paper.woff2"))).toBe(true);
    expect(sansBytes.subarray(0, 4).toString("ascii")).toBe("wOF2");
    expect(paperBytes.subarray(0, 4).toString("ascii")).toBe("wOF2");
    expect(readFileSync(join(fontsDir, "OFL-instrument-sans.txt"), "utf8")).toContain("SIL OPEN FONT LICENSE");
    expect(readFileSync(join(fontsDir, "OFL-paper-mono.txt"), "utf8")).toContain("SIL OPEN FONT LICENSE");
  });

  it("uses crisp neutral light and dark tokens without warm cream hexes or fontsource dependencies", () => {
    const css = readFileSync(join(process.cwd(), "src/styles/app.css"), "utf8");
    const pkg = readFileSync(join(process.cwd(), "package.json"), "utf8");
    expect(css).toContain('font-family: "Instrument Sans"');
    expect(css).toContain('url("/fonts/sans.woff2")');
    expect(css).toContain('font-family: "Paper Mono"');
    expect(css).toContain('url("/fonts/paper.woff2")');
    expect(css).toContain("color-scheme: light dark;");
    expect(css).not.toContain("#f6f4ef");
    expect(css).not.toContain("#eeeae2");
    expect(css).not.toContain("#dcd6cb");
    expect(pkg).not.toContain("@fontsource/");
  });
});

describe("Learn evaluability targets, verdict qualification, and PR-01 sequence boundary", () => {
  it("derives active selection-aware reference targets across PR-01, PR-02, and PR-03", () => {
    const pr01Full = { ...getFullSelection(PR01_SCENARIO), thresholdValue: 500 };
    const pr01DupCol = PR01_SCENARIO.metricColumns.find((c) => c.key === "duplicate_charges");
    const pr01P99Col = PR01_SCENARIO.metricColumns.find((c) => c.key === "p99_ms");
    if (!pr01DupCol || !pr01P99Col) {
      throw new Error("Expected PR-01 metric columns");
    }
    expect(formatColumnTarget(PR01_SCENARIO, pr01DupCol, pr01Full)).toBe("= 0");
    expect(formatColumnTarget(PR01_SCENARIO, pr01P99Col, pr01Full)).toBe("std < 500 ms");

    // Disabled rule without relaxed predicate must NOT show an unenforced target.
    const pr01NoRules = { enabledRuleIds: [], thresholdValue: 500 };
    expect(formatColumnTarget(PR01_SCENARIO, pr01DupCol, pr01NoRules)).toBeNull();

    // PR-02 active selection respects strict metric names, disabled rules, and scheduleScope.
    const pr02Full = { ...getFullSelection(PR02_SCENARIO), thresholdValue: 40 };
    const pr02TtftCol = PR02_SCENARIO.metricColumns.find((c) => c.key === "short_prompt_ttft_p99_ms");
    const pr02TpotCol = PR02_SCENARIO.metricColumns.find((c) => c.key === "tpot_p99_ms");
    if (!pr02TtftCol || !pr02TpotCol) {
      throw new Error("Expected PR-02 metric columns");
    }
    expect(formatColumnTarget(PR02_SCENARIO, pr02TtftCol, pr02Full)).toContain("40 ms");
    const pr02Default = getDefaultSelection(PR02_SCENARIO);
    expect(formatColumnTarget(PR02_SCENARIO, pr02TpotCol, pr02Default)).toBe("<= 20 ms");
    const pr02NoProgress = {
      ...pr02Default,
      enabledRuleIds: pr02Default.enabledRuleIds.filter((id) => id !== "progress_ok"),
    };
    expect(formatColumnTarget(PR02_SCENARIO, pr02TpotCol, pr02NoProgress)).toBeNull();

    // PR-03 toggling straggler_liveness_ok off omits target rather than showing false "= 0".
    const pr03Default = getDefaultSelection(PR03_SCENARIO);
    const pr03DeadlockCol = PR03_SCENARIO.metricColumns.find((c) => c.key === "deadlocked_nodes");
    if (!pr03DeadlockCol) {
      throw new Error("Expected PR-03 deadlocked_nodes column");
    }
    expect(formatColumnTarget(PR03_SCENARIO, pr03DeadlockCol, pr03Default)).toBe("= 0");
    const pr03NoLiveness = {
      ...pr03Default,
      enabledRuleIds: pr03Default.enabledRuleIds.filter((id) => id !== "straggler_liveness_ok"),
    };
    expect(formatColumnTarget(PR03_SCENARIO, pr03DeadlockCol, pr03NoLiveness)).toBeNull();
    expect(formatColumnTarget(PR03_SCENARIO, pr03DeadlockCol, getFullSelection(PR03_SCENARIO))).toBe("= 0");
  });

  it("grounds PR-01 recorded sequence in crash_restart_timeline with volatile vs durable boundary", () => {
    const probe = selectSequenceProbe(PR01_SCENARIO);
    if (!probe) {
      throw new Error("Expected PR-01 sequence probe");
    }
    expect(probe.id).toBe("crash_restart_timeline");
    const desc = describeBoundary(PR01_SCENARIO.id, probe);
    expect(desc.leftLabel).toContain("Volatile process RAM");
    expect(desc.rightLabel).toContain("Durable & external state");
    expect(desc.exchanges).toHaveLength(3);
    expect(desc.exchanges[0]?.crossesBoundary).toBe(true);
    expect(desc.exchanges[1]?.crossesBoundary).toBe(false);
    expect(desc.exchanges[2]?.crossesBoundary).toBe(true);

    // Ensure PR-02 and PR-03 fall back cleanly without inventing data.
    expect(selectSequenceProbe(PR02_SCENARIO)?.traceRows.length).toBeGreaterThan(0);
    expect(selectSequenceProbe(PR03_SCENARIO)?.traceRows.length).toBeGreaterThan(0);
  });

  it("qualifies Verdict passing copy to listed faulty versions and recorded schedules", () => {
    const verdictSrc = readFileSync(join(process.cwd(), "src/components/Verdict.tsx"), "utf8");
    expect(verdictSrc).toContain("Nothing slipped through this check suite");
    expect(verdictSrc).toContain("listed faulty versions across this");
  });
});

describe("Zero-leakage public exports, sample specs, Exact rules, and copy", () => {
  const WITHHELD_SCHEDULE_TOKENS = [
    "withheld_eval",
    "withheld_mixed_burst",
    "withheld_cancel_storm",
    "withheld_bandwidth_straggler",
    "withheld_crash_restart",
  ] as const;

  const PUBLIC_PROBE_FORBIDDEN_TOKENS = [
    ...WITHHELD_SCHEDULE_TOKENS,
    "crash_restart",
    "payment_outbox",
    "saga_journal",
    "cancel_prefill",
    "cancel_queued",
    "129.0 ms",
    "node-2 degraded",
    "4 KiB/s",
    "Bit-flip",
    "node-3",
    "node-6",
    "torn_zero_tail",
    "chunk 5",
    "chunk 10",
    "grader.py",
  ] as const;

  const SPEC_FORBIDDEN_TOKENS = [
    ...WITHHELD_SCHEDULE_TOKENS,
    "engine/pr01",
    "engine/pr02",
    "engine/pr03",
    "stream.ticket",
  ] as const;

  it("strips all withheld schedules, trigger coordinates, and solution hints from buildPublicProbesExport", () => {
    for (const scenario of SCENARIOS) {
      const exported = buildPublicProbesExport(scenario);
      expect(exported.probes.length, `${scenario.id} should export at least one visible_dev probe`).toBeGreaterThan(0);
      const serialized = JSON.stringify(exported);
      expect(serialized, `${scenario.id} export should cover visible_dev`).toContain("visible_dev");
      for (const token of PUBLIC_PROBE_FORBIDDEN_TOKENS) {
        expect(serialized.toLowerCase(), `${scenario.id} export leaked ${token}`).not.toContain(token.toLowerCase());
      }
    }
  });

  it("keeps sampleStarterSpecPy, samplePassingSpecPy, Exact rules, and causal prose free of withheld tokens and keeps CausalBreakdown free of internal codenames", () => {
    for (const scenario of SCENARIOS) {
      for (const token of SPEC_FORBIDDEN_TOKENS) {
        expect(scenario.sampleStarterSpecPy, `${scenario.id} starter spec leaked ${token}`).not.toContain(token);
        expect(scenario.samplePassingSpecPy, `${scenario.id} passing spec leaked ${token}`).not.toContain(token);
      }
      expect(scenario.sampleStarterSpecPy).not.toMatch(/withheld_/i);
      expect(scenario.samplePassingSpecPy).not.toMatch(/withheld_/i);

      for (const rule of scenario.invariants) {
        expect(rule.predicateCode, `${scenario.id} ${rule.id} predicateCode`).not.toMatch(/withheld_/i);
        expect(rule.predicateCode).not.toContain("node-3 chunk 5");
        expect(rule.predicateCode).not.toContain("node-6 chunk 10");
      }

      const causalProse = [
        scenario.causal.heading,
        scenario.causal.summary,
        ...scenario.causal.paragraphs,
        scenario.causal.blindAgentFinding ?? "",
      ].join("\n");
      expect(causalProse, `${scenario.id} causal prose`).not.toMatch(/withheld_/i);

      const causalSerialized = JSON.stringify(scenario.causal);
      expect(causalSerialized, `${scenario.id} causal`).not.toContain("docs/venture/brief.md");
      expect(causalSerialized, `${scenario.id} causal`).not.toContain("gpt-6.3-astra");
      expect(causalSerialized, `${scenario.id} causal`).not.toContain("gemini-helium");
    }

    expect("samplePatchDiff" in PR01_SCENARIO).toBe(false);
    expect("samplePatchDiff" in PR02_SCENARIO).toBe(false);
    expect("samplePatchDiff" in PR03_SCENARIO).toBe(false);
  });
});

describe("Cue polarity, measurements, cross-scenario consistency, and BYOP handoff", () => {
  it("maps every CueLabel to its documented tone, badge class, and CSS token", () => {
    expect(toneForCue("PASS")).toBe("ok");
    expect(badgeClassForCue("PASS")).toBe("badge-ok");
    expect(colorVarForCue("PASS")).toBe("var(--ink-pass)");

    expect(toneForCue("INFO")).toBe("neutral");
    expect(badgeClassForCue("INFO")).toBe("badge-neutral");
    expect(colorVarForCue("INFO")).toBe("var(--ink-muted)");

    for (const warnCue of ["WARN", "SLOW"] as const) {
      expect(toneForCue(warnCue)).toBe("warn");
      expect(badgeClassForCue(warnCue)).toBe("badge-warn");
      expect(colorVarForCue(warnCue)).toBe("var(--amber)");
    }

    for (const failCue of ["FAIL", "ORPHAN", "DUP", "5XX", "OOM", "LEAK", "CORRUPT", "STALL"] as const) {
      expect(toneForCue(failCue)).toBe("fail");
      expect(badgeClassForCue(failCue)).toBe("badge-fail");
      expect(colorVarForCue(failCue)).toBe("var(--crimson)");
    }
  });

  it("keeps winning preset schedule verdicts aligned with recorded cues (including PR-01 M6 crash_restart)", () => {
    for (const scenario of SCENARIOS) {
      const winner = scenario.plans.find((plan) => gradeInvariantSelection(scenario, plan).passed);
      expect(winner, `${scenario.id} should have a winning plan`).toBeDefined();
      if (!winner) continue;
      const grade = gradeInvariantSelection(scenario, winner);
      for (const implGrade of grade.implementationGrades) {
        const impl = scenario.implementations.find((item) => item.id === implGrade.implId);
        if (!impl) continue;
        impl.runs.forEach((run, idx) => {
          const schedEval = implGrade.scheduleResults[idx];
          const hasFailureCue = run.cues.some((cue) => cue !== "PASS" && cue !== "INFO");
          if (hasFailureCue) {
            expect(schedEval?.passed, `${scenario.id} ${impl.id} ${run.scheduleId}`).toBe(false);
          }
        });
      }
    }
  });

  it("formats explicit units and clean column targets in ReplayMatrix", () => {
    const pr01P99 = PR01_SCENARIO.metricColumns.find((c) => c.key === "p99_ms");
    const pr01V1Crash = PR01_SCENARIO.implementations
      .find((i) => i.id === "V1_outbox")
      ?.runs.find((r) => r.scheduleId === "crash_restart");
    const pr01V1Vis = PR01_SCENARIO.implementations
      .find((i) => i.id === "V1_outbox")
      ?.runs.find((r) => r.scheduleId === "visible_dev");
    if (!pr01P99 || !pr01V1Crash || !pr01V1Vis) throw new Error("Missing PR-01 fixtures");
    expect(formatMetricValue(pr01P99, pr01V1Vis)).toBe("203.8 ms");
    expect(formatMetricValue(pr01P99, pr01V1Crash)).toBe("tot 632.2 ms");

    const pr02Tok = PR02_SCENARIO.metricColumns.find((c) => c.key === "throughput_tok_s");
    const pr02V1Vis = PR02_SCENARIO.implementations
      .find((i) => i.id === "V1_preemptive_recompute_batcher")
      ?.runs.find((r) => r.scheduleId === "visible_dev");
    if (!pr02Tok || !pr02V1Vis) throw new Error("Missing PR-02 fixtures");
    expect(formatColumnTarget(PR02_SCENARIO, pr02Tok, getFullSelection(PR02_SCENARIO))).toBe(">= floor");
    expect(formatMetricValue(pr02Tok, pr02V1Vis)).toMatch(/^\d+ tok\/s$/);

    const pr03Amp = PR03_SCENARIO.metricColumns.find((c) => c.key === "origin_egress_amplification");
    const pr03Kib = PR03_SCENARIO.metricColumns.find((c) => c.key === "peak_node_mem_kib");
    const pr03V1Vis = PR03_SCENARIO.implementations
      .find((i) => i.id === "V1_pipelined_tree_atomic")
      ?.runs.find((r) => r.scheduleId === "visible_dev");
    if (!pr03Amp || !pr03Kib || !pr03V1Vis) throw new Error("Missing PR-03 fixtures");
    expect(formatColumnTarget(PR03_SCENARIO, pr03Amp, getFullSelection(PR03_SCENARIO))).toBe("<= 2.5x");
    expect(formatMetricValue(pr03Amp, pr03V1Vis)).toBe("1.0x");
    expect(formatMetricValue(pr03Kib, pr03V1Vis)).toBe("16 KiB");
  });

  it("uses human architecture titles on PR-02, standardized PR-01 probe labels, and non-duplicated IncidentSequence boundaries", () => {
    expect(PR02_SCENARIO.causal.architectures.map((a) => a.name)).toEqual([
      "V1 · Preemptive recompute",
      "V2 · KV swap offload",
    ]);
    expect(PR01_SCENARIO.probes.map((p) => p.label)).toEqual([
      "sqlite_pool_stats",
      "stripe_ledger",
      "crash_restart_timeline",
    ]);

    for (const scenario of [PR02_SCENARIO, PR03_SCENARIO]) {
      const probe = selectSequenceProbe(scenario);
      expect(probe).not.toBeNull();
      if (!probe) continue;
      const boundary = describeBoundary(scenario.id, probe);
      expect(boundary.rightLabel).not.toBe("Observed harness & invariant boundary");
      for (const exchange of boundary.exchanges) {
        expect(exchange.boundaryNote).not.toBe(exchange.row.summary);
      }
    }
  });

  it("handles HTTP 200 image_digest and HTTP 503 image_missing in fetchGraderHealth", async () => {
    const withDigest = await fetchGraderHealth("http://127.0.0.1:8787", async () =>
      jsonResponse({
        ok: true,
        executionMode: "container-sandbox",
        runtime: "podman",
        image: "docker.io/library/python:3.14-slim",
        image_digest: "sha256:abcdef0123456789",
        scenarios: ["pr01", "pr02", "pr03"],
      }),
    );
    expect(withDigest).toEqual({
      online: true,
      runtime: "podman",
      image: "docker.io/library/python:3.14-slim",
      imageDigest: "sha256:abcdef0123456789",
      scenarios: ["pr01", "pr02", "pr03"],
    });

    const missingImg = await fetchGraderHealth("http://127.0.0.1:8787", async () =>
      jsonResponse(
        {
          ok: false,
          executionMode: "container-sandbox",
          runtime: "podman",
          image: "localhost/proofrig-missing:never",
          image_missing: true,
          error:
            "Preloaded OCI image 'localhost/proofrig-missing:never' is missing. Build it with ./scripts/build-grader-image.",
          scenarios: ["pr01", "pr02", "pr03"],
        },
        503,
      ),
    );
    expect(missingImg).toEqual({
      online: false,
      imageMissing: true,
      runtime: "podman",
      image: "localhost/proofrig-missing:never",
      error:
        "Preloaded OCI image 'localhost/proofrig-missing:never' is missing. Build it with ./scripts/build-grader-image.",
      startCommand: START_GRADER_COMMAND,
    });
  });

  it("emits Track B --kind spec commands and normalizes hyphenated starter slugs case-insensitively", async () => {
    for (const tool of ["claude", "codex", "cursor"] as const) {
      const specCmd = getCliWorkflowCommand("PR-03", tool, "http://127.0.0.1:8787", "spec");
      expect(specCmd).toContain(
        "uv run python -m engine.cli grade --scenario pr03 --kind spec --file proofrig-pr03/spec.py --server http://127.0.0.1:8787",
      );
      const fixCmd = getCliWorkflowCommand("PR-03", tool, "http://127.0.0.1:8787", "fix");
      expect(fixCmd).toContain(
        "uv run python -m engine.cli grade --scenario pr03 --kind fix --file proofrig-pr03/fanout.py --server http://127.0.0.1:8787",
      );
    }

    expect(normalizeGraderScenarioSlug("PR-01")).toBe("pr01");
    expect(normalizeGraderScenarioSlug("pr-01")).toBe("pr01");
    expect(normalizeGraderScenarioSlug("pr01")).toBe("pr01");
    expect(normalizeGraderScenarioSlug("PR-02")).toBe("pr02");
    expect(normalizeGraderScenarioSlug("pr-03")).toBe("pr03");
    expect(normalizeGraderScenarioSlug("pr--01")).toBeNull();
    expect(normalizeGraderScenarioSlug("pr99")).toBeNull();

    const validGzip = new Uint8Array([0x1f, 0x8b, 0x08, 0x00, 0x01, 0x02]);
    const res = await handleStarterArchiveGet("PR-01", "http://127.0.0.1:8787", async (url) => {
      expect(url).toBe("http://127.0.0.1:8787/api/starters/pr01.tar.gz");
      return new Response(validGzip, { status: 200, headers: { "Content-Type": "application/gzip" } });
    });
    expect(res.status).toBe(200);
    expect(res.headers.get("Content-Disposition")).toBe('attachment; filename="proofrig-pr01-starter.tar.gz"');
  });
});
