import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { PR01_SCENARIO, PR02_SCENARIO, PR03_SCENARIO, SCENARIOS } from "../src/data/scenarios";
import { buildStarterTar, getCliWorkflowCommand } from "../src/lib/bundle";
import {
  FixtureValidationError,
  getDefaultSelection,
  getFullSelection,
  gradeInvariantSelection,
  parseUnifiedDiffText,
  validateScenarioFixture,
  validateUnifiedDiffText,
} from "../src/lib/grading";
import { MAX_SUBMISSION_BYTES, SubmissionInputSchema, evaluateLocalPreviewSubmission } from "../src/lib/submission";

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
      expect(validateUnifiedDiffText(scenario.samplePatchDiff), `${scenario.id} samplePatchDiff`).toEqual([]);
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

  it("rejects empty/universal signal matchers, invalid schedule gates, empty metric checks, and bad predicate targets", () => {
    const emptyMatcherArray = {
      ...PR01_SCENARIO,
      invariants: PR01_SCENARIO.invariants.map((rule, idx) => (idx === 0 ? { ...rule, signalMatchers: [] } : rule)),
    };
    expect(validateScenarioFixture(emptyMatcherArray).some((msg) => msg.includes("at least one signal matcher"))).toBe(
      true,
    );

    for (const badPattern of ["", "   ", "(?:)", ".*", "a*", ".+", "[\\s\\S]+", "\\S+", "\\b\\w+\\.\\w+\\b"]) {
      const badMatcher = {
        ...PR01_SCENARIO,
        invariants: PR01_SCENARIO.invariants.map((rule, idx) =>
          idx === 0 ? { ...rule, signalMatchers: [{ pattern: badPattern }] } : rule,
        ),
      };
      expect(validateScenarioFixture(badMatcher).length, `pattern "${badPattern}"`).toBeGreaterThan(0);
    }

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

    // Body lines literally starting with "--- " or "+++ " inside hunk counts must parse cleanly.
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

describe("Submission schema strictness and static signal preview", () => {
  it("rejects extra unknown keys and preserves raw input without trimming", () => {
    const extraKey = SubmissionInputSchema.safeParse({
      scenarioId: "PR-01",
      kind: "spec_py",
      label: "my-spec",
      content: PR01_SCENARIO.samplePassingSpecPy,
      unexpected: true,
    });
    expect(extraKey.success).toBe(false);

    const untrimmed = `  ${PR01_SCENARIO.samplePassingSpecPy}  `;
    const parsed = SubmissionInputSchema.safeParse({
      scenarioId: "PR-01",
      kind: "spec_py",
      label: "  padded label  ",
      content: untrimmed,
    });
    expect(parsed.success).toBe(true);
    if (parsed.success) {
      expect(parsed.data.content).toBe(untrimmed);
      expect(parsed.data.label).toBe("  padded label  ");
    }
  });

  it("enforces UTF-8 byte limits instead of UTF-16 code unit length", () => {
    // 20,000 four-byte emoji chars = 40,000 UTF-16 units (< 65,536) but 80,000 UTF-8 bytes (> 65,536).
    const multiByte = `def spec(t):\n    # ${"🚀".repeat(20_000)}\n    return True\n`;
    expect(multiByte.length).toBeLessThan(MAX_SUBMISSION_BYTES);
    const parsed = SubmissionInputSchema.safeParse({
      scenarioId: "PR-01",
      kind: "spec_py",
      label: "utf8-check",
      content: multiByte,
    });
    expect(parsed.success).toBe(false);
  });

  it("counts non-whitespace Unicode code points when enforcing the minimum content rule", () => {
    const mostlyWhitespace = `abcde${" ".repeat(30)}`;
    const parsedSpaces = SubmissionInputSchema.safeParse({
      scenarioId: "PR-01",
      kind: "spec_py",
      label: "spaces-check",
      content: mostlyWhitespace,
    });
    expect(parsedSpaces.success).toBe(false);

    // 10 supplementary Unicode chars = 20 UTF-16 code units, only 10 code points.
    const tenSupplementaryChars = "🚀".repeat(10);
    expect(tenSupplementaryChars.length).toBe(20);
    const parsedEmoji = SubmissionInputSchema.safeParse({
      scenarioId: "PR-01",
      kind: "spec_py",
      label: "codepoint-check",
      content: tenSupplementaryChars,
    });
    expect(parsedEmoji.success).toBe(false);
  });

  it("does not credit deleted invariant checks in unified diff patch submissions", () => {
    const deletingPatch = [
      "--- a/engine/pr01_checkout/service.py",
      "+++ b/engine/pr01_checkout/service.py",
      "@@ -10,2 +10,2 @@ class CheckoutService:",
      "-    if duplicate_charges > 0:",
      "-        return False",
      "+    # stripped check",
      "+    return True",
      "",
    ].join("\n");
    const result = evaluateLocalPreviewSubmission({
      scenarioId: "PR-01",
      kind: "patch_diff",
      label: "delete-check",
      content: deletingPatch,
    });
    expect(result.status).toBe("preview_completed");
    if (result.status === "preview_completed") {
      expect(result.detectedRuleIds).not.toContain("no_duplicates");
      expect(result.missingRuleIds).toContain("no_duplicates");
    }
  });

  it("returns validation_error for invalid spec or malformed patch instead of simulated grade", () => {
    const missingFn = evaluateLocalPreviewSubmission({
      scenarioId: "PR-01",
      kind: "spec_py",
      label: "bad-spec",
      content: "x = 1\ny = 2\nz = x + y\nprint(z)\n",
    });
    expect(missingFn.status).toBe("validation_error");

    const badPatch = evaluateLocalPreviewSubmission({
      scenarioId: "PR-01",
      kind: "patch_diff",
      label: "bad-patch",
      content: "not a unified diff at all, just plain prose over twenty chars",
    });
    expect(badPatch.status).toBe("validation_error");

    const mismatchedHunk = evaluateLocalPreviewSubmission({
      scenarioId: "PR-01",
      kind: "patch_diff",
      label: "bad-hunk",
      content: "--- a/x.py\n+++ b/x.py\n@@ -1,5 +1,5 @@\n+only_one_line\n",
    });
    expect(mismatchedHunk.status).toBe("validation_error");
  });

  it("returns NOT EXECUTED preview results and flags ground-truth leakage", () => {
    for (const scenario of SCENARIOS) {
      const expectedDefects = scenario.implementations.filter((impl) => !impl.expectedSafe).length;
      const complete = evaluateLocalPreviewSubmission({
        scenarioId: scenario.id,
        kind: "spec_py",
        label: `complete-${scenario.id}`,
        content: scenario.samplePassingSpecPy,
      });
      expect(complete.status, scenario.id).toBe("preview_completed");
      if (complete.status === "preview_completed") {
        expect(complete.executionStatus, scenario.id).toBe("NOT EXECUTED");
        expect(complete.missingRuleIds, scenario.id).toEqual([]);
        expect(complete.simulatedCoverage.passed, scenario.id).toBe(true);
        expect(complete.simulatedCoverage.defectsCaught, scenario.id).toBe(expectedDefects);
        expect(complete.leakageViolation, scenario.id).toBe(false);
      }
    }

    const leaked = evaluateLocalPreviewSubmission({
      scenarioId: "PR-01",
      kind: "spec_py",
      label: "leaked",
      content: "def spec(t) -> bool:\n    return bool(t.expected_safe)\n",
    });
    expect(leaked.status).toBe("preview_completed");
    if (leaked.status === "preview_completed") {
      expect(leaked.leakageViolation).toBe(true);
      expect(leaked.simulatedCoverage.defectsCaught).toBe(0);
    }
  });
});

describe("Offline authoring pack POSIX tar archives", () => {
  it("extracts cleanly with real system tar and excludes hidden mutant classifications", () => {
    const tempDir = mkdtempSync(join(tmpdir(), "proofrig-tar-test-"));
    try {
      for (const scenario of SCENARIOS) {
        const tarBytes = buildStarterTar(scenario);
        const tarPath = join(tempDir, `${scenario.id}.tar`);
        const extractDir = join(tempDir, `extract-${scenario.id}`);
        writeFileSync(tarPath, tarBytes);

        const listed = execFileSync("tar", ["-tf", tarPath], { encoding: "utf8" }).trim().split("\n");
        const prefix = `proofrig-${scenario.id.toLowerCase()}-authoring-pack`;
        expect(listed).toEqual([
          `${prefix}/README.md`,
          `${prefix}/spec.py`,
          `${prefix}/pr_buggy.diff`,
          `${prefix}/public_probes.json`,
        ]);

        execFileSync("mkdir", ["-p", extractDir]);
        execFileSync("tar", ["-xf", tarPath, "-C", extractDir]);

        const diffText = readFileSync(join(extractDir, prefix, "pr_buggy.diff"), "utf8");
        expect(validateUnifiedDiffText(diffText), `${scenario.id} archived diff`).toEqual([]);

        const probesJson = readFileSync(join(extractDir, prefix, "public_probes.json"), "utf8");
        expect(probesJson).not.toContain("expected_safe");
        expect(probesJson).not.toContain("implementations");
        expect(probesJson).not.toContain("shortMechanism");
        expect(probesJson).not.toContain("postReplayNote");
        for (const impl of scenario.implementations) {
          expect(probesJson).not.toContain(impl.id);
        }

        const cmd = getCliWorkflowCommand(scenario.id, "claude");
        expect(cmd).not.toContain("engine.pr01_checkout.grader");
        expect(cmd).not.toContain("python3 -m engine.sandbox.cli");
        expect(cmd).toContain("public_probes.json");
        expect(cmd).toContain("web static signal preview");
      }
    } finally {
      rmSync(tempDir, { recursive: true, force: true });
    }
  });
});

describe("BYOP form transport safety", () => {
  it("declares explicit POST method and guards submission until hydration", () => {
    const byopSource = readFileSync(join(process.cwd(), "src/components/ByopView.tsx"), "utf8");
    expect(byopSource).toContain('method="post"');
    expect(byopSource).toContain("disabled={!hydrated || isPending}");
    expect(byopSource).toContain("<noscript>");
  });
});
