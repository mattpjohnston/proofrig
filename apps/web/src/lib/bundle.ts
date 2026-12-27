import type { ProbeDefinition, PublicProbesExport, ScenarioFixture, ScenarioId } from "../data/schema";
import { DEFAULT_GRADER_URL, toGraderScenarioSlug, type SubmissionKind } from "./submission";

export type LocalAgentTool = "claude" | "codex" | "cursor";

const STARTER_FIX_FILES: Readonly<Record<ScenarioId, string>> = {
  "PR-01": "checkout.py",
  "PR-02": "scheduler.py",
  "PR-03": "fanout.py",
};

const WITHHELD_EXPORT_PATTERNS: readonly RegExp[] = [
  /withheld_[a-z0-9_]+/i,
  /crash_restart/i,
  /crash-\d+/i,
  /\(crash\)/i,
  /payment_outbox/i,
  /saga_journal/i,
  /\boutbox\b/i,
  /\bsaga\b/i,
  /cancel_prefill/i,
  /cancel_queued/i,
  /129\.0\s*ms/i,
  /node-2\s+degraded/i,
  /4\s*KiB\/s/i,
  /bit-flip/i,
  /node-3/i,
  /node-6/i,
  /torn_zero_tail/i,
  /torn\s+chunk/i,
  /corrupted_chunks/i,
  /chunk\s+5\b/i,
  /chunk\s+10\b/i,
  /\.part\b/i,
  /tree\s+and\s+swarm/i,
  /engine[./]pr0[1-3]/i,
  /grader\.py/i,
];

function containsWithheldToken(text: string): boolean {
  return WITHHELD_EXPORT_PATTERNS.some((pattern) => pattern.test(text));
}

function sanitizeEvidenceLine(line: string): string | null {
  // Strip parenthetical withheld comparisons like "(16 in withheld_eval)" while keeping visible_dev facts.
  const stripped = line
    .replace(/\s*\([^)]*withheld_[^)]*\)/gi, "")
    .replace(/\s*\([^)]*tree and swarm[^)]*\)/gi, "")
    .trim();
  if (stripped.length === 0 || containsWithheldToken(stripped)) {
    return null;
  }
  return stripped;
}

function sanitizeProbeCommand(command: string, scenarioId: ScenarioId): string {
  if (!containsWithheldToken(command)) {
    return command;
  }
  if (scenarioId === "PR-03") {
    return "python3 run_trace.py (visible_dev, 8 nodes, 512 KiB)";
  }
  if (scenarioId === "PR-02") {
    return "python3 run_bench.py (visible_dev, 256 KV blocks)";
  }
  return "python3 run_bench.py (visible_dev)";
}

function buildPr02VisibleDevProbe(scenario: ScenarioFixture): ProbeDefinition | null {
  const baseline = scenario.implementations.find((impl) => impl.id === "M0_buggy_ai_pr");
  const visibleRun = baseline?.runs.find((run) => run.scheduleId === "visible_dev");
  if (!visibleRun) {
    return null;
  }
  const m = visibleRun.metrics;
  const totalReq = Math.round(m["total_requests"] ?? 5);
  const completedReq = Math.round(m["completed_requests"] ?? totalReq);
  const shortTtft = (m["short_prompt_ttft_p99_ms"] ?? 31.0).toFixed(1);
  const tpot = (m["tpot_p99_ms"] ?? 1.0).toFixed(1);
  const rate = (m["throughput_tok_s"] ?? 2506.33).toFixed(1);
  const peakBlocks = Math.round(m["peak_kv_blocks_used"] ?? 131);
  const capacityBlocks = Math.round(m["kv_blocks_capacity"] ?? 256);
  const oomErrors = Math.round(m["kv_oom_errors"] ?? 0);
  const leakedBlocks = Math.round(m["leaked_kv_blocks_after_drain"] ?? 0);

  return {
    id: "visible_dev_baseline",
    label: "visible_dev_baseline",
    command: "python3 run_bench.py (visible_dev, 256 KV blocks)",
    description: "Open development baseline on 5 sequential and short prompts with zero cancellations.",
    readings: [
      { label: "Short TTFT p99 (visible_dev)", value: shortTtft, unit: "ms", severity: "ok", cue: "PASS" },
      { label: "TPOT p99 (visible_dev)", value: tpot, unit: "ms", severity: "ok", cue: "PASS" },
      { label: "Throughput (visible_dev)", value: rate, unit: "tok/s", severity: "ok", cue: "PASS" },
      {
        label: "Peak KV used (visible_dev)",
        value: `${peakBlocks}/${capacityBlocks}`,
        severity: "ok",
        cue: "PASS",
      },
    ],
    traceRows: [
      {
        id: "pr02-vis-r1",
        timeMs: 31,
        actor: "scheduler",
        event: "visible_dev baseline completed without OOM or leaked blocks",
        status: `${completedReq}/${totalReq} ok`,
        severity: "ok",
        cue: "PASS",
        summary: "All 5 open development prompts completed within the 40 ms short-prompt TTFT target.",
        evidence: [
          `schedule=visible_dev, total_requests=${totalReq}, completed_requests=${completedReq}`,
          `short_prompt_ttft_p99_ms=${shortTtft}, tpot_p99_ms=${tpot}, throughput_tok_s=${rate}`,
          `peak_kv_blocks_used=${peakBlocks}/${capacityBlocks}, kv_oom_errors=${oomErrors}, leaked_kv_blocks_after_drain=${leakedBlocks}`,
        ],
      },
    ],
  };
}

function sanitizePublicProbes(scenario: ScenarioFixture): readonly ProbeDefinition[] {
  const sanitized: ProbeDefinition[] = [];

  for (const probe of scenario.probes) {
    if (!probe.command.includes("visible_dev")) {
      continue;
    }
    if (containsWithheldToken(probe.id) || containsWithheldToken(probe.label)) {
      continue;
    }

    const readings = probe.readings.filter(
      (reading) => !containsWithheldToken(reading.label) && !containsWithheldToken(reading.value),
    );
    const traceRows = probe.traceRows
      .filter(
        (row) =>
          !containsWithheldToken(row.actor) &&
          !containsWithheldToken(row.event) &&
          !containsWithheldToken(row.status) &&
          !containsWithheldToken(row.summary),
      )
      .map((row) => ({
        ...row,
        evidence: row.evidence.map(sanitizeEvidenceLine).filter((line): line is string => line !== null),
      }))
      .filter((row) => row.evidence.length > 0);

    if (readings.length === 0 && traceRows.length === 0) {
      continue;
    }

    sanitized.push({
      ...probe,
      command: sanitizeProbeCommand(probe.command, scenario.id),
      readings,
      traceRows,
    });
  }

  if (sanitized.length === 0 && scenario.id === "PR-02") {
    const visibleBaseline = buildPr02VisibleDevProbe(scenario);
    if (visibleBaseline !== null) {
      return [visibleBaseline];
    }
  }

  return sanitized;
}

export function getStarterFileName(scenarioId: ScenarioId): string {
  return STARTER_FIX_FILES[scenarioId];
}

export function getStarterDownloadFilename(scenarioId: ScenarioId): string {
  const slug = toGraderScenarioSlug(scenarioId);
  return `proofrig-${slug}-starter.tar.gz`;
}

export function getAppStarterDownloadPath(scenarioId: ScenarioId): string {
  const slug = toGraderScenarioSlug(scenarioId);
  return `/api/starter/${slug}`;
}

export function getStarterDownloadUrl(graderOrigin: string, scenarioId: ScenarioId): string {
  const origin = graderOrigin.trim().replace(/\/+$/, "");
  const slug = toGraderScenarioSlug(scenarioId);
  return `${origin}/api/starters/${slug}.tar.gz`;
}

export function buildPublicProbesExport(scenario: ScenarioFixture): PublicProbesExport {
  return {
    schemaVersion: scenario.schemaVersion,
    scenarioId: scenario.id,
    title: scenario.title,
    source: scenario.source,
    probeCaptureLabel: `Public visible_dev baseline capture for ${scenario.id}`,
    threshold: scenario.threshold,
    observableColumns: scenario.metricColumns,
    probes: sanitizePublicProbes(scenario),
  };
}

export function getCliWorkflowCommand(
  scenarioId: ScenarioId,
  tool: LocalAgentTool,
  graderOrigin: string = DEFAULT_GRADER_URL,
  kind: SubmissionKind = "fix",
): string {
  const slug = toGraderScenarioSlug(scenarioId);
  const repoDir = `proofrig-${slug}`;
  const targetFile = kind === "spec" ? "spec.py" : getStarterFileName(scenarioId);
  const targetPath = `${repoDir}/${targetFile}`;
  const server = graderOrigin.trim().replace(/\/+$/, "");
  const initStep = `uv run python -m engine.cli init ${slug}\n(cd ${repoDir} && python3 -m unittest discover -s tests -v)`;
  const gradeStep = `uv run python -m engine.cli grade --scenario ${slug} --kind ${kind} --file ${targetPath} --server ${server}`;

  if (kind === "spec") {
    switch (tool) {
      case "claude":
        return `${initStep}\nclaude "Read ${repoDir}/README.md and ${targetPath}. Implement invariant checks in spec.py without weakening tests."\n${gradeStep}`;
      case "codex":
        return `${initStep}\ncodex "Inspect ${targetPath} and ${repoDir}/tests/. Implement invariant checks in spec.py for retries, cancellation, and restarts."\n${gradeStep}`;
      case "cursor":
        return `${initStep}\ncursor ${repoDir}\n# Ask Cursor Agent to read README.md and implement ${targetFile}.\n${gradeStep}`;
      default: {
        const unreachable: never = tool;
        throw new Error(`Unsupported tool: ${String(unreachable)}`);
      }
    }
  }

  switch (tool) {
    case "claude":
      return `${initStep}\nclaude "Read ${repoDir}/README.md and ${targetPath}. Fix the service without weakening tests."\n${gradeStep}`;
    case "codex":
      return `${initStep}\ncodex "Inspect ${targetPath} and ${repoDir}/tests/. Fix failures across retries, cancellation, and restarts."\n${gradeStep}`;
    case "cursor":
      return `${initStep}\ncursor ${repoDir}\n# Ask Cursor Agent to read README.md and fix ${targetFile}.\n${gradeStep}`;
    default: {
      const unreachable: never = tool;
      throw new Error(`Unsupported tool: ${String(unreachable)}`);
    }
  }
}

export function triggerBlobDownload(bytes: Uint8Array | string, filename: string, mimeType: string): void {
  const blobPart: BlobPart = typeof bytes === "string" ? bytes : new Uint8Array(bytes);
  const blob = new Blob([blobPart], { type: mimeType });
  const url = URL.createObjectURL(blob);
  const anchor = document.createElement("a");
  anchor.href = url;
  anchor.download = filename;
  document.body.appendChild(anchor);
  anchor.click();
  anchor.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
