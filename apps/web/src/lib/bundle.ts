import type { PublicProbesExport, ScenarioFixture, ScenarioId } from "../data/schema";
import { DEFAULT_GRADER_URL, toGraderScenarioSlug } from "./submission";

export type LocalAgentTool = "claude" | "codex" | "cursor";

const STARTER_FIX_FILES: Readonly<Record<ScenarioId, string>> = {
  "PR-01": "checkout.py",
  "PR-02": "scheduler.py",
  "PR-03": "fanout.py",
};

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
    probeCaptureLabel: scenario.probeCaptureLabel,
    threshold: scenario.threshold,
    observableColumns: scenario.metricColumns,
    probes: scenario.probes,
  };
}

export function getCliWorkflowCommand(
  scenarioId: ScenarioId,
  tool: LocalAgentTool,
  graderOrigin: string = DEFAULT_GRADER_URL,
): string {
  const slug = toGraderScenarioSlug(scenarioId);
  const repoDir = `proofrig-${slug}`;
  const fixFile = getStarterFileName(scenarioId);
  const fixPath = `${repoDir}/${fixFile}`;
  const server = graderOrigin.trim().replace(/\/+$/, "");
  const initStep = `uv run python -m engine.cli init ${slug}\n(cd ${repoDir} && python3 -m unittest discover -s tests -v)`;
  const gradeStep = `uv run python -m engine.cli grade --scenario ${slug} --kind fix --file ${fixPath} --server ${server}`;

  switch (tool) {
    case "claude":
      return `${initStep}\nclaude "Read ${repoDir}/README.md and ${fixPath}. Fix the service without weakening tests."\n${gradeStep}`;
    case "codex":
      return `${initStep}\ncodex "Inspect ${fixPath} and ${repoDir}/tests/. Fix failures across retries, cancellation, and restarts."\n${gradeStep}`;
    case "cursor":
      return `${initStep}\ncursor ${repoDir}\n# Ask Cursor Agent to read README.md and fix ${fixFile}.\n${gradeStep}`;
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
