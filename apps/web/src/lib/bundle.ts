import type { PublicProbesExport, ScenarioFixture, ScenarioId } from "../data/schema";

interface TarFileEntry {
  readonly path: string;
  readonly content: string;
  readonly mode: string;
}

const TAR_BLOCK_SIZE = 512;

function writeAscii(buf: Uint8Array, offset: number, maxLen: number, value: string): void {
  const encoder = new TextEncoder();
  const bytes = encoder.encode(value);
  const count = Math.min(bytes.length, maxLen);
  for (let i = 0; i < count; i += 1) {
    const byte = bytes[i];
    if (byte !== undefined) {
      buf[offset + i] = byte;
    }
  }
}

function writeOctal(buf: Uint8Array, offset: number, fieldLen: number, value: number): void {
  const raw = Math.max(0, value).toString(8);
  const padded = raw.padStart(fieldLen - 1, "0").slice(-(fieldLen - 1));
  writeAscii(buf, offset, fieldLen - 1, padded);
  buf[offset + fieldLen - 1] = 0;
}

function buildUstarHeader(entry: TarFileEntry, byteLength: number, mtimeSec: number): Uint8Array {
  const header = new Uint8Array(TAR_BLOCK_SIZE);
  writeAscii(header, 0, 100, entry.path);
  writeAscii(header, 100, 8, `${entry.mode}\0`);
  writeAscii(header, 108, 8, "0000000\0");
  writeAscii(header, 116, 8, "0000000\0");
  writeOctal(header, 124, 12, byteLength);
  writeOctal(header, 136, 12, mtimeSec);
  // Checksum field is filled with ASCII spaces during checksum calculation.
  for (let i = 148; i < 156; i += 1) {
    header[i] = 32;
  }
  header[156] = 48; // '0' regular file
  writeAscii(header, 257, 6, "ustar\0");
  writeAscii(header, 263, 2, "00");

  let checksum = 0;
  for (let i = 0; i < TAR_BLOCK_SIZE; i += 1) {
    checksum += header[i] ?? 0;
  }
  const chksumStr = checksum.toString(8).padStart(6, "0");
  writeAscii(header, 148, 6, chksumStr);
  header[154] = 0;
  header[155] = 32;
  return header;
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

function scenarioCliArg(scenarioId: ScenarioId): string {
  return scenarioId.toLowerCase().replace("-", "");
}

export function buildStarterTar(scenario: ScenarioFixture): Uint8Array {
  const encoder = new TextEncoder();
  const folder = `proofrig-${scenario.id.toLowerCase()}-authoring-pack`;
  const mtimeSec = 1797811200;
  const cliArg = scenarioCliArg(scenario.id);

  const readme = [
    `# ProofRig ${scenario.id} offline authoring pack`,
    "",
    `Scenario: ${scenario.title}`,
    `Capture source: ${scenario.probeCaptureLabel}`,
    "",
    "This archive is an offline spec and diff authoring pack.",
    "It does not include the ProofRig engine package or hidden mutant classifications.",
    "Zero browser API keys are required to author locally.",
    "",
    "Files:",
    "- spec.py: starter black-box invariant evaluator",
    "- pr_buggy.diff: unified diff under review",
    "- public_probes.json: recorded probe summaries and public observable schema",
    "",
    "Submitting your work:",
    "- Edit spec.py (or save a fix.patch) and paste it into ProofRig's web static signal preview.",
    `- Optional (from a separate full ProofRig repo checkout only): run the sandbox grader CLI for ${cliArg} against spec.py.`,
    "",
  ].join("\n");

  const diffText = [
    `--- a/${scenario.prFilePath}`,
    `+++ b/${scenario.prFilePath}`,
    ...scenario.diffLines.map((line) => {
      if (line.kind === "hunk") return line.text;
      if (line.kind === "add") return `+${line.text}`;
      if (line.kind === "remove") return `-${line.text}`;
      return ` ${line.text}`;
    }),
    "",
  ].join("\n");

  const publicProbesJson = `${JSON.stringify(buildPublicProbesExport(scenario), null, 2)}\n`;

  const entries: readonly TarFileEntry[] = [
    { path: `${folder}/README.md`, content: readme, mode: "0000644" },
    { path: `${folder}/spec.py`, content: `${scenario.sampleStarterSpecPy.trimEnd()}\n`, mode: "0000644" },
    { path: `${folder}/pr_buggy.diff`, content: diffText, mode: "0000644" },
    { path: `${folder}/public_probes.json`, content: publicProbesJson, mode: "0000644" },
  ];

  const chunks: Uint8Array[] = [];
  let totalBytes = 0;

  for (const entry of entries) {
    const body = encoder.encode(entry.content);
    const header = buildUstarHeader(entry, body.byteLength, mtimeSec);
    chunks.push(header);
    chunks.push(body);
    totalBytes += header.byteLength + body.byteLength;

    const rem = body.byteLength % TAR_BLOCK_SIZE;
    if (rem !== 0) {
      const pad = new Uint8Array(TAR_BLOCK_SIZE - rem);
      chunks.push(pad);
      totalBytes += pad.byteLength;
    }
  }

  // Two 512-byte zero blocks mark end of archive.
  const eof = new Uint8Array(TAR_BLOCK_SIZE * 2);
  chunks.push(eof);
  totalBytes += eof.byteLength;

  const out = new Uint8Array(totalBytes);
  let cursor = 0;
  for (const chunk of chunks) {
    out.set(chunk, cursor);
    cursor += chunk.byteLength;
  }
  return out;
}

export type LocalAgentTool = "claude" | "codex" | "cursor";

export function getCliWorkflowCommand(scenarioId: ScenarioId, tool: LocalAgentTool): string {
  const folder = `proofrig-${scenarioId.toLowerCase()}-authoring-pack`;
  const unpack = `tar -xf ${folder}.tar && cd ${folder}`;
  const finish = [
    "# Review spec.py (or fix.patch) and paste it into ProofRig's web static signal preview.",
    "# Optional: run the full sandbox grader only from a separate ProofRig repo checkout.",
  ].join("\n");

  switch (tool) {
    case "claude":
      return `${unpack}\nclaude "Read README.md, pr_buggy.diff, and public_probes.json. Edit spec.py using only public observables."\n${finish}`;
    case "codex":
      return `${unpack}\ncodex "Review pr_buggy.diff and public_probes.json. Update spec.py with leak-free checks across retries and restarts."\n${finish}`;
    case "cursor":
      return `${unpack}\ncursor .\n# Ask Cursor Agent to read pr_buggy.diff and public_probes.json and complete spec.py.\n${finish}`;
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
