import type { CueLabel } from "../data/schema";

export type CueTone = "ok" | "neutral" | "warn" | "fail";

export function toneForCue(cue: CueLabel): CueTone {
  switch (cue) {
    case "PASS":
      return "ok";
    case "INFO":
      return "neutral";
    case "WARN":
    case "SLOW":
      return "warn";
    case "FAIL":
    case "ORPHAN":
    case "DUP":
    case "5XX":
    case "OOM":
    case "LEAK":
    case "CORRUPT":
    case "STALL":
      return "fail";
    default: {
      const unreachable: never = cue;
      throw new Error(`Unsupported cue: ${String(unreachable)}`);
    }
  }
}

export function badgeClassForCue(cue: CueLabel): string {
  return `badge-${toneForCue(cue)}`;
}

export function colorVarForCue(cue: CueLabel): string {
  const tone = toneForCue(cue);
  switch (tone) {
    case "ok":
      return "var(--ink-pass)";
    case "neutral":
      return "var(--ink-muted)";
    case "warn":
      return "var(--amber)";
    case "fail":
      return "var(--crimson)";
    default: {
      const unreachable: never = tone;
      throw new Error(`Unsupported cue tone: ${String(unreachable)}`);
    }
  }
}
