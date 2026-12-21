import type { DiffLine, ScenarioFixture } from "../data/schema";

interface DiffInspectorProps {
  readonly scenario: ScenarioFixture;
  readonly flaggedIndices: readonly number[];
  readonly revealNotes: boolean;
  readonly onToggleFlag: (lineIndex: number) => void;
  readonly onClearFlags: () => void;
}

function linePrefix(kind: DiffLine["kind"]): string {
  switch (kind) {
    case "add":
      return "+";
    case "remove":
      return "-";
    case "context":
      return " ";
    case "hunk":
      return "@";
    default: {
      const unreachable: never = kind;
      throw new Error(`Unsupported diff line kind: ${String(unreachable)}`);
    }
  }
}

export function DiffInspector({
  scenario,
  flaggedIndices,
  revealNotes,
  onToggleFlag,
  onClearFlags,
}: DiffInspectorProps) {
  const flaggedSet = new Set(flaggedIndices);

  return (
    <section className="panel" aria-labelledby="diff-heading">
      <div className="panel-head">
        <div>
          <h2 id="diff-heading" className="panel-title">
            Pull request diff
          </h2>
          <p className="panel-subtitle mono">
            {scenario.prFilePath} · branch {scenario.prBranch}
          </p>
        </div>
        <div className="panel-meta-row">
          <span className="badge badge-neutral mono">UNIT TESTS: PASS</span>
          {flaggedIndices.length > 0 ? (
            <button type="button" className="btn btn-link btn-compact mono" onClick={onClearFlags}>
              Clear flags ({flaggedIndices.length})
            </button>
          ) : null}
        </div>
      </div>

      <div className="diff-bar">
        <span className="diff-pr-title">{scenario.prTitle}</span>
        <span className="muted-sm mono">{scenario.prUnitTestNote}</span>
      </div>

      <div className="diff-hint-row">
        <span>
          {revealNotes
            ? "Post-replay notes appear inline under lines tied to recorded failures. You can still toggle your own risk flags."
            : "Select any added or removed line to flag a suspected risk. Explanatory notes stay hidden until you run replay."}
        </span>
        <span className="mono muted-sm">{flaggedIndices.length} flagged</span>
      </div>

      <div className="diff-scroll" tabIndex={0} role="region" aria-label={`Unified diff for ${scenario.prFilePath}`}>
        <div className="diff-table" role="list">
          {scenario.diffLines.map((line, index) => {
            const isFlagged = flaggedSet.has(index);
            const isInteractive = line.kind === "add" || line.kind === "remove";
            const showNote = revealNotes && line.postReplayNote !== undefined;

            if (line.kind === "hunk") {
              return (
                <div key={`${index}-${line.text}`} className="diff-row diff-hunk mono" role="listitem">
                  <span className="diff-ln" aria-hidden="true">
                    ...
                  </span>
                  <span className="diff-ln" aria-hidden="true">
                    ...
                  </span>
                  <span className="diff-code">{line.text}</span>
                </div>
              );
            }

            return (
              <div
                key={`${index}-${line.oldLineNo ?? "n"}-${line.newLineNo ?? "n"}`}
                className={`diff-row diff-${line.kind}${isFlagged ? " diff-flagged" : ""}`}
                role="listitem"
              >
                <span className="diff-ln mono">{line.oldLineNo ?? ""}</span>
                <span className="diff-ln mono">{line.newLineNo ?? ""}</span>
                <div className="diff-content">
                  {isInteractive ? (
                    <button
                      type="button"
                      className="diff-line-btn mono"
                      aria-pressed={isFlagged}
                      onClick={() => onToggleFlag(index)}
                    >
                      <span className="diff-sign" aria-hidden="true">
                        {linePrefix(line.kind)}
                      </span>
                      <span className="diff-text">
                        <span className="visually-hidden">
                          {line.kind === "add" ? "Added line: " : "Removed line: "}
                        </span>
                        {line.text}
                      </span>
                      <span className="diff-flag-tag">{isFlagged ? "FLAGGED" : "FLAG"}</span>
                    </button>
                  ) : (
                    <div className="diff-line-static mono">
                      <span className="diff-sign" aria-hidden="true">
                        {linePrefix(line.kind)}
                      </span>
                      <span className="diff-text">{line.text}</span>
                    </div>
                  )}
                  {showNote ? (
                    <p className="diff-post-note">
                      <span className="badge badge-warn mono">NOTE</span> {line.postReplayNote}
                    </p>
                  ) : null}
                </div>
              </div>
            );
          })}
        </div>
      </div>
    </section>
  );
}
