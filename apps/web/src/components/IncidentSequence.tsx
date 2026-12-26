import { useId, useRef, useState } from "react";
import type { ProbeDefinition, ProbeTraceRow, ScenarioFixture } from "../data/schema";

interface IncidentSequenceProps {
  readonly scenario: ScenarioFixture;
}

interface SequenceExchange {
  readonly row: ProbeTraceRow;
  readonly boundaryNote: string;
  readonly crossesBoundary: boolean;
}

export function selectSequenceProbe(scenario: ScenarioFixture): ProbeDefinition | null {
  const crashProbe = scenario.probes.find((p) => p.id === "crash_restart_timeline");
  if (crashProbe && crashProbe.traceRows.length > 0) {
    return crashProbe;
  }
  const richest = scenario.probes.toSorted((a, b) => b.traceRows.length - a.traceRows.length)[0];
  return richest && richest.traceRows.length > 0 ? richest : null;
}

export function describeBoundary(
  scenarioId: string,
  probe: ProbeDefinition,
): {
  readonly leftLabel: string;
  readonly rightLabel: string;
  readonly exchanges: readonly SequenceExchange[];
} {
  if (scenarioId === "PR-01" && probe.id === "crash_restart_timeline") {
    return {
      leftLabel: "Volatile process RAM (instance-1 / instance-2)",
      rightLabel: "Durable & external state (SQLite / Stripe)",
      exchanges: probe.traceRows.map((row, idx) => {
        if (idx === 0) {
          return {
            row,
            crossesBoundary: true,
            boundaryNote: "Crosses to Stripe: external charges commit before local DB writes.",
          };
        }
        if (idx === 1) {
          return {
            row,
            crossesBoundary: false,
            boundaryNote: "Stays inside instance-1 RAM: failed DB commit queues only in memory.",
          };
        }
        return {
          row,
          crossesBoundary: true,
          boundaryNote: "Process boundary reset: instance-2 boots empty while Stripe retains charges.",
        };
      }),
    };
  }
  return {
    leftLabel: "Candidate service / worker",
    rightLabel: "Observed harness & invariant boundary",
    exchanges: probe.traceRows.map((row) => ({
      row,
      crossesBoundary: row.severity !== "ok",
      boundaryNote: row.summary,
    })),
  };
}

export function IncidentSequence({ scenario }: IncidentSequenceProps) {
  const idBase = useId();
  const probe = selectSequenceProbe(scenario);
  const [activeIndex, setActiveIndex] = useState(0);
  const stepRefs = useRef<Array<HTMLButtonElement | null>>([]);

  if (!probe) {
    return null;
  }

  const { leftLabel, rightLabel, exchanges } = describeBoundary(scenario.id, probe);
  const clampedIndex = Math.min(activeIndex, exchanges.length - 1);
  const active = exchanges[clampedIndex];

  function move(delta: number) {
    setActiveIndex((cur) => {
      const next = cur + delta;
      if (next < 0) return 0;
      if (next >= exchanges.length) return exchanges.length - 1;
      return next;
    });
  }

  function focusStep(nextIdx: number) {
    setActiveIndex(nextIdx);
    stepRefs.current[nextIdx]?.focus();
  }

  function handleStepKeyDown(event: React.KeyboardEvent, idx: number) {
    if (event.key === "ArrowRight" || event.key === "ArrowDown") {
      event.preventDefault();
      focusStep(Math.min(exchanges.length - 1, idx + 1));
    } else if (event.key === "ArrowLeft" || event.key === "ArrowUp") {
      event.preventDefault();
      focusStep(Math.max(0, idx - 1));
    } else if (event.key === "Home") {
      event.preventDefault();
      focusStep(0);
    } else if (event.key === "End") {
      event.preventDefault();
      focusStep(exchanges.length - 1);
    }
  }

  return (
    <section className="panel incident-sequence" aria-labelledby={`${idBase}-heading`}>
      <div className="panel-head">
        <div>
          <h2 id={`${idBase}-heading`} className="panel-title">
            Recorded fault sequence ({probe.label})
          </h2>
          <p className="panel-subtitle">{probe.description}</p>
        </div>
        <div className="seq-controls" role="group" aria-label="Sequence step navigation">
          <button type="button" className="btn-secondary mono" disabled={clampedIndex === 0} onClick={() => move(-1)}>
            Previous
          </button>
          <span className="mono seq-counter">
            {clampedIndex + 1} / {exchanges.length}
          </span>
          <button
            type="button"
            className="btn-secondary mono"
            disabled={clampedIndex === exchanges.length - 1}
            onClick={() => move(1)}
          >
            Next
          </button>
        </div>
      </div>

      <div className="seq-boundary-bar mono" aria-label="Execution boundary">
        <span className="seq-zone-left">{leftLabel}</span>
        <span className="seq-zone-divider" aria-hidden="true">
          |
        </span>
        <span className="seq-zone-right">{rightLabel}</span>
      </div>

      <ol className="seq-steps" aria-label="Recorded incident steps">
        {exchanges.map((item, idx) => {
          const isSelected = idx === clampedIndex;
          const cueClass =
            item.row.cue === "PASS"
              ? "badge-ok"
              : item.row.cue === "WARN" || item.row.cue === "SLOW" || item.row.cue === "INFO"
                ? "badge-warn"
                : "badge-fail";
          return (
            <li key={item.row.id} className={`seq-step-item${isSelected ? " is-active" : ""}`}>
              <button
                ref={(el) => {
                  stepRefs.current[idx] = el;
                }}
                type="button"
                className="seq-step-btn"
                aria-pressed={isSelected}
                onClick={() => setActiveIndex(idx)}
                onKeyDown={(ev) => handleStepKeyDown(ev, idx)}
              >
                <span className="seq-step-time mono">
                  {idx + 1}. t+{item.row.timeMs} ms
                </span>
                <span className="seq-step-actor mono">{item.row.actor}</span>
                <span className="seq-step-event">{item.row.event}</span>
                <span className={`badge mono ${cueClass}`}>{item.row.cue}</span>
                <span className="seq-step-status mono">{item.row.status}</span>
              </button>
              <p className="seq-step-boundary mono">{item.boundaryNote}</p>
            </li>
          );
        })}
      </ol>

      {active ? (
        <div className="seq-detail" aria-live="polite" data-testid="incident-sequence-detail">
          <div className="seq-detail-head">
            <strong className="mono">
              Step {clampedIndex + 1} · {active.row.actor} · t+{active.row.timeMs} ms
            </strong>
            <span className="mono">{active.row.status}</span>
          </div>
          <p>{active.row.summary}</p>
          <ul className="seq-evidence-list mono">
            {active.row.evidence.map((line) => (
              <li key={line}>{line}</li>
            ))}
          </ul>
        </div>
      ) : null}
    </section>
  );
}
