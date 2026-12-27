import { useId, useRef, useState, type KeyboardEvent } from "react";
import type { ScenarioFixture } from "../data/schema";
import { badgeClassForCue } from "../lib/cues";

interface ProbeConsoleProps {
  readonly scenario: ScenarioFixture;
}

export function ProbeConsole({ scenario }: ProbeConsoleProps) {
  const idBase = useId();
  const [activeProbeIndex, setActiveProbeIndex] = useState(0);
  const [expandedRowId, setExpandedRowId] = useState<string | null>(null);
  const tabRefs = useRef<(HTMLButtonElement | null)[]>([]);

  const clampedIndex = Math.min(activeProbeIndex, Math.max(0, scenario.probes.length - 1));
  const activeProbe = scenario.probes[clampedIndex] ?? scenario.probes[0];

  if (!activeProbe) {
    return null;
  }

  function selectProbe(index: number, focusTab: boolean): void {
    const next = (index + scenario.probes.length) % scenario.probes.length;
    setActiveProbeIndex(next);
    setExpandedRowId(null);
    if (focusTab) {
      const btn = tabRefs.current[next];
      btn?.focus();
      btn?.scrollIntoView({ block: "nearest", inline: "nearest" });
    }
  }

  function handleTabKeyDown(event: KeyboardEvent<HTMLButtonElement>, index: number): void {
    switch (event.key) {
      case "ArrowRight":
        event.preventDefault();
        selectProbe(index + 1, true);
        break;
      case "ArrowLeft":
        event.preventDefault();
        selectProbe(index - 1, true);
        break;
      case "Home":
        event.preventDefault();
        selectProbe(0, true);
        break;
      case "End":
        event.preventDefault();
        selectProbe(scenario.probes.length - 1, true);
        break;
      default:
        break;
    }
  }

  return (
    <section className="panel" aria-labelledby={`${idBase}-heading`}>
      <div className="panel-head">
        <div>
          <h2 id={`${idBase}-heading`} className="panel-title">
            Recorded probes and traces
          </h2>
          <p className="panel-subtitle">{scenario.probeCaptureLabel}</p>
        </div>
        <span className="badge badge-neutral mono">
          {scenario.source === "live-engine" ? "ENGINE CAPTURE" : "PREVIEW FIXTURE"}
        </span>
      </div>

      <div className="probe-tablist" role="tablist" aria-label={`Recorded probes for ${scenario.code}`}>
        {scenario.probes.map((probe, index) => {
          const isSelected = index === clampedIndex;
          return (
            <button
              key={probe.id}
              ref={(el) => {
                tabRefs.current[index] = el;
              }}
              type="button"
              id={`${idBase}-tab-${probe.id}`}
              role="tab"
              aria-selected={isSelected}
              tabIndex={isSelected ? 0 : -1}
              className="probe-tab mono"
              onClick={() => selectProbe(index, false)}
              onKeyDown={(e) => handleTabKeyDown(e, index)}
            >
              {probe.label}
            </button>
          );
        })}
      </div>

      <div role="tabpanel" aria-labelledby={`${idBase}-tab-${activeProbe.id}`} className="probe-tabpanel-wrap">
        <div className="tray probe-command-bar mono">
          <span className="muted-sm">$</span> <code>{activeProbe.command}</code>
        </div>
        <p className="probe-description">{activeProbe.description}</p>

        <dl className="reading-grid">
          {activeProbe.readings.map((reading) => (
            <div key={reading.label} className="reading-cell">
              <dt className="reading-label">{reading.label}</dt>
              <dd className="reading-value-row">
                <span className="reading-value mono">
                  {reading.value}
                  {reading.unit ? <span className="reading-unit"> {reading.unit}</span> : null}
                </span>
                <span className={`badge ${badgeClassForCue(reading.cue)} mono`}>{reading.cue}</span>
              </dd>
            </div>
          ))}
        </dl>

        <div className="trace-list" aria-label={`Recorded trace rows for ${activeProbe.label}`}>
          {activeProbe.traceRows.map((row) => {
            const isOpen = expandedRowId === row.id;
            return (
              <div key={row.id} className="trace-item">
                <button
                  type="button"
                  className="trace-row-btn"
                  aria-expanded={isOpen}
                  onClick={() => setExpandedRowId(isOpen ? null : row.id)}
                >
                  <span className="trace-time mono">t={row.timeMs} ms</span>
                  <span className="trace-actor mono">{row.actor}</span>
                  <span className="trace-event">{row.event}</span>
                  <span className={`badge ${badgeClassForCue(row.cue)} mono`}>{row.cue}</span>
                </button>
                {isOpen ? (
                  <div className="trace-evidence tray">
                    <p className="trace-summary">{row.summary}</p>
                    <ul className="evidence-list mono">
                      {row.evidence.map((item) => (
                        <li key={item}>{item}</li>
                      ))}
                    </ul>
                  </div>
                ) : null}
              </div>
            );
          })}
        </div>
      </div>
    </section>
  );
}
