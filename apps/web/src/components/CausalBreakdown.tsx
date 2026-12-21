import type { ScenarioFixture } from "../data/schema";

interface CausalBreakdownProps {
  readonly scenario: ScenarioFixture;
  readonly revealed: boolean;
  readonly onToggleReveal: () => void;
}

export function CausalBreakdown({ scenario, revealed, onToggleReveal }: CausalBreakdownProps) {
  const { causal } = scenario;
  const [archA, archB] = causal.architectures;

  return (
    <section className="causal-section" aria-labelledby="causal-heading">
      <div className="causal-gate-bar">
        <div>
          <span className="mono muted-sm section-kicker">
            {scenario.code} · {scenario.sourceLabel}
          </span>
          <h2 id="causal-heading" className="causal-heading">
            {revealed ? causal.heading : "One layer lower debrief (locked until replay or reveal)"}
          </h2>
        </div>
        <button type="button" className="btn btn-secondary" aria-expanded={revealed} onClick={onToggleReveal}>
          {revealed ? "Hide causal debrief" : "Reveal causal debrief"}
        </button>
      </div>

      {!revealed ? (
        <div className="tray causal-locked-box">
          <p className="empty-replay-text">
            Inspect the diff, recorded probes, and run replay to unlock the causal breakdown and side-by-side reference
            architectures automatically, or reveal it manually with the button above.
          </p>
        </div>
      ) : (
        <>
          <div className="causal-prose">
            <p className="causal-summary">{causal.summary}</p>
            {causal.paragraphs.map((paragraph) => (
              <p key={paragraph.slice(0, 32)} className="causal-body">
                {paragraph}
              </p>
            ))}
            {causal.blindAgentFinding ? <p className="callout callout-neutral">{causal.blindAgentFinding}</p> : null}
          </div>

          <div className="arch-grid" role="region" aria-label="Comparison of valid architectures">
            {[archA, archB].map((arch) => (
              <article key={arch.id} className="panel arch-card">
                <div className="arch-head">
                  <div>
                    <h3 className="arch-title mono">{arch.name}</h3>
                    <p className="panel-subtitle">{arch.strategy}</p>
                  </div>
                  <span className="badge badge-ok mono">PASS</span>
                </div>

                <div className="tray arch-primary">
                  <span className="reading-label">{arch.primaryMetricLabel}</span>
                  <span className="arch-primary-val mono">{arch.primaryMetricValue}</span>
                </div>

                <dl className="arch-metrics">
                  {arch.secondaryMetrics.map((item) => (
                    <div key={item.label} className="arch-metric-row">
                      <dt>{item.label}</dt>
                      <dd className="mono">{item.value}</dd>
                    </div>
                  ))}
                </dl>

                <div className="arch-notes">
                  <h4 className="arch-subhead">Strengths</h4>
                  <ul>
                    {arch.strengths.map((line) => (
                      <li key={line}>{line}</li>
                    ))}
                  </ul>
                  <h4 className="arch-subhead">Trade-offs</h4>
                  <ul>
                    {arch.tradeoffs.map((line) => (
                      <li key={line}>{line}</li>
                    ))}
                  </ul>
                </div>
              </article>
            ))}
          </div>
        </>
      )}
    </section>
  );
}
