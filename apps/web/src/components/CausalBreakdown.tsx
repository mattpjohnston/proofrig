import type { ScenarioFixture } from "../data/schema";

export function CausalBreakdown({ scenario }: { readonly scenario: ScenarioFixture }) {
  const { causal } = scenario;
  return (
    <section className="causal-section">
      <h2 className="causal-heading">{causal.heading}</h2>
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
        {causal.architectures.map((arch) => (
          <article key={arch.id} className="panel arch-card">
            <div className="arch-head">
              <div>
                <h3 className="arch-title mono">{arch.name}</h3>
                <p className="panel-subtitle">{arch.strategy}</p>
              </div>
              <span className="badge badge-ok mono">Reference pass</span>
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
    </section>
  );
}
