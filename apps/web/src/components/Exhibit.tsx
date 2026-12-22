import { diskAudit, payment, promptTrace, waitMs, PR02_SCENARIO } from "../data/scenarios";
import type { ScenarioId } from "../data/schema";

function CircleMark() {
  return (
    <svg className="circle-mark" aria-hidden="true" viewBox="0 0 160 68" fill="none" preserveAspectRatio="none">
      <path
        d="M126 10C87-3 12 8 6 34S56 69 106 59C175 45 167 5 100 5C64 5 36 12 23 19"
        stroke="currentColor"
        strokeWidth="3.2"
        strokeLinecap="round"
      />
    </svg>
  );
}

function Receipt() {
  const amount = (payment.cents / 100).toFixed(2);
  return (
    <div className="receipt mono">
      <div className="slip-heading">
        <b>Checkout</b>
        <span>{payment.order}</span>
      </div>
      <div className="slip-row">
        <span>Order amount</span>
        <span>${amount}</span>
      </div>
      <ol className="payments">
        <li>
          <span>
            First charge <small>Response delayed {payment.responseDelayMs} ms</small>
          </span>
          <span>${amount}</span>
        </li>
        <li>
          <span>Request timed out</span>
          <span>{payment.timeoutMs} ms</span>
        </li>
        <li>
          <span>Retry charged again</span>
          <span>${amount}</span>
        </li>
      </ol>
      <div className="slip-row total">
        <span>Total charged</span>
        <b>
          ${((payment.cents * payment.charges) / 100).toFixed(2)}
          <CircleMark />
        </b>
      </div>
      <div className="slip-foot">
        <span>1 order</span>
        <span>{payment.charges} charges</span>
      </div>
    </div>
  );
}

function Queue() {
  const target = PR02_SCENARIO.threshold.defaultValue;
  return (
    <div className="plot mono">
      <div className="slip-heading">
        <b>First token</b>
        <span>{promptTrace.request}</span>
      </div>
      <div className="wait-label">
        Target <strong>{target} ms</strong>
      </div>
      <div className="wait-track">
        <span style={{ inlineSize: `${(target / waitMs) * 100}%` }} />
      </div>
      <div className="wait-label">
        Actual wait{" "}
        <strong>
          {waitMs} ms
          <CircleMark />
        </strong>
      </div>
      <div className="wait-track late">
        <span />
      </div>
      <div className="slip-row">
        <span>Prompt arrived</span>
        {promptTrace.arrivalMs} ms
      </div>
      <div className="slip-row">
        <span>First token</span>
        {promptTrace.tokenMs} ms
      </div>
    </div>
  );
}

function Copies() {
  const damaged = [diskAudit.truncated, diskAudit.zeroTail];
  return (
    <div className="plot mono">
      <div className="slip-heading">
        <b>File audit</b>
        <span>After restart</span>
      </div>
      <div className="copies">
        {Array.from({ length: diskAudit.workers }, (_, node) => {
          const broken = damaged.includes(node);
          return (
            <div key={node} className={broken ? "broken" : ""}>
              <svg
                viewBox="0 0 40 48"
                width="40"
                height="48"
                fill="none"
                aria-hidden="true"
                stroke="currentColor"
                strokeWidth="2"
              >
                <path d="M3 2h22l12 12v32H3zM25 2v12h12" />
                <path d={broken ? "m13 22 14 14m0-14L13 36" : "m11 28 6 6 12-13"} strokeWidth="3" />
              </svg>
              {node}
              <span className="visually-hidden">{broken ? " damaged" : " verified"}</span>
            </div>
          );
        })}
      </div>
      <div className="slip-row total">
        <span>Verified copies</span>
        <b>
          {diskAudit.workers - damaged.length} / {diskAudit.workers}
          <CircleMark />
        </b>
      </div>
    </div>
  );
}

export function Exhibit({ id }: { readonly id: ScenarioId }) {
  return (
    <figure className="exhibit">
      <div className="field">
        <div className="paper">{id === "PR-01" ? <Receipt /> : id === "PR-02" ? <Queue /> : <Copies />}</div>
      </div>
      <figcaption>
        <span className="mono">{id}</span>
        {id === "PR-01"
          ? "Recorded test payment"
          : id === "PR-02"
            ? "Recorded request under load"
            : "Recorded file verification"}
      </figcaption>
    </figure>
  );
}
