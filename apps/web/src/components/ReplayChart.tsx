import { useId, useState, type CSSProperties, type PointerEvent } from "react";
import type { ChartSeries, ScenarioFixture } from "../data/schema";

interface SliderStyle extends CSSProperties {
  "--slider-progress": string;
}

interface ReplayChartProps {
  readonly scenario: ScenarioFixture;
  readonly activeThresholdValue: number;
}

const SVG_WIDTH = 680;
const SVG_HEIGHT = 250;
const PAD_LEFT = 54;
const PAD_RIGHT = 20;
const PAD_TOP = 24;
const PAD_BOTTOM = 34;

function strokeColorForRole(role: ChartSeries["strokeRole"]): string {
  switch (role) {
    case "ink":
      return "var(--ink)";
    case "cobalt":
      return "var(--accent)";
    case "amber":
      return "var(--amber)";
    case "crimson":
      return "var(--crimson)";
    default: {
      const unreachable: never = role;
      throw new Error(`Unsupported stroke role: ${String(unreachable)}`);
    }
  }
}

function dashForSeries(series: ChartSeries): string | undefined {
  return series.dashed ? "6 4" : undefined;
}

function renderMarkerGlyph(role: ChartSeries["strokeRole"], cx: number, cy: number, fill: string) {
  switch (role) {
    case "crimson":
      return <rect x={cx - 4} y={cy - 4} width={8} height={8} fill={fill} />;
    case "amber":
      return <polygon points={`${cx},${cy - 5} ${cx + 5},${cy} ${cx},${cy + 5} ${cx - 5},${cy}`} fill={fill} />;
    case "cobalt":
      return <polygon points={`${cx},${cy - 5} ${cx + 4.5},${cy + 4} ${cx - 4.5},${cy + 4}`} fill={fill} />;
    case "ink":
      return <circle cx={cx} cy={cy} r={4} fill={fill} />;
    default: {
      const unreachable: never = role;
      throw new Error(`Unsupported marker role: ${String(unreachable)}`);
    }
  }
}

function LegendGlyph({ series }: { readonly series: ChartSeries }) {
  const color = strokeColorForRole(series.strokeRole);
  return (
    <svg width="24" height="12" viewBox="0 0 24 12" aria-hidden="true" className="legend-glyph">
      <line
        x1="1"
        x2="23"
        y1="6"
        y2="6"
        stroke={color}
        strokeWidth="2"
        strokeDasharray={series.dashed ? "4 2" : undefined}
      />
      {renderMarkerGlyph(series.strokeRole, 12, 6, color)}
    </svg>
  );
}

function buildPolylineSegments(
  points: readonly (number | null)[],
  xForIndex: (idx: number) => number,
  yForValue: (val: number) => number,
): string[] {
  const segments: string[] = [];
  let current: string[] = [];

  for (let idx = 0; idx < points.length; idx += 1) {
    const val = points[idx];
    if (val === undefined || val === null || !Number.isFinite(val)) {
      if (current.length > 0) {
        segments.push(current.join(" "));
        current = [];
      }
      continue;
    }
    current.push(`${xForIndex(idx).toFixed(1)},${yForValue(val).toFixed(1)}`);
  }

  if (current.length > 0) {
    segments.push(current.join(" "));
  }
  return segments;
}

export function ReplayChart({ scenario, activeThresholdValue }: ReplayChartProps) {
  const idBase = useId();
  const { chart } = scenario;
  const maxIndex = Math.max(0, chart.xValues.length - 1);
  const initialCursor = Math.min(maxIndex, chart.markers[chart.markers.length - 1]?.index ?? Math.floor(maxIndex / 2));

  const [cursorIndex, setCursorIndex] = useState(initialCursor);
  const [hiddenSeriesIds, setHiddenSeriesIds] = useState<readonly string[]>([]);

  const clampedCursor = Math.min(cursorIndex, maxIndex);
  const plotWidth = SVG_WIDTH - PAD_LEFT - PAD_RIGHT;
  const plotHeight = SVG_HEIGHT - PAD_TOP - PAD_BOTTOM;
  const ySpan = Math.max(1, chart.yMax - chart.yMin);

  function xForIndex(idx: number): number {
    if (maxIndex === 0) return PAD_LEFT;
    return PAD_LEFT + (idx / maxIndex) * plotWidth;
  }

  function yForValue(val: number): number {
    const clamped = Math.max(chart.yMin, Math.min(chart.yMax, val));
    return PAD_TOP + plotHeight - ((clamped - chart.yMin) / ySpan) * plotHeight;
  }

  function toggleSeries(seriesId: string): void {
    setHiddenSeriesIds((prev) => {
      if (prev.includes(seriesId)) {
        return prev.filter((id) => id !== seriesId);
      }
      if (prev.length >= chart.series.length - 1) {
        return prev;
      }
      return [...prev, seriesId];
    });
  }

  function updateCursorFromPointer(event: PointerEvent<SVGSVGElement>): void {
    const rect = event.currentTarget.getBoundingClientRect();
    if (rect.width <= 0) return;
    const svgX = ((event.clientX - rect.left) / rect.width) * SVG_WIDTH;
    const ratio = (svgX - PAD_LEFT) / plotWidth;
    const nearest = Math.round(ratio * maxIndex);
    setCursorIndex(Math.max(0, Math.min(maxIndex, nearest)));
  }

  const visibleSeries = chart.series.filter((s) => !hiddenSeriesIds.includes(s.id));
  const xTickValues = [0, Math.floor(maxIndex / 3), Math.floor((maxIndex * 2) / 3), maxIndex].filter(
    (v, i, arr) => arr.indexOf(v) === i,
  );
  const yTickValues = [0, 0.33, 0.66, 1].map((frac) => Math.round(chart.yMin + ySpan * frac));
  const currentX = chart.xValues[clampedCursor] ?? 0;
  const cursorSvgX = xForIndex(clampedCursor);
  const activeMarker = chart.markers.find((m) => m.index === clampedCursor);
  const pointNote = chart.pointNotes[clampedCursor] ?? "";
  const progressPct = maxIndex > 0 ? (clampedCursor / maxIndex) * 100 : 0;
  const scrubberStyle: SliderStyle = { "--slider-progress": `${progressPct}%` };

  const thresholdUnitsMatch = chart.yUnit === scenario.threshold.unit;
  const thresholdChanged = activeThresholdValue !== scenario.threshold.defaultValue;
  const showDraftThreshold = thresholdUnitsMatch && thresholdChanged;
  const activeReadingsSummary = visibleSeries
    .map((series) => {
      const value = series.points[clampedCursor];
      const formatted = value === undefined || value === null ? "n/a" : `${value.toFixed(1)} ${chart.yUnit}`;
      return `${series.label} ${formatted}`;
    })
    .join(", ");

  return (
    <section className="panel" aria-labelledby={`${idBase}-heading`}>
      <div className="panel-head">
        <div>
          <h2 id={`${idBase}-heading`} className="panel-title">
            {chart.title}
          </h2>
          <p className="panel-subtitle">{chart.subtitle}</p>
        </div>
        <span className="badge badge-neutral mono">
          {chart.xLabel}: {currentX} {chart.xUnit}
        </span>
      </div>

      <div className="series-toggle-row" role="group" aria-label="Toggle plotted series">
        {chart.series.map((series) => {
          const isVisible = !hiddenSeriesIds.includes(series.id);
          return (
            <button
              key={series.id}
              type="button"
              className="series-toggle mono"
              aria-pressed={isVisible}
              onClick={() => toggleSeries(series.id)}
            >
              <span className="toggle-check" aria-hidden="true">
                {isVisible ? "[x]" : "[ ]"}
              </span>
              <LegendGlyph series={series} />
              <span>{series.label}</span>
            </button>
          );
        })}
      </div>

      <div className="cursor-readout tray" aria-live="polite">
        <div className="cursor-values mono">
          {visibleSeries.map((series) => {
            const value = series.points[clampedCursor];
            return (
              <div key={series.id} className="cursor-datum">
                <LegendGlyph series={series} />
                <span className="cursor-series-name">{series.label}</span>
                <strong className={`cursor-series-val role-${series.strokeRole}`}>
                  {value === undefined || value === null ? "n/a" : `${value.toFixed(1)} ${chart.yUnit}`}
                </strong>
              </div>
            );
          })}
        </div>
        <p className="cursor-note">
          {activeMarker ? (
            <span className={`badge badge-${activeMarker.cue === "WARN" ? "warn" : "fail"} mono`}>
              {activeMarker.cue}
            </span>
          ) : null}{" "}
          {activeMarker ? <strong>{activeMarker.label}. </strong> : null}
          {pointNote}
        </p>
      </div>

      <div className="chart-focus-frame">
        <svg
          viewBox={`0 0 ${SVG_WIDTH} ${SVG_HEIGHT}`}
          className="replay-svg"
          role="img"
          aria-labelledby={`${idBase}-svg-title ${idBase}-svg-desc`}
          onPointerMove={(e) => {
            if (e.buttons === 1 || e.pointerType === "mouse") {
              updateCursorFromPointer(e);
            }
          }}
          onPointerDown={updateCursorFromPointer}
        >
          <title id={`${idBase}-svg-title`}>{chart.title}</title>
          <desc id={`${idBase}-svg-desc`}>
            {chart.yLabel} in {chart.yUnit} plotted against {chart.xLabel} in {chart.xUnit}. Use the scrub cursor slider
            below for keyboard navigation.
          </desc>

          {yTickValues.map((val) => {
            const y = yForValue(val);
            return (
              <g key={`y-${val}`}>
                <line x1={PAD_LEFT} x2={SVG_WIDTH - PAD_RIGHT} y1={y} y2={y} className="chart-grid-line" />
                <text x={PAD_LEFT - 8} y={y + 4} textAnchor="end" className="chart-axis-label mono">
                  {val}
                </text>
              </g>
            );
          })}

          {xTickValues.map((idx) => {
            const x = xForIndex(idx);
            const labelVal = chart.xValues[idx] ?? 0;
            return (
              <g key={`x-${idx}`}>
                <line x1={x} x2={x} y1={PAD_TOP} y2={SVG_HEIGHT - PAD_BOTTOM} className="chart-grid-line-v" />
                <text x={x} y={SVG_HEIGHT - 12} textAnchor="middle" className="chart-axis-label mono">
                  {labelVal} {chart.xUnit}
                </text>
              </g>
            );
          })}

          {chart.threshold !== undefined ? (
            <g>
              <line
                x1={PAD_LEFT}
                x2={SVG_WIDTH - PAD_RIGHT}
                y1={yForValue(chart.threshold.value)}
                y2={yForValue(chart.threshold.value)}
                className="chart-threshold-line"
              />
              <text
                x={SVG_WIDTH - PAD_RIGHT}
                y={Math.max(14, yForValue(chart.threshold.value) - 6)}
                textAnchor="end"
                className="chart-threshold-label mono"
              >
                {chart.threshold.label}
              </text>
            </g>
          ) : null}

          {showDraftThreshold ? (
            <g>
              <line
                x1={PAD_LEFT}
                x2={SVG_WIDTH - PAD_RIGHT}
                y1={yForValue(activeThresholdValue)}
                y2={yForValue(activeThresholdValue)}
                className="chart-draft-threshold-line"
              />
              <text
                x={PAD_LEFT + 6}
                y={Math.max(14, yForValue(activeThresholdValue) - 6)}
                textAnchor="start"
                className="chart-draft-threshold-label mono"
              >
                Draft threshold {activeThresholdValue} {scenario.threshold.unit}
              </text>
            </g>
          ) : null}

          {chart.markers.map((marker) => {
            const mx = xForIndex(marker.index);
            return (
              <g key={`m-${marker.index}`}>
                <line x1={mx} x2={mx} y1={PAD_TOP} y2={SVG_HEIGHT - PAD_BOTTOM} className="chart-event-line" />
                <text x={mx} y={PAD_TOP - 8} textAnchor="middle" className="chart-event-cue mono">
                  {marker.cue}
                </text>
              </g>
            );
          })}

          {visibleSeries.map((series) => {
            const stroke = strokeColorForRole(series.strokeRole);
            const segments = buildPolylineSegments(series.points, xForIndex, yForValue);
            const cursorVal = series.points[clampedCursor];
            return (
              <g key={series.id}>
                {segments.map((pts, segIdx) => (
                  <polyline
                    key={`${series.id}-seg-${segIdx}`}
                    points={pts}
                    fill="none"
                    stroke={stroke}
                    strokeWidth={series.strokeRole === "crimson" || series.strokeRole === "cobalt" ? 2.2 : 1.75}
                    strokeDasharray={dashForSeries(series)}
                    strokeLinejoin="round"
                    strokeLinecap="round"
                  />
                ))}
                {cursorVal !== undefined && cursorVal !== null && Number.isFinite(cursorVal)
                  ? renderMarkerGlyph(series.strokeRole, cursorSvgX, yForValue(cursorVal), stroke)
                  : null}
              </g>
            );
          })}

          <line
            x1={cursorSvgX}
            x2={cursorSvgX}
            y1={PAD_TOP}
            y2={SVG_HEIGHT - PAD_BOTTOM}
            className="chart-cursor-line"
          />
        </svg>
      </div>

      <div className="scrubber-row">
        <div className="scrubber-head">
          <label htmlFor={`${idBase}-scrub`} className="scrubber-label mono">
            Scrub cursor ({currentX} {chart.xUnit})
          </label>
          {thresholdChanged && !thresholdUnitsMatch ? (
            <span className="muted-sm mono">
              Draft {scenario.threshold.label.toLowerCase()}: {activeThresholdValue} {scenario.threshold.unit}
            </span>
          ) : null}
        </div>
        <input
          id={`${idBase}-scrub`}
          type="range"
          min={0}
          max={maxIndex}
          step={1}
          value={clampedCursor}
          aria-valuetext={`${chart.xLabel} ${currentX} ${chart.xUnit}. ${activeReadingsSummary}. ${pointNote}`}
          className="range-input"
          style={scrubberStyle}
          onChange={(e) => setCursorIndex(Number(e.target.value))}
        />
      </div>
    </section>
  );
}
