import { useEffect, useId, useRef, useState, type CSSProperties, type KeyboardEvent, type PointerEvent } from "react";
import type { ChartSeries, ScenarioFixture } from "../data/schema";
import { badgeClassForCue, toneForCue } from "../lib/cues";

interface SliderStyle extends CSSProperties {
  "--slider-progress": string;
}

interface ReplayChartProps {
  readonly scenario: ScenarioFixture;
  readonly activeThresholdValue: number;
}

interface ScrubMotionState {
  readonly fromIndex: number;
  readonly toIndex: number;
  readonly active: boolean;
}

const SVG_HEIGHT = 250;
const PAD_LEFT = 54;
const PAD_RIGHT = 20;
const PAD_TOP = 24;
const PAD_BOTTOM = 34;
const SCRUB_SETTLE_MS = 280;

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

  const frame = useRef<HTMLDivElement>(null);
  const [svgWidth, setSvgWidth] = useState(680);
  useEffect(() => {
    const element = frame.current;
    if (!element) return undefined;
    const observer = new ResizeObserver(([entry]) => {
      if (entry && entry.contentRect.width > 0) setSvgWidth(Math.max(300, entry.contentRect.width));
    });
    observer.observe(element);
    return () => observer.disconnect();
  }, []);

  const [cursorIndex, setCursorIndex] = useState(initialCursor);
  const [hiddenSeriesIds, setHiddenSeriesIds] = useState<readonly string[]>([]);
  const [prefersReducedMotion, setPrefersReducedMotion] = useState(false);
  const [scrubMotion, setScrubMotion] = useState<ScrubMotionState | null>(null);
  const settleTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const clampedCursor = Math.min(cursorIndex, maxIndex);
  const plotWidth = svgWidth - PAD_LEFT - PAD_RIGHT;
  const plotHeight = SVG_HEIGHT - PAD_TOP - PAD_BOTTOM;
  const ySpan = Math.max(1, chart.yMax - chart.yMin);

  function clearScrubEffect(): void {
    if (settleTimerRef.current !== null) {
      clearTimeout(settleTimerRef.current);
      settleTimerRef.current = null;
    }
    setScrubMotion(null);
  }

  useEffect(() => {
    if (typeof window === "undefined" || typeof window.matchMedia !== "function") {
      return undefined;
    }
    const mql = window.matchMedia("(prefers-reduced-motion: reduce)");
    const syncPreference = () => {
      setPrefersReducedMotion(mql.matches);
      if (mql.matches) {
        clearScrubEffect();
      }
    };
    syncPreference();
    mql.addEventListener("change", syncPreference);
    const handleVisibility = () => {
      if (document.hidden) {
        clearScrubEffect();
      }
    };
    document.addEventListener("visibilitychange", handleVisibility);
    return () => {
      mql.removeEventListener("change", syncPreference);
      document.removeEventListener("visibilitychange", handleVisibility);
      if (settleTimerRef.current !== null) {
        clearTimeout(settleTimerRef.current);
        settleTimerRef.current = null;
      }
    };
  }, []);

  function moveCursor(nextRaw: number): void {
    const next = Math.max(0, Math.min(maxIndex, nextRaw));
    if (next === clampedCursor) {
      return;
    }
    setCursorIndex(next);

    if (prefersReducedMotion) {
      clearScrubEffect();
      return;
    }

    setScrubMotion({ fromIndex: clampedCursor, toIndex: next, active: true });
    if (settleTimerRef.current !== null) {
      clearTimeout(settleTimerRef.current);
    }
    settleTimerRef.current = setTimeout(() => {
      settleTimerRef.current = null;
      setScrubMotion(null);
    }, SCRUB_SETTLE_MS);
  }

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
    const svgX = ((event.clientX - rect.left) / rect.width) * svgWidth;
    const ratio = (svgX - PAD_LEFT) / plotWidth;
    const nearest = Math.round(ratio * maxIndex);
    moveCursor(nearest);
  }

  function handleChartKeyDown(event: KeyboardEvent<HTMLDivElement>): void {
    if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) {
      return;
    }
    const jump = Math.max(1, Math.round(maxIndex / 5));
    switch (event.key) {
      case "ArrowLeft":
        event.preventDefault();
        moveCursor(clampedCursor - 1);
        break;
      case "ArrowRight":
        event.preventDefault();
        moveCursor(clampedCursor + 1);
        break;
      case "PageDown":
        event.preventDefault();
        moveCursor(clampedCursor - jump);
        break;
      case "PageUp":
        event.preventDefault();
        moveCursor(clampedCursor + jump);
        break;
      case "Home":
        event.preventDefault();
        moveCursor(0);
        break;
      case "End":
        event.preventDefault();
        moveCursor(maxIndex);
        break;
      default:
        break;
    }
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
  const showDraftThreshold = thresholdUnitsMatch && thresholdChanged && activeThresholdValue <= chart.yMax;
  const activeReadingsSummary = visibleSeries
    .map((series) => {
      const value = series.points[clampedCursor];
      const formatted = value === undefined || value === null ? "n/a" : `${value.toFixed(1)} ${chart.yUnit}`;
      return `${series.label} ${formatted}`;
    })
    .join(", ");

  const showScrubTrail = !prefersReducedMotion && scrubMotion !== null && scrubMotion.active;
  const trailFromX = showScrubTrail ? xForIndex(scrubMotion.fromIndex) : cursorSvgX;
  const trailToX = showScrubTrail ? xForIndex(scrubMotion.toIndex) : cursorSvgX;
  const trailMinX = Math.min(trailFromX, trailToX);
  const trailWidth = Math.max(0, Math.abs(trailToX - trailFromX));
  const trailDirectionForward = trailToX >= trailFromX;
  const trailGradientId = `${idBase}-scrub-trail`;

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
            <span className={`badge ${badgeClassForCue(activeMarker.cue)} mono`}>{activeMarker.cue}</span>
          ) : null}{" "}
          {activeMarker ? <strong>{activeMarker.label}. </strong> : null}
          {pointNote}
        </p>
      </div>

      <div
        ref={frame}
        className="chart-focus-frame"
        tabIndex={0}
        role="group"
        aria-label={`${chart.title}. Press Left or Right arrow keys, Home, or End to scrub ${chart.xLabel.toLowerCase()}. Current sample ${currentX} ${chart.xUnit}.`}
        onKeyDown={handleChartKeyDown}
        onBlur={clearScrubEffect}
        onPointerLeave={clearScrubEffect}
      >
        <svg
          viewBox={`0 0 ${svgWidth} ${SVG_HEIGHT}`}
          className="replay-svg"
          role="img"
          aria-labelledby={`${idBase}-svg-title ${idBase}-svg-desc`}
          onPointerMove={(e) => {
            if (e.buttons === 1 || e.pointerType === "mouse") {
              updateCursorFromPointer(e);
            }
          }}
          onPointerDown={updateCursorFromPointer}
          onPointerCancel={clearScrubEffect}
        >
          <title id={`${idBase}-svg-title`}>{chart.title}</title>
          <desc id={`${idBase}-svg-desc`}>
            {chart.yLabel} in {chart.yUnit} plotted against {chart.xLabel} in {chart.xUnit}. Focus the chart or use the
            scrub cursor slider below with Left and Right arrow keys.
          </desc>

          <defs>
            <linearGradient
              id={trailGradientId}
              x1={trailDirectionForward ? "0%" : "100%"}
              y1="0%"
              x2={trailDirectionForward ? "100%" : "0%"}
              y2="0%"
            >
              <stop offset="0%" stopColor="var(--accent)" stopOpacity="0" />
              <stop offset="100%" stopColor="var(--accent)" stopOpacity="0.16" />
            </linearGradient>
          </defs>

          {yTickValues.map((val) => {
            const y = yForValue(val);
            return (
              <g key={`y-${val}`}>
                <line x1={PAD_LEFT} x2={svgWidth - PAD_RIGHT} y1={y} y2={y} className="chart-grid-line" />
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
                <text
                  x={x}
                  y={SVG_HEIGHT - 12}
                  textAnchor={idx === maxIndex ? "end" : "middle"}
                  className="chart-axis-label mono"
                >
                  {labelVal} {chart.xUnit}
                </text>
              </g>
            );
          })}

          {chart.threshold !== undefined ? (
            <g>
              <line
                x1={PAD_LEFT}
                x2={svgWidth - PAD_RIGHT}
                y1={yForValue(chart.threshold.value)}
                y2={yForValue(chart.threshold.value)}
                className="chart-threshold-line"
              />
              <text
                x={svgWidth - PAD_RIGHT}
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
                x2={svgWidth - PAD_RIGHT}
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
                <text
                  x={mx}
                  y={PAD_TOP - 8}
                  textAnchor="middle"
                  className={`chart-event-cue chart-event-cue-${toneForCue(marker.cue)} mono`}
                >
                  {marker.cue}
                </text>
              </g>
            );
          })}

          {showScrubTrail && trailWidth > 0 ? (
            <rect
              key={`trail-${scrubMotion.fromIndex}-${scrubMotion.toIndex}`}
              x={trailMinX}
              y={PAD_TOP}
              width={trailWidth}
              height={plotHeight}
              fill={`url(#${trailGradientId})`}
              className="chart-scrub-trail"
            />
          ) : null}

          {visibleSeries.map((series) => {
            const stroke = strokeColorForRole(series.strokeRole);
            const segments = buildPolylineSegments(series.points, xForIndex, yForValue);
            const cursorVal = series.points[clampedCursor];
            const hasCursorVal = cursorVal !== undefined && cursorVal !== null && Number.isFinite(cursorVal);
            const cursorY = hasCursorVal ? yForValue(cursorVal) : 0;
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
                {hasCursorVal && showScrubTrail ? (
                  <circle
                    key={`ring-${series.id}-${scrubMotion.fromIndex}-${scrubMotion.toIndex}`}
                    cx={cursorSvgX}
                    cy={cursorY}
                    r={7.5}
                    fill="none"
                    stroke={stroke}
                    strokeWidth={1.25}
                    className="chart-point-ring"
                  />
                ) : null}
                {hasCursorVal ? renderMarkerGlyph(series.strokeRole, cursorSvgX, cursorY, stroke) : null}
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
          {thresholdChanged && !showDraftThreshold ? (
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
          onChange={(e) => moveCursor(Number(e.target.value))}
          onBlur={clearScrubEffect}
        />
      </div>
    </section>
  );
}
