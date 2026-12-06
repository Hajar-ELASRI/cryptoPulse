import { Bar, BarChart, CartesianGrid, ComposedChart, ReferenceArea, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import * as f from "../lib/format";
import { useTz } from "../lib/settings";

const axis = { stroke: "var(--color-muted-foreground)", fontSize: 12, tickLine: false };
const reduced = typeof window !== "undefined" && window.matchMedia?.("(prefers-reduced-motion: reduce)").matches;

const alertTotal = (a = {}) => (a.volume_spike || 0) + (a.price_move || 0) + (a.large_trade || 0);
const periodLabel = f.candlePeriod;

// One candle: the wick spans low → high (the bar's range), the body spans open → close.
// A dot above the wick marks a period with at least one live alert (HBase `a:*`).
function Candle({ x, y, width, height, payload }) {
  if (x == null || y == null) return null;
  const top = Math.min(y, y + height);
  const h = Math.abs(height);
  const { high, low, open, close } = payload;
  // The real API sends null prices when Spark has not filled a candle yet (only MapReduce volume).
  if ([high, low, open, close].some((v) => v == null)) return null;
  const at = (v) => (high === low ? top + h / 2 : top + ((high - v) / (high - low)) * h);
  const up = close >= open;
  const color = up ? "var(--color-up)" : "var(--color-down)";
  const cx = x + width / 2;
  const bw = Math.max(1, Math.min(width * 0.64, 14));
  const y1 = at(Math.max(open, close));
  const y2 = at(Math.min(open, close));
  return (
    <g>
      <line x1={cx} x2={cx} y1={top} y2={top + h} stroke={color} strokeWidth={1} />
      <rect x={cx - bw / 2} y={y1} width={bw} height={Math.max(1, y2 - y1)} fill={color} rx={bw > 6 ? 1.5 : 0} />
      {payload.alertCount > 0 && <circle cx={cx} cy={top - 7} r={2.75} fill="var(--color-warning)" />}
    </g>
  );
}

function TooltipBox({ active, payload, tz, quote }) {
  if (!active || !payload?.length) return null;
  const d = payload[0].payload;
  const a = d.alerts || {};
  return (
    <div className="chart-tooltip">
      <div><span className="muted">Period</span><span className="num">{periodLabel(d, tz)}</span></div>
      <div><span className="muted">Open</span><span className="num">{f.price(d.open)}</span></div>
      <div><span className="muted">High</span><span className="num">{f.price(d.high)}</span></div>
      <div><span className="muted">Low</span><span className="num">{f.price(d.low)}</span></div>
      <div><span className="muted">Close</span><span className="num">{f.price(d.close)}</span></div>
      <div><span className="muted">Volume</span><span className="num">{f.compact(d.quote_volume)} {quote}</span></div>
      <div><span className="muted">Trades</span><span className="num">{f.integer(d.trade_count)}</span></div>
      <div><span className="muted">Alerts</span><span className="num">{d.alertCount ? `${a.volume_spike || 0} volume · ${a.price_move || 0} price · ${a.large_trade || 0} large` : "none"}</span></div>
    </div>
  );
}

/**
 * Candles + volume bars of HBase `candles` rows (oldest first). Clicking a candle selects its period;
 * the data table below offers the same choice from the keyboard.
 */
export default function CandleChart({ candles, symbol, selected, onSelect, height = 300 }) {
  const { tz } = useTz();
  const quote = f.quoteOf(symbol);
  const daily = candles[0]?.interval === "1d";
  const data = candles.map((c) => {
    const n = { open: f.toNum(c.open), high: f.toNum(c.high), low: f.toNum(c.low), close: f.toNum(c.close) };
    return { ...c, ...n, range: [n.low, n.high], vol: f.toNum(c.quote_volume), alertCount: alertTotal(c.alerts) };
  });
  const tick = (t) => (daily ? f.day(t, tz) : f.dayHour(t, tz));
  const pick = (e) => e?.activePayload?.[0] && onSelect(e.activePayload[0].payload.period_start);
  const sel = selected && data.some((d) => d.period_start === selected) ? selected : null;
  const highlight = sel && <ReferenceArea x1={sel} x2={sel} fill="var(--color-primary-soft)" stroke="var(--color-primary)" strokeOpacity={0.5} ifOverflow="visible" />;

  return (
    <div>
      <ResponsiveContainer width="100%" height={height}>
        <ComposedChart data={data} margin={{ top: 16, right: 12, bottom: 0, left: 0 }} syncId="history" onClick={pick} style={{ cursor: "pointer" }}>
          <CartesianGrid stroke="var(--color-grid)" vertical={false} />
          <XAxis dataKey="period_start" tickFormatter={tick} {...axis} minTickGap={48} />
          <YAxis domain={["auto", "auto"]} tickFormatter={(v) => f.price(v)} width={84} {...axis} />
          <Tooltip content={<TooltipBox tz={tz} quote={quote} />} cursor={{ fill: "var(--tint-hover)" }} />
          {highlight}
          <Bar dataKey="range" shape={<Candle />} isAnimationActive={!reduced} name="Price" />
        </ComposedChart>
      </ResponsiveContainer>
      <ResponsiveContainer width="100%" height={96}>
        <BarChart data={data} margin={{ top: 4, right: 12, bottom: 0, left: 0 }} syncId="history" onClick={pick} style={{ cursor: "pointer" }}>
          <XAxis dataKey="period_start" hide />
          <YAxis tickFormatter={(v) => f.compact(v)} width={84} {...axis} />
          <Tooltip content={<TooltipBox tz={tz} quote={quote} />} cursor={{ fill: "var(--tint-hover)" }} />
          {highlight}
          <Bar dataKey="vol" fill="var(--color-chart-volume)" isAnimationActive={!reduced} name="Quote volume" />
        </BarChart>
      </ResponsiveContainer>
      <div className="legend">
        <span><i className="swatch" style={{ background: "var(--color-up)", width: 8, height: 12 }} /> Close above open</span>
        <span><i className="swatch" style={{ background: "var(--color-down)", width: 8, height: 12 }} /> Close below open</span>
        <span><i className="swatch" style={{ background: "var(--color-chart-volume)", height: 10 }} /> Quote volume ({quote})</span>
        <span><i className="swatch" style={{ background: "var(--color-warning)", width: 6, height: 6, borderRadius: 3 }} /> At least one live alert</span>
        <span className="legend-note">Click a candle to list its trades below.</span>
      </div>
      <details className="data-table">
        <summary>Show data table ({data.length} {daily ? "days" : "hours"}, {f.tzLabel(tz)})</summary>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Period</th><th className="r">Open</th><th className="r">High</th><th className="r">Low</th><th className="r">Close</th>
                <th className="r">Trades</th><th className="r">Volume ({quote})</th><th className="r">Alerts</th><th><span className="sr-only">Trades</span></th>
              </tr>
            </thead>
            <tbody>
              {[...data].reverse().map((d) => (
                <tr key={d.period_start} aria-selected={d.period_start === sel}>
                  <td className="num">{periodLabel(d, tz)}</td>
                  <td className="r num">{f.price(d.open)}</td>
                  <td className="r num">{f.price(d.high)}</td>
                  <td className="r num">{f.price(d.low)}</td>
                  <td className="r num">{f.price(d.close)}</td>
                  <td className="r num">{f.integer(d.trade_count)}</td>
                  <td className="r num">{f.integer(d.quote_volume)}</td>
                  <td className="r num">{d.alertCount || "—"}</td>
                  <td className="r">
                    <button type="button" className="btn-link" onClick={() => onSelect(d.period_start)}>Show trades</button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </details>
    </div>
  );
}
