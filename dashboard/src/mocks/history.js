// DEMO ONLY: stands in for Mossab's /api/history routes (docs/hadoop-hbase.md §5, §8) until they
// exist. Rows have the shape the dashboard expects from the HBase tables `candles` and
// `trades_history` (docs/dashboard-api-needs.md, "History"). Values are synthetic but seeded, so
// the demo is the same every time. One month (July 2026, UTC) is generated, as in the plan.

const MONTH_START = Date.UTC(2026, 6, 1);
const HOURS = 31 * 24;
const HOUR = 3600e3;
const DAY = 24 * HOUR;

const SPECS = {
  BTCUSDT: { seed: 11, price: 67000, quoteVol: 380e6, trades: 92000, firstTradeId: 3650000000 },
  ETHUSDT: { seed: 23, price: 3480, quoteVol: 210e6, trades: 61000, firstTradeId: 1720000000 },
};

function rng(seed) {
  return () => {
    seed |= 0; seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const iso = (ms) => new Date(ms).toISOString().replace(".000Z", "Z");
const dec = (x, d = 2) => x.toFixed(d); // decimals travel as strings, as in Kafka and HBase
const pad = (n, w) => String(n).padStart(w, "0");

// Row keys of docs/hadoop-hbase.md §5.
const stamp = (ms, interval) => {
  const s = iso(ms).replace(/[-:T]/g, "");
  return interval === "1h" ? s.slice(0, 10) : s.slice(0, 8); // yyyyMMddHH or yyyyMMdd
};
export const candleKey = (symbol, interval, ms) => `${symbol}#${interval}#${stamp(ms, interval)}`;
export const tradeKey = (symbol, ms, tradeId) => `${symbol}#${pad(ms, 13)}#${pad(tradeId, 12)}`;

function hourly(symbol) {
  const s = SPECS[symbol];
  const r = rng(s.seed);
  let price = s.price;
  let tradeId = s.firstTradeId;
  const rows = [];
  for (let i = 0; i < HOURS; i++) {
    const start = MONTH_START + i * HOUR;
    // Calmer at night (UTC), busier around the US open.
    const hour = i % 24;
    const activity = 0.55 + 0.45 * Math.sin(((hour - 8) / 24) * Math.PI * 2) ** 2 + (hour >= 13 && hour <= 16 ? 0.35 : 0);
    const shock = r() < 0.04 ? 2.4 + r() * 1.6 : 1;
    const drift = (r() - 0.49) * 0.009 * shock + 0.00012;
    const open = price;
    const close = open * (1 + drift);
    const high = Math.max(open, close) * (1 + r() * 0.0035 * shock);
    const low = Math.min(open, close) * (1 - r() * 0.0035 * shock);
    const trades = Math.round(s.trades * activity * shock * (0.75 + r() * 0.5));
    const quote = s.quoteVol * activity * shock * (0.7 + r() * 0.6);
    const avg = (open + close + high + low) / 4;
    const volumeSpike = shock > 1 && r() < 0.7 ? 1 + Math.floor(r() * 3) : 0;
    const priceMove = Math.abs(drift) > 0.008 ? 1 + Math.floor(r() * 2) : 0;
    const largeTrade = r() < 0.05 * shock ? 1 + Math.floor(r() * 3 * shock) : 0;
    rows.push({
      start, open, high, low, close, quote, base: quote / avg, trades,
      first_trade_id: tradeId,
      alerts: { volume_spike: volumeSpike, price_move: priceMove, large_trade: largeTrade },
    });
    tradeId += trades;
    price = close;
  }
  return rows;
}

function toRow(symbol, interval, c, span) {
  return {
    row_key: candleKey(symbol, interval, c.start),
    symbol,
    interval,
    period_start: iso(c.start),
    period_end: iso(c.start + span),
    open: dec(c.open), high: dec(c.high), low: dec(c.low), close: dec(c.close),
    base_volume: dec(c.base, 6),
    quote_volume: dec(c.quote),
    trade_count: c.trades,
    alerts: c.alerts,
  };
}

const HOURLY = Object.fromEntries(Object.keys(SPECS).map((s) => [s, hourly(s)]));

const CANDLES = Object.fromEntries(
  Object.entries(HOURLY).map(([symbol, hours]) => {
    const days = [];
    for (let d = 0; d < hours.length; d += 24) {
      const h = hours.slice(d, d + 24);
      days.push({
        start: h[0].start,
        open: h[0].open,
        close: h[h.length - 1].close,
        high: Math.max(...h.map((x) => x.high)),
        low: Math.min(...h.map((x) => x.low)),
        quote: h.reduce((a, x) => a + x.quote, 0),
        base: h.reduce((a, x) => a + x.base, 0),
        trades: h.reduce((a, x) => a + x.trades, 0),
        alerts: {
          volume_spike: h.reduce((a, x) => a + x.alerts.volume_spike, 0),
          price_move: h.reduce((a, x) => a + x.alerts.price_move, 0),
          large_trade: h.reduce((a, x) => a + x.alerts.large_trade, 0),
        },
      });
    }
    return [symbol, { "1h": hours.map((c) => toRow(symbol, "1h", c, HOUR)), "1d": days.map((c) => toRow(symbol, "1d", c, DAY)) }];
  }),
);

const delay = (signal) =>
  new Promise((resolve, reject) => {
    const t = setTimeout(resolve, 200 + Math.random() * 250);
    signal?.addEventListener("abort", () => {
      clearTimeout(t);
      reject(new DOMException("Aborted", "AbortError"));
    });
  });

/** GET /api/history/candles?symbol&interval&from&to, oldest first. */
export async function historyCandles({ symbol, interval = "1h", from, to }, o) {
  await delay(o?.signal);
  const t0 = from ? Date.parse(from) : -Infinity;
  const t1 = to ? Date.parse(to) : Infinity;
  return (CANDLES[symbol]?.[interval] || []).filter((c) => {
    const t = Date.parse(c.period_start);
    return t >= t0 && t < t1;
  });
}

/** GET /api/history/trades?symbol&from&to&limit (≤ 500), oldest first: one row-key range scan. */
export async function historyTrades({ symbol, from, to, limit = 50 }, o) {
  await delay(o?.signal);
  const hours = HOURLY[symbol] || [];
  const t0 = Date.parse(from);
  const t1 = Date.parse(to);
  const n = Math.min(Number(limit) || 50, 500);
  const out = [];
  for (const h of hours) {
    if (out.length >= n) break;
    if (h.start + HOUR <= t0 || h.start >= t1) continue;
    const r = rng(h.first_trade_id);
    let t = h.start;
    let p = h.open;
    for (let k = 0; k < h.trades && out.length < n; k++) {
      t += Math.floor(r() * 140);
      if (t < t0) continue;
      if (t >= t1) break;
      p = Math.min(h.high, Math.max(h.low, p * (1 + (r() - 0.5) * 0.0002)));
      const big = r() < 0.03;
      const qty = (symbol === "BTCUSDT" ? 0.0004 : 0.006) * (1 + r() * 40) * (big ? 30 : 1);
      const tradeId = h.first_trade_id + k;
      out.push({
        row_key: tradeKey(symbol, t, tradeId),
        event_id: `binance:${symbol}:${tradeId}`,
        symbol,
        trade_id: tradeId,
        trade_time: new Date(t).toISOString(),
        price: dec(p),
        quantity: dec(qty, symbol === "BTCUSDT" ? 5 : 4),
        quote_volume: dec(p * qty),
        is_buyer_maker: r() < 0.48,
      });
    }
  }
  return out;
}
