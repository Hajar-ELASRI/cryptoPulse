import { useMemo } from "react";
import { useSearchParams } from "react-router-dom";
import { api, defaultHistoryPeriod, SYMBOLS } from "../api";
import CandleChart from "../components/CandleChart";
import { Async, DateTimeField, Empty, PageHead, Segmented, SymbolPicker } from "../components/ui";
import * as f from "../lib/format";
import { useParam, useTz } from "../lib/settings";
import { useApi } from "../lib/useApi";

const TRADES_LIMIT = 50;
const INTERVALS = [{ value: "1h", label: "1 hour" }, { value: "1d", label: "1 day" }];

// The row-key range each request scans (docs/hadoop-hbase.md §5). Shown on the page so the
// HBase design is visible during the demo; the API builds the same keys.
const stamp = (iso, interval) => {
  const s = new Date(iso).toISOString().replace(/[-:T]/g, "");
  return interval === "1h" ? s.slice(0, 10) : s.slice(0, 8);
};
const tradeStamp = (iso) => String(Date.parse(iso)).padStart(13, "0");

function Scan({ table, start, stop }) {
  return (
    <p className="scan" aria-label={`HBase scan of ${table} from ${start} to ${stop}`}>
      <span className="scan-verb">scan</span> <span className="scan-table">{table}</span> {start} <span className="muted">→</span> {stop}
    </p>
  );
}

function Trades({ symbol, candle }) {
  const { tz } = useTz();
  const quote = f.quoteOf(symbol);
  const from = candle?.period_start;
  const to = candle?.period_end;
  const q = useApi((o) => api.historyTrades({ symbol, from, to, limit: TRADES_LIMIT }, o), [symbol, from, to], { enabled: !!candle });

  return (
    <section className="card" aria-labelledby="hi-trades">
      <div className="card-head">
        <h2 id="hi-trades">First {TRADES_LIMIT} trades · {f.candlePeriod(candle, tz)} {f.tzLabel(tz)}</h2>
      </div>
      {candle && <Scan table="trades_history" start={`${symbol}#${tradeStamp(from)}`} stop={`${symbol}#${tradeStamp(to)}`} />}
      <Async q={q} height={240} empty={<Empty title="No trades stored for this period">The history load may not cover it yet.</Empty>}>
        {(rows) => (
          <div className="table-wrap trades-wrap">
            <table>
              <thead>
                <tr>
                  <th>Time</th><th className="r">Price ({quote})</th><th className="r">Quantity</th><th className="r">Value ({quote})</th><th>Taker</th><th>Row key</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((t) => (
                  <tr key={t.row_key}>
                    <td className="num">{f.timeMs(t.trade_time, tz)}</td>
                    <td className="r num">{f.price(t.price)}</td>
                    <td className="r num">{t.quantity}</td>
                    <td className="r num">{f.price(t.quote_volume)}</td>
                    {/* Binance: buyer is maker → the seller hit the bid */}
                    <td className={t.is_buyer_maker ? "down" : "up"}>{t.is_buyer_maker ? "Sell" : "Buy"}</td>
                    <td className="rowkey">{t.row_key}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Async>
    </section>
  );
}

export default function History() {
  const { tz } = useTz();
  const [, setParams] = useSearchParams();
  const [symbol] = useParam("symbol", SYMBOLS[0]);
  const [interval] = useParam("interval", "1h");
  const def = useMemo(() => defaultHistoryPeriod(interval), [interval]);
  const [from, setFrom] = useParam("from", def.from);
  const [to, setTo] = useParam("to", def.to);
  const [at, setAt] = useParam("at", "");
  const valid = from && to && from < to;

  const q = useApi((o) => api.historyCandles({ symbol, interval, from, to }, o), [symbol, interval, from, to], { enabled: !!valid });
  const candles = q.data || [];
  // The selected candle, or the latest one of the period.
  const candle = candles.find((c) => c.period_start === at) || candles[candles.length - 1];

  // Several URL filters changed at once (the selected candle no longer applies). A period left at
  // its default is not in the URL, so it follows the interval; a custom period is kept.
  const update = (changes) =>
    setParams(
      (p) => {
        const next = new URLSearchParams(p);
        for (const [k, v] of Object.entries(changes)) (v ? next.set(k, v) : next.delete(k));
        return next;
      },
      { replace: true },
    );
  const setSymbol = (v) => update({ symbol: v === SYMBOLS[0] ? "" : v, at: "" });
  const changeInterval = (v) => update({ interval: v === "1h" ? "" : v, at: "" });

  return (
    <>
      <PageHead title="History" description="A month of trades kept in HBase, read by symbol and time range. Hourly and daily candles come from Spark and MapReduce batch jobs over HDFS.">
        <SymbolPicker value={symbol} onChange={setSymbol} />
        <Segmented label="Candle" options={INTERVALS} value={interval} onChange={changeInterval} />
        <DateTimeField label="From" value={from} onChange={setFrom} />
        <DateTimeField label="To" value={to} onChange={setTo} />
      </PageHead>

      {!valid ? (
        <div className="card" role="alert"><Empty title="Choose a valid period">“From” must be before “To”.</Empty></div>
      ) : (
        <>
          <section className="card" aria-labelledby="hi-chart">
            <div className="card-head">
              <h2 id="hi-chart">{symbol} · {interval === "1h" ? "hourly" : "daily"} candles · {f.dayYear(from, tz)} → {f.dayYear(to, tz)}</h2>
              {q.data && <span className="hint num">{f.integer(candles.length)} rows</span>}
            </div>
            <Scan table="candles" start={`${symbol}#${interval}#${stamp(from, interval)}`} stop={`${symbol}#${interval}#${stamp(to, interval)}`} />
            <Async q={q} height={420} empty={<Empty title="No candles in this period">History covers July 2026. Pick a period inside it.</Empty>}>
              {(rows) => <CandleChart candles={rows} symbol={symbol} selected={candle?.period_start} onSelect={setAt} />}
            </Async>
          </section>
          {candle && <Trades symbol={symbol} candle={candle} />}
        </>
      )}
    </>
  );
}
