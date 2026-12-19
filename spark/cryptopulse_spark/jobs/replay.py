"""Replay a period of HBase `trades` through the Gold logic.

Output goes to `indicators` and `alerts` under its own run (`replay-<name>`), never mixed with live
data. Re-running with the same run first deletes that run's rows, so the result is reproducible.
Synthetic trades (`source = demo-burst`) are left out.

The run's row in `runs` says how far it is: `running` while chunks are written, then `complete`
or `failed`, with the period found in the data and the counts (docs/hbase-only.md section 3).

Example:
  replay.py --run-id replay-btc-demo --symbols BTCUSDT \
      --start 2026-07-01T00:00:00Z --end 2026-07-01T06:00:00Z
"""

import argparse
import logging
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, functions as F

from cryptopulse_spark import gold, hbase, hbase_sink, silver
from cryptopulse_spark.config import Settings, use_utc

LOG = logging.getLogger("replay")
HISTORY_SCHEMA = "event_id string, symbol string, trade_id long, price string, quantity string, event_time timestamp"


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc).replace(tzinfo=None)


def run_id(value: str) -> str:
    """`replay-` + lower-case letters, digits, `-` or `_`: the run is the start of the row keys."""
    if not value.startswith("replay-"):
        raise argparse.ArgumentTypeError("--run-id must start with 'replay-' so live data is never overwritten")
    try:
        return hbase.check_run(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error


def hbase_rows(table, symbols, start, end) -> list[tuple]:
    """One range scan per symbol: `SYM#<start ms>` up to `SYM#<end ms>` (exclusive)."""
    return [row for symbol in symbols for row in hbase.scan_trades(table, symbol, start, end)]


def history_trades(df):
    """`trades` rows in the same shape the Silver job produces."""
    typed = (df.withColumn("price", F.col("price").cast(silver.DECIMAL))
             .withColumn("quantity", F.col("quantity").cast(silver.DECIMAL)))
    return (typed.filter((F.col("price") > 0) & (F.col("quantity") > 0))
            .withColumn("quote_volume", F.col("price") * F.col("quantity")))


def replay(spark, settings, params, run: str, symbols: list[str], start: datetime, end: datetime,
           chunk_minutes: int, connect_to=hbase.connect) -> dict:
    """Clear the run, then replay [start, end) chunk by chunk, keeping its `runs` row up to date."""
    started_at = datetime.utcnow()
    hbase_sink.write_run(settings, run, {
        "status": "running", "symbols": symbols, "requested_start": start, "requested_end": end,
        "data_start": None, "data_end": None, "indicator_count": 0, "alert_count": 0,
        **hbase_sink.threshold_values(params), "started_at": started_at, "updated_at": started_at,
    }, connect_to)
    totals = {"trades": 0, "indicators": 0, "window_alerts": 0, "large_trade_alerts": 0}
    data_start = data_end = None
    try:
        removed = hbase_sink.clear_run(settings, run, connect_to)
        LOG.info("cleared the old rows of %s: %s", run, removed)
        cursor = start
        while cursor < end:
            upper = min(cursor + timedelta(minutes=chunk_minutes), end)
            # One connection per chunk: Spark work in between would outlast the Thrift idle timeout.
            with hbase.session(settings, connect_to) as connection:
                rows = hbase_rows(connection.table(hbase.TRADES_TABLE), symbols, cursor, upper)
            if rows:
                trades = history_trades(spark.createDataFrame(rows, HISTORY_SCHEMA)).cache()
                now = datetime.utcnow()
                try:
                    indicators, alerts = hbase_sink.process_windows(
                        spark, settings, gold.minute_aggregates(trades), run, params, now, connect_to)
                    large = hbase_sink.write_large_trade_alerts(
                        settings, gold.large_trade_alerts(trades, params), run, now, connect_to)
                finally:
                    trades.unpersist()
                times = [r[5] for r in rows]
                data_start = min(times) if data_start is None else min(data_start, *times)
                data_end = max(times) if data_end is None else max(data_end, *times)
                for name, value in (("trades", len(rows)), ("indicators", indicators),
                                    ("window_alerts", alerts), ("large_trade_alerts", large)):
                    totals[name] += value
                hbase_sink.write_run(settings, run, {
                    "data_start": data_start, "data_end": data_end, "indicator_count": totals["indicators"],
                    "alert_count": totals["window_alerts"] + totals["large_trade_alerts"],
                    "updated_at": datetime.utcnow()}, connect_to)
            LOG.info("%s -> %s: %s trades", cursor.isoformat(), upper.isoformat(), len(rows))
            cursor = upper
    except BaseException:
        try:
            hbase_sink.write_run(settings, run, {"status": "failed", "updated_at": datetime.utcnow()}, connect_to)
        except Exception:  # HBase itself may be down: keep the original error
            LOG.exception("could not mark %s as failed in runs", run)
        raise
    hbase_sink.write_run(settings, run, {"status": "complete", "updated_at": datetime.utcnow()}, connect_to)
    return totals


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", required=True, type=run_id, help="'replay-' + lower-case letters, digits, '-', '_'")
    parser.add_argument("--symbols", required=True, help="comma separated, e.g. BTCUSDT,ETHUSDT")
    parser.add_argument("--start", required=True, help="inclusive UTC time, e.g. 2026-07-01T00:00:00Z")
    parser.add_argument("--end", required=True, help="exclusive UTC time")
    parser.add_argument("--chunk-minutes", type=int, default=30, help="minutes of trades loaded at once")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    use_utc()

    settings = Settings.from_env()
    params = gold.AlertParams.from_env()
    spark = (SparkSession.builder.appName(f"cryptopulse-{args.run_id}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    start, end = parse_time(args.start).replace(second=0, microsecond=0), parse_time(args.end)

    began = time.monotonic()
    totals = replay(spark, settings, params, args.run_id, symbols, start, end, args.chunk_minutes)
    LOG.info("replay %s done in %.1fs: %s", args.run_id, time.monotonic() - began, totals)


if __name__ == "__main__":
    main()
