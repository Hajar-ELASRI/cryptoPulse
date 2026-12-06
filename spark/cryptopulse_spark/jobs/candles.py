"""Batch job: HDFS trades -> HBase `candles` (1h and/or 1d), with live alert counts from MongoDB.

The period is widened to whole hours/days, so every row written is complete; re-running a
period overwrites the same cells.

Example:
  candles.py --symbols BTCUSDT,ETHUSDT --intervals 1h,1d \
      --start 2026-07-01T00:00:00Z --end 2026-08-01T00:00:00Z
"""

import argparse
import logging
import time

from pyspark.sql import SparkSession

from cryptopulse_spark import candles, hbase, mongo_sink
from cryptopulse_spark.config import Settings, use_utc
from cryptopulse_spark.jobs.history_load import csv_list
from cryptopulse_spark.jobs.replay import parse_time

LOG = logging.getLogger("candles")


def interval_list(value: str) -> list[str]:
    intervals = [item.strip() for item in value.split(",") if item.strip()]
    unknown = [i for i in intervals if i not in candles.UNITS]
    if unknown or not intervals:
        raise argparse.ArgumentTypeError(f"intervals must be among {sorted(candles.UNITS)}: {value}")
    return intervals


def live_alerts(spark, database, symbols, start, end):
    """Live alerts about minutes in [start, end), as a DataFrame (`candles.ALERTS_SCHEMA`)."""
    cursor = database["alerts"].find(
        {"run_id": "live", "mode": "live", "symbol": {"$in": symbols},
         # window alerts carry event_time = end of their minute: look one minute further.
         "event_time": {"$gte": start, "$lte": end}},
        {"symbol": 1, "type": 1, "window_start": 1, "event_time": 1})
    rows = [(d["symbol"], d["type"], d.get("window_start"), d["event_time"]) for d in cursor
            if start <= (d.get("window_start") or d["event_time"]) < end]
    # Zero alerts is a real answer (the counts become 0); say so, in case MongoDB was emptied.
    LOG.info("%s live alerts in MongoDB for %s -> %s", len(rows), start.isoformat(), end.isoformat())
    return spark.createDataFrame(rows, candles.ALERTS_SCHEMA) if rows else None


def write_candles(table, rows, interval: str, batch_size: int, alerts: bool = True) -> int:
    return hbase.put_rows(table, (candles.candle_cells(r.asDict(), interval, alerts) for r in rows), batch_size)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--symbols", required=True, type=csv_list)
    parser.add_argument("--intervals", default="1h,1d", type=interval_list, help="1h, 1d or 1h,1d")
    parser.add_argument("--start", required=True, help="UTC, e.g. 2026-07-01T00:00:00Z")
    parser.add_argument("--end", required=True, help="UTC, exclusive")
    parser.add_argument("--source", choices=["history", "raw", "both"], default="both",
                        help="HDFS history archives, live raw messages, or both (deduplicated by event_id)")
    parser.add_argument("--no-alerts", action="store_true", help="do not read MongoDB; keep the a:* cells already stored")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    use_utc()

    settings = Settings.from_env()
    spark = (SparkSession.builder.appName("cryptopulse-candles")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    began = time.monotonic()
    database = None if args.no_alerts else mongo_sink.connect(settings.mongo_uri, settings.mongo_database)
    for interval in args.intervals:
        start, end = candles.align(parse_time(args.start), parse_time(args.end), interval)
        sources = []
        if args.source in ("history", "both"):
            sources.append(candles.history_source(spark, settings.hdfs_root, args.symbols, start, end))
        if args.source in ("raw", "both"):
            sources.append(candles.raw_source(spark, settings.hdfs_root, args.symbols, start, end))
        trades = candles.combine(sources)
        if trades is None:
            LOG.warning("%s: no trades in HDFS for %s -> %s", interval, start, end)
            continue
        alerts = None if database is None else live_alerts(spark, database, args.symbols, start, end)
        counts = None if alerts is None else candles.alert_counts(alerts, interval)
        # Small (one row per symbol and hour/day): compute everything before opening the HBase
        # connection, which the Thrift server closes after 60 s without a request.
        rows = candles.with_alerts(candles.candle_aggregates(trades, interval), counts).collect()
        with hbase.session(settings) as connection:
            written = write_candles(connection.table(hbase.CANDLES_TABLE), rows, interval,
                                    settings.hbase_batch_size, alerts=not args.no_alerts)
        LOG.info("%s %s -> %s: %s candles", interval, start.isoformat(), end.isoformat(), written)
    LOG.info("done in %.1fs", time.monotonic() - began)


if __name__ == "__main__":
    main()
