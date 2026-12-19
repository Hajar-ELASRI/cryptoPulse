"""Batch job: HDFS trades -> HBase `candles` (1h and/or 1d), with the live alert counts of HBase `alerts`.

The period is widened to whole hours/days, so every row written is complete; re-running a
period overwrites the same cells.

Example:
  candles.py --symbols BTCUSDT,ETHUSDT --intervals 1h,1d \
      --start 2026-07-01T00:00:00Z --end 2026-08-01T00:00:00Z
"""

import argparse
import logging
import time
from datetime import timedelta

from pyspark.sql import SparkSession

from cryptopulse_spark import candles, hbase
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


ALERT_COLUMNS = [b"a:type", b"a:window_start", b"a:event_time"]


def scan_live_alerts(table, symbols, start, end) -> list[tuple]:
    """Live alerts about minutes in [start, end), as `candles.ALERTS_SCHEMA` tuples.

    The key holds `event_time`, and a window alert is dated at the end of its minute: scan one
    minute past `end`, then keep the alerts whose `window_start` is in the period.
    """
    rows = []
    for symbol in symbols:
        row_start, row_stop = hbase.alert_scan_range(hbase.LIVE_RUN, symbol, start, end + timedelta(minutes=1))
        for _, data in table.scan(row_start=row_start.encode(), row_stop=row_stop.encode(), columns=ALERT_COLUMNS):
            window_start = hbase.parse_time_text(data.get(b"a:window_start"))
            event_time = hbase.parse_time_text(data.get(b"a:event_time"))
            if start <= (window_start or event_time) < end:
                rows.append((symbol, hbase.text(data, b"a:type"), window_start, event_time))
    return rows


def live_alerts(spark, settings, symbols, start, end):
    """Live alerts about minutes in [start, end), as a DataFrame (`candles.ALERTS_SCHEMA`)."""
    with hbase.session(settings) as connection:
        rows = scan_live_alerts(connection.table(hbase.ALERTS_TABLE), symbols, start, end)
    # Zero alerts is a real answer (the counts become 0); say so, in case the live data is gone.
    LOG.info("%s live alerts in HBase for %s -> %s", len(rows), start.isoformat(), end.isoformat())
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
    parser.add_argument("--no-alerts", action="store_true",
                        help="do not count alerts; keep the a:* cells already stored (for periods Kafka no longer has)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    use_utc()

    settings = Settings.from_env()
    spark = (SparkSession.builder.appName("cryptopulse-candles")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    began = time.monotonic()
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
        alerts = None if args.no_alerts else live_alerts(spark, settings, args.symbols, start, end)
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
