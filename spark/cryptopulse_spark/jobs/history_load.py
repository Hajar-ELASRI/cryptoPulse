"""Batch job: Binance CSV in HDFS -> typed Parquet in HDFS -> HBase `trades` (with `source = binance`).

Re-running a month gives the same result: its Parquet partition is replaced and the HBase
puts land on the same row keys.

Example:
  history_load.py --symbols BTCUSDT --months 2026-07
  history_load.py --symbols BTCUSDT,ETHUSDT --months 2026-07,2026-08 --skip-hbase
"""

import argparse
import logging
import math
import re
import time

from pyspark.sql import SparkSession, functions as F

from cryptopulse_spark import hbase, history
from cryptopulse_spark.config import Settings, use_utc

LOG = logging.getLogger("history_load")


def csv_list(value: str) -> list[str]:
    return [item.strip().upper() for item in value.split(",") if item.strip()]


def month_list(value: str) -> list[str]:
    months = [item.strip() for item in value.split(",") if item.strip()]
    for month in months:
        if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month):
            raise argparse.ArgumentTypeError(f"month must be YYYY-MM: {month}")
    return months


def small_partitions(trades, rows_per_partition: int):
    """The same trades in partitions of about `rows_per_partition` rows, in key order.

    A month comes from one `.csv.gz` (gzip cannot be split), so it is one big partition, and
    `toLocalIterator` brings a whole partition to the driver at once: a full month ran out of
    memory. A range split on the row-key order bounds what the driver holds, and the puts go
    to HBase in key order.
    """
    count = trades.count()
    parts = max(1, math.ceil(count / rows_per_partition))
    return trades.repartitionByRange(parts, "event_ms", "trade_id").sortWithinPartitions("event_ms", "trade_id")


def load_hbase(settings, trades, connect_to=hbase.connect) -> int:
    split = small_partitions(trades, settings.hbase_rows_per_partition)
    rows = (hbase.trade_cells(row.asDict()) for row in split.toLocalIterator())
    return hbase.write(settings, hbase.TRADES_TABLE, rows, settings.hbase_batch_size, connect_to)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--symbols", required=True, type=csv_list, help="comma separated, e.g. BTCUSDT,ETHUSDT")
    parser.add_argument("--months", required=True, type=month_list, help="comma separated YYYY-MM")
    parser.add_argument("--skip-parquet", action="store_true", help="reuse the Parquet already in HDFS")
    parser.add_argument("--skip-hbase", action="store_true", help="only write Parquet")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    use_utc()

    settings = Settings.from_env()
    spark = (SparkSession.builder.appName("cryptopulse-history-load")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    began = time.monotonic()

    if not args.skip_parquet:
        parsed = history.parse_history_csv(history.read_csv(spark, settings.hdfs_root, args.symbols, args.months)).cache()
        for row in parsed.groupBy("reason").count().collect():
            (LOG.info if row.reason is None else LOG.warning)("%s rows: %s", row.reason or "valid", row["count"])
        history.write_parquet(history.history_trades(parsed), settings.hdfs_root)
        parsed.unpersist()
        LOG.info("Parquet written under %s", history.trades_path(settings.hdfs_root))

    if not args.skip_hbase:
        trades = history.read_parquet(spark, settings.hdfs_root, args.symbols, args.months)
        for symbol in args.symbols:
            for month in args.months:
                part = trades.filter((F.col("symbol") == symbol) & (F.col("month") == month))
                written = load_hbase(settings, part)
                LOG.info("%s %s: %s rows put in %s", symbol, month, written, hbase.TRADES_TABLE)
    LOG.info("done in %.1fs", time.monotonic() - began)


if __name__ == "__main__":
    main()
