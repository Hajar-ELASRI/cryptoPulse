"""Hourly and daily candles for HBase `candles` (docs/hbase-only.md section 3, docs/hadoop-hbase.md section 5).

Candles are computed from the trades kept in HDFS, the source of truth:

- `history/trades` Parquet (Binance archives, `history.py`),
- `raw/trades` Parquet (live Kafka messages, `raw.py`), parsed with the same Silver rules.

Both give trades with the same `event_id` (`binance:SYM:trade_id`), so a trade present in both
is counted once. Synthetic trades (`source = demo-burst`, only in the live messages) are left out.
Alert counts come from the HBase `alerts` of the live run, grouped by the minute the alert is
about (`window_start`).

Row key `SYM#1h#yyyyMMddHH` or `SYM#1d#yyyyMMdd`. Columns written here:
  p:open, p:high, p:low, p:close          every row
  v:base                                  every row
  v:quote, v:trades                       1h rows only (1d rows: the MapReduce job, Mossab)
  a:volume_spike, a:price_move, a:large_trade   every row, 0 included (left out with --no-alerts)
"""

from datetime import datetime, timedelta

from pyspark.sql import DataFrame, functions as F

from cryptopulse_spark import hbase, history, raw, silver

UNITS = {"1h": "hour", "1d": "day"}
STEPS = {"1h": timedelta(hours=1), "1d": timedelta(days=1)}
ALERT_TYPES = {"VOLUME_SPIKE": "volume_spike", "PRICE_MOVE": "price_move", "LARGE_TRADE": "large_trade"}
TRADE_COLUMNS = ["event_id", "symbol", "trade_id", "price", "quantity", "quote_volume", "event_time"]
ALERTS_SCHEMA = "symbol string, type string, window_start timestamp, event_time timestamp"
# Columns another job owns, per interval: never written here.
MAPREDUCE_COLUMNS = {"1d": {b"v:quote", b"v:trades"}}


def align(start: datetime, end: datetime, interval: str) -> tuple[datetime, datetime]:
    """Widen [start, end) to whole periods, so every candle written is complete."""
    if interval == "1h":
        lower = start.replace(minute=0, second=0, microsecond=0)
    else:
        lower = start.replace(hour=0, minute=0, second=0, microsecond=0)
    upper = lower
    while upper < end:
        upper += STEPS[interval]
    return lower, upper


def months(start: datetime, end: datetime) -> list[str]:
    """`YYYY-MM` of every month touched by [start, end)."""
    out, year, month = [], start.year, start.month
    last = end - timedelta(microseconds=1)
    while (year, month) <= (last.year, last.month):
        out.append(f"{year:04d}-{month:02d}")
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return out


def _in_range(df: DataFrame, start: datetime, end: datetime) -> DataFrame:
    return df.filter((F.col("event_time") >= F.lit(start)) & (F.col("event_time") < F.lit(end)))


def path_exists(spark, path: str) -> bool:
    """Whether a folder exists, in HDFS or locally (same Hadoop file system API as Spark)."""
    jpath = spark._jvm.org.apache.hadoop.fs.Path(path)
    return jpath.getFileSystem(spark._jsc.hadoopConfiguration()).exists(jpath)


# Read with this schema, so a raw folder whose first batches were empty is not a schema error.
RAW_SCHEMA = ("event_id string, topic string, partition int, offset long, kafka_time timestamp, raw string, "
              "date string, symbol string")


def history_source(spark, root: str, symbols: list[str], start: datetime, end: datetime) -> DataFrame | None:
    """None only when no history was ever loaded; any other read error stops the job."""
    if not path_exists(spark, history.trades_path(root)):
        return None
    df = history.read_parquet(spark, root, symbols, months(start, end))
    return _in_range(df, start, end).select(*TRADE_COLUMNS)


def raw_source(spark, root: str, symbols: list[str], start: datetime, end: datetime) -> DataFrame | None:
    """None only when the raw job never wrote; any other read error stops the job."""
    path = raw.raw_path(root, "crypto-trades")
    if not path_exists(spark, path):
        return None
    stored = spark.read.schema(RAW_SCHEMA).parquet(path)
    days = (F.col("date") >= start.strftime("%Y-%m-%d")) & \
           (F.col("date") <= (end - timedelta(microseconds=1)).strftime("%Y-%m-%d"))
    stored = stored.filter(days & F.col("symbol").isin(symbols))
    trades = silver.silver_trades(silver.parse_trades(raw.as_kafka(stored), symbols))
    trades = trades.filter(F.col("source") != hbase.SYNTHETIC_SOURCE)
    return _in_range(trades, start, end).select(*TRADE_COLUMNS)


def combine(sources: list[DataFrame | None]) -> DataFrame | None:
    present = [s for s in sources if s is not None]
    if not present:
        return None
    union = present[0]
    for other in present[1:]:
        union = union.unionByName(other)
    return union.dropDuplicates(["event_id"])


def candle_aggregates(trades: DataFrame, interval: str) -> DataFrame:
    """One row per symbol and period. Open/close are the first/last trade by (event_time, trade_id)."""
    order = F.struct("event_time", "trade_id")
    return (trades.groupBy("symbol", F.date_trunc(UNITS[interval], "event_time").alias("period_start"))
            .agg(F.min_by("price", order).alias("open"),
                 F.max("price").alias("high"),
                 F.min("price").alias("low"),
                 F.max_by("price", order).alias("close"),
                 F.sum("quantity").alias("base_volume"),
                 F.sum("quote_volume").alias("quote_volume"),
                 F.count(F.lit(1)).cast("long").alias("trade_count")))


def alert_counts(alerts: DataFrame, interval: str) -> DataFrame:
    """Alerts per symbol, period and type. An alert belongs to the minute it is about
    (`window_start`; window alerts have `event_time` = end of that minute)."""
    bucket = F.date_trunc(UNITS[interval], F.coalesce("window_start", "event_time"))
    counts = (alerts.filter(F.col("type").isin(list(ALERT_TYPES)))
              .groupBy("symbol", bucket.alias("period_start"))
              .pivot("type", list(ALERT_TYPES)).count())
    return counts.select("symbol", "period_start",
                         *[F.coalesce(F.col(t), F.lit(0)).cast("long").alias(c) for t, c in ALERT_TYPES.items()])


def with_alerts(candles: DataFrame, counts: DataFrame | None) -> DataFrame:
    if counts is None:
        return candles.select("*", *[F.lit(0).cast("long").alias(c) for c in ALERT_TYPES.values()])
    joined = candles.join(counts, ["symbol", "period_start"], "left")
    return joined.fillna(0, subset=list(ALERT_TYPES.values()))


def candle_cells(row: dict, interval: str, alerts: bool = True) -> tuple[bytes, dict]:
    """`alerts=False` leaves the `a:*` cells out, so counts written by an earlier run stay."""
    key = hbase.candle_row_key(row["symbol"], interval, row["period_start"])
    cells = {
        b"p:open": row["open"], b"p:high": row["high"], b"p:low": row["low"], b"p:close": row["close"],
        b"v:base": row["base_volume"], b"v:quote": row["quote_volume"], b"v:trades": row["trade_count"],
        **{f"a:{c}".encode(): row[c] for c in ALERT_TYPES.values()},
    }
    skip = MAPREDUCE_COLUMNS.get(interval, set())
    return key.encode(), {name: hbase.encode(value) for name, value in cells.items()
                          if name not in skip and (alerts or not name.startswith(b"a:"))}
