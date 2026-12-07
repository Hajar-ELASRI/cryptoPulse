"""Binance monthly trade archives in HDFS: parse the CSV, keep typed Parquet, feed HBase.

Input (written by `scripts/historical_loader.py`, docs/hadoop-hbase.md section 4):
  <root>/history/csv/symbol=SYM/SYM-trades-YYYY-MM.csv.gz
Output:
  <root>/history/trades/symbol=SYM/month=YYYY-MM/  (Parquet)

Binance Spot trade CSV columns: id, price, qty, quote_qty, time, is_buyer_maker, is_best_match.
Some files have a header line; `time` is in milliseconds before 2025 and microseconds after.
"""

from pyspark.sql import Column, DataFrame, functions as F

from cryptopulse_spark.hbase import MAX_EPOCH_MS, MAX_TRADE_ID
from cryptopulse_spark.silver import DECIMAL

CSV_SCHEMA = ("trade_id string, price string, quantity string, quote_quantity string, "
              "time string, is_buyer_maker string, is_best_match string")
BOOLEANS = ["true", "false"]
# Above 1e14 the value can only be microseconds (1e14 ms is the year 5138).
MICROS_FROM = 10**14

TRADE_COLUMNS = ["event_id", "symbol", "month", "trade_id", "price", "quantity", "quote_volume",
                 "event_time", "event_ms", "is_buyer_maker", "is_best_match"]
# Read with this schema: `hadoop-init` creates the folder empty, and Spark cannot infer a schema from nothing.
PARQUET_SCHEMA = ("event_id string, symbol string, month string, trade_id long, price decimal(18,8), "
                  "quantity decimal(18,8), quote_volume decimal(37,16), event_time timestamp, event_ms long, "
                  "is_buyer_maker boolean, is_best_match boolean")


def csv_path(root: str, symbol: str, month: str) -> str:
    return f"{root}/history/csv/symbol={symbol}/{symbol}-trades-{month}.csv.gz"


def trades_path(root: str) -> str:
    return f"{root}/history/trades"


def read_csv(spark, root: str, symbols: list[str], months: list[str]) -> DataFrame:
    paths = [csv_path(root, s, m) for s in symbols for m in months]
    return spark.read.schema(CSV_SCHEMA).option("header", "false").csv(paths).withColumn("file", F.input_file_name())


def _bool(name: str) -> Column:
    return F.lower(F.trim(F.col(name)))


def parse_history_csv(raw: DataFrame) -> DataFrame:
    """Typed trades plus a `reason` column (null when valid). Header lines are dropped.

    `raw` has the CSV_SCHEMA columns and `file` (the path, which gives symbol and month).
    """
    micros = (F.when(F.col("time_l") > MICROS_FROM, F.col("time_l"))
              .otherwise(F.col("time_l") * 1000))
    parsed = (
        raw.filter(~F.trim("trade_id").rlike("^[A-Za-z_]"))  # header line
        .withColumn("symbol", F.regexp_extract("file", r"symbol=([A-Z0-9]+)/", 1))
        .withColumn("month", F.regexp_extract("file", r"-trades-(\d{4}-\d{2})\.csv", 1))
        .withColumn("trade_id_l", F.when(F.trim("trade_id").rlike(r"^\d{1,18}$"), F.trim("trade_id").cast("long")))
        .withColumn("time_l", F.when(F.trim("time").rlike(r"^\d{1,18}$"), F.trim("time").cast("long")))
        .withColumn("price_d", F.col("price").cast(DECIMAL))
        .withColumn("quantity_d", F.col("quantity").cast(DECIMAL))
        .withColumn("micros", micros)
    )
    reason = F.coalesce(
        F.when((F.col("symbol") == "") | (F.col("month") == ""), F.lit("bad_path")),
        # Also refused: values that do not fit the HBase row key (12-digit id, 13-digit ms), so
        # one odd line is rejected here instead of stopping the HBase load later.
        F.when(F.col("trade_id_l").isNull() | (F.col("trade_id_l") > MAX_TRADE_ID), F.lit("invalid_trade_id")),
        F.when(F.col("price_d").isNull(), F.lit("invalid_price")),
        F.when(F.col("quantity_d").isNull(), F.lit("invalid_quantity")),
        F.when(F.col("price_d") <= 0, F.lit("non_positive_price")),
        F.when(F.col("quantity_d") <= 0, F.lit("non_positive_quantity")),
        F.when(F.col("time_l").isNull() | (F.floor(F.col("micros") / 1000) > MAX_EPOCH_MS), F.lit("bad_timestamp")),
        F.when(~_bool("is_buyer_maker").isin(BOOLEANS) | ~_bool("is_best_match").isin(BOOLEANS),
               F.lit("invalid_boolean")),
    )
    return parsed.withColumn("reason", reason)


def history_trades(parsed: DataFrame) -> DataFrame:
    """Valid rows in the Parquet layout (TRADE_COLUMNS)."""
    return parsed.filter(F.col("reason").isNull()).select(
        F.concat(F.lit("binance:"), "symbol", F.lit(":"), F.col("trade_id_l").cast("string")).alias("event_id"),
        "symbol",
        "month",
        F.col("trade_id_l").alias("trade_id"),
        F.col("price_d").alias("price"),
        F.col("quantity_d").alias("quantity"),
        (F.col("price_d") * F.col("quantity_d")).alias("quote_volume"),
        F.expr("timestamp_micros(micros)").alias("event_time"),
        F.floor(F.col("micros") / 1000).cast("long").alias("event_ms"),
        (_bool("is_buyer_maker") == "true").alias("is_buyer_maker"),
        (_bool("is_best_match") == "true").alias("is_best_match"),
    )


def write_parquet(trades: DataFrame, root: str) -> None:
    """Replace the symbol/month partitions present in `trades`, keep the others."""
    (trades.write.mode("overwrite")
     .option("partitionOverwriteMode", "dynamic")
     .partitionBy("symbol", "month")
     .parquet(trades_path(root)))


def read_parquet(spark, root: str, symbols: list[str], months: list[str] | None = None) -> DataFrame:
    df = spark.read.schema(PARQUET_SCHEMA).parquet(trades_path(root)).filter(F.col("symbol").isin(symbols))
    return df.filter(F.col("month").isin(months)) if months else df
