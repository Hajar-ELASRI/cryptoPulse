"""Raw layer in HDFS: every Kafka message kept as received (docs/hadoop-hbase.md section 4).

  <root>/raw/trades/date=YYYY-MM-DD/symbol=SYM/
  <root>/raw/news/date=YYYY-MM-DD/
  <root>/raw/social/date=YYYY-MM-DD/
  <root>/raw/sentiment/date=YYYY-MM-DD/

Columns: `event_id`, `topic`, `partition`, `offset`, `kafka_time`, `raw` (the JSON text), plus
the partition columns. Nothing is validated or dropped here: an invalid message is stored too,
so it can be inspected or re-processed. `date` is the day of the message's `event_time`, or of
the Kafka timestamp when that is missing or unreadable.
"""

from pyspark.sql import DataFrame, functions as F

# topic -> (folder, partition columns)
TOPICS = {
    "crypto-trades": ("trades", ["date", "symbol"]),
    "crypto-news": ("news", ["date"]),
    "crypto-social": ("social", ["date"]),
    "crypto-sentiment": ("sentiment", ["date"]),
}
UNKNOWN_SYMBOL = "UNKNOWN"
COLUMNS = ["event_id", "topic", "partition", "offset", "kafka_time", "raw"]


def raw_path(root: str, topic: str) -> str:
    return f"{root}/raw/{TOPICS[topic][0]}"


def raw_events(kafka: DataFrame, topic: str) -> DataFrame:
    """Kafka-shaped rows (`value`, `topic`, `partition`, `offset`, `timestamp`) of one topic."""
    text = F.col("value").cast("string")
    event_time = F.to_timestamp(F.get_json_object(text, "$.event_time"))
    columns = [
        F.get_json_object(text, "$.event_id").alias("event_id"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_time"),
        text.alias("raw"),
        F.date_format(F.coalesce(event_time, F.col("timestamp")), "yyyy-MM-dd").alias("date"),
    ]
    if "symbol" in TOPICS[topic][1]:
        # Only plain upper-case pair names become folders; anything else goes to symbol=UNKNOWN.
        symbol = F.upper(F.trim(F.get_json_object(text, "$.symbol")))
        columns.append(F.when(symbol.rlike("^[A-Z0-9]{2,20}$"), symbol)
                       .otherwise(F.lit(UNKNOWN_SYMBOL)).alias("symbol"))
    return kafka.select(*columns)


def as_kafka(raw_files: DataFrame) -> DataFrame:
    """Stored raw rows back in the Kafka shape, so `silver.parse_trades` can read them."""
    return raw_files.select(F.col("raw").alias("value"), "topic", "partition", "offset",
                            F.col("kafka_time").alias("timestamp"))
