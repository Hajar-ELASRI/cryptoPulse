"""Job settings read from environment variables."""

import os
import time
from dataclasses import dataclass


def use_utc() -> None:
    """Run the job in UTC, as the containers do: PySpark converts naive Python datetimes with
    the process time zone, so a job started elsewhere would otherwise shift times and row keys."""
    os.environ["TZ"] = "UTC"
    time.tzset()


def _csv(value: str) -> list[str]:
    return [item.strip().upper() for item in value.split(",") if item.strip()]


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str
    mongo_uri: str
    mongo_database: str
    symbols: list[str]
    checkpoint_dir: str
    watermark: str
    gold_watermark: str
    editorial_watermark: str
    max_offsets_per_trigger: int
    hdfs_root: str
    hbase_host: str
    hbase_port: int
    hbase_batch_size: int
    hbase_rows_per_partition: int
    hbase_transport: str
    hbase_protocol: str

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"),
            mongo_uri=os.getenv("MONGO_URI", "mongodb://mongo:27017"),
            mongo_database=os.getenv("MONGO_DATABASE", "crypto_pulse"),
            symbols=_csv(os.getenv("BINANCE_SYMBOLS", "btcusdt,ethusdt")),
            checkpoint_dir=os.getenv("SPARK_CHECKPOINT_DIR", "/opt/spark/checkpoints"),
            watermark=os.getenv("SILVER_WATERMARK", "10 minutes"),
            gold_watermark=os.getenv("GOLD_WATERMARK", "1 minute"),
            editorial_watermark=os.getenv("EDITORIAL_WATERMARK", "1 day"),
            max_offsets_per_trigger=int(os.getenv("SPARK_MAX_OFFSETS_PER_TRIGGER", "50000")),
            # Root of the CryptoPulse folders in HDFS (docs/hadoop-hbase.md section 4). Tests and
            # machines without the cluster can point it at a local folder instead.
            hdfs_root=os.getenv("HDFS_ROOT", "hdfs://namenode:8020/cryptopulse").rstrip("/"),
            hbase_host=os.getenv("HBASE_THRIFT_HOST", "hbase-thrift"),
            hbase_port=int(os.getenv("HBASE_THRIFT_PORT", "9090")),
            hbase_batch_size=int(os.getenv("HBASE_BATCH_SIZE", "1000")),
            # Rows the driver holds at once while loading HBase (one Spark partition).
            hbase_rows_per_partition=int(os.getenv("HBASE_ROWS_PER_PARTITION", "100000")),
            # Must match how the HBase Thrift (v1) server is started: `hbase thrift start` without
            # -f/-c/-hsha/-nonblocking is buffered + binary. Framed servers need `framed`.
            hbase_transport=os.getenv("HBASE_THRIFT_TRANSPORT", "buffered"),
            hbase_protocol=os.getenv("HBASE_THRIFT_PROTOCOL", "binary"),
        )
