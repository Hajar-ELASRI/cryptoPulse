"""Silver trades job: Kafka `crypto-trades` -> HBase `trades` / `rejected`, then large-trade `alerts`.

Run `--once` to drain what is currently in Kafka and stop (useful for checks and demos).
"""

import argparse
import logging
import time

from datetime import datetime

from pyspark.sql import SparkSession

from cryptopulse_spark import gold, hbase_sink, silver
from cryptopulse_spark.config import Settings, use_utc

LOG = logging.getLogger("trades_stream")


def build_session() -> SparkSession:
    return (
        SparkSession.builder.appName("cryptopulse-silver-trades")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="process available data, then stop")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    use_utc()
    settings = Settings.from_env()
    params = gold.AlertParams.from_env()
    spark = build_session()
    hbase_sink.write_live_run(settings, params)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
        .option("subscribe", "crypto-trades")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", settings.max_offsets_per_trigger)
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = silver.deduplicate(silver.parse_trades(raw, settings.symbols), settings.watermark)

    def write_batch(batch, batch_id: int) -> None:
        started = time.monotonic()
        trades = silver.silver_trades(batch).cache()
        try:
            # Trades first: a large-trade alert points to its row in `trades`.
            valid, rejected = hbase_sink.write_silver_batch(settings, trades, silver.rejected_trades(batch))
            large = hbase_sink.write_large_trade_alerts(
                settings, gold.large_trade_alerts(trades, params), "live", datetime.utcnow())
        finally:
            trades.unpersist()
        LOG.info("batch %s: %s trades written, %s rejected, %s large-trade alerts, %.1fs",
                 batch_id, valid, rejected, large, time.monotonic() - started)

    writer = (
        parsed.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", f"{settings.checkpoint_dir}/silver-trades")
    )
    query = (writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime="5 seconds")).start()
    query.awaitTermination()


if __name__ == "__main__":
    main()
