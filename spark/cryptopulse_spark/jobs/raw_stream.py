"""Raw job: the four Kafka topics -> Parquet in HDFS, unchanged (docs/hadoop-hbase.md section 4).

One streaming query per topic, each with the Spark file sink: a batch's files are listed in the
folder's `_spark_metadata` log only once it commits, so a restart neither loses nor repeats a
batch. The trigger is long (2 minutes by default) so HDFS gets fewer, bigger files.

Run `--once` to copy what is currently in Kafka and stop.
"""

import argparse
import logging
import os

from pyspark.sql import SparkSession

from cryptopulse_spark import raw
from cryptopulse_spark.config import Settings

LOG = logging.getLogger("raw_stream")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="process available data, then stop")
    parser.add_argument("--trigger", default=os.getenv("RAW_TRIGGER", "2 minutes"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    settings = Settings.from_env()
    spark = (SparkSession.builder.appName("cryptopulse-raw")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())

    queries = []
    for topic, (folder, partitions) in raw.TOPICS.items():
        kafka = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", settings.max_offsets_per_trigger)
            .option("failOnDataLoss", "false")
            .load()
        )
        writer = (
            raw.raw_events(kafka, topic).writeStream
            .queryName(f"raw-{folder}")
            .format("parquet")
            .partitionBy(*partitions)
            .option("path", raw.raw_path(settings.hdfs_root, topic))
            .option("checkpointLocation", f"{settings.checkpoint_dir}/raw-{folder}")
        )
        writer = writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime=args.trigger)
        queries.append(writer.start())
        LOG.info("%s -> %s", topic, raw.raw_path(settings.hdfs_root, topic))

    if args.once:
        for query in queries:
            query.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
