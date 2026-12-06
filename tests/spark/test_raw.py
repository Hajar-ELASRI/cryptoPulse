"""Raw layer: Kafka-shaped rows -> partitioned Parquet, with the real Spark file sink.

Kafka is replaced by a folder of JSON files with the same columns, read as a stream, so the
streaming query, its checkpoint and the partition folders are the ones the job uses.
"""

import json
import os
import shutil
import tempfile
import unittest
from datetime import datetime

from pyspark.sql import SparkSession

from cryptopulse_spark import raw, silver

KAFKA_SCHEMA = "value string, topic string, partition int, offset long, timestamp timestamp"


def trade(trade_id, symbol="BTCUSDT", event_time="2026-07-01T23:59:59.900Z"):
    return json.dumps({"event_id": f"binance:{symbol}:{trade_id}", "source": "binance", "symbol": symbol,
                       "trade_id": trade_id, "price": "67000.10", "quantity": "0.5",
                       "event_time": event_time, "ingested_at": "2026-07-02T00:00:00Z", "is_buyer_maker": False})


def kafka_row(value, offset, topic="crypto-trades", timestamp="2026-07-02T00:00:01"):
    return {"value": value, "topic": topic, "partition": 0, "offset": offset, "timestamp": timestamp}


class RawTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("raw-tests")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="cryptopulse-raw-")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def batch(self, rows):
        df = self.spark.createDataFrame(
            [(r["value"], r["topic"], r["partition"], r["offset"], datetime.fromisoformat(r["timestamp"])) for r in rows],
            KAFKA_SCHEMA)
        return df

    def test_columns_and_partitions(self):
        rows = [kafka_row(trade(1), 0),
                kafka_row(trade(2, symbol="ethusdt"), 1),
                kafka_row(trade(3, symbol="../x"), 2),
                kafka_row("not json", 3),
                kafka_row(json.dumps({"event_id": "binance:BTCUSDT:4", "symbol": "BTCUSDT"}), 4)]
        out = {r.offset: r for r in raw.raw_events(self.batch(rows), "crypto-trades").collect()}
        self.assertEqual(out[0].event_id, "binance:BTCUSDT:1")
        self.assertEqual((out[0].date, out[0].symbol), ("2026-07-01", "BTCUSDT"))  # event day, not Kafka day
        self.assertEqual(out[0].raw, trade(1))
        self.assertEqual(out[1].symbol, "ETHUSDT")
        self.assertEqual(out[2].symbol, raw.UNKNOWN_SYMBOL)
        self.assertEqual((out[3].event_id, out[3].date, out[3].symbol), (None, "2026-07-02", raw.UNKNOWN_SYMBOL))
        self.assertEqual(out[4].date, "2026-07-02")  # no event_time: Kafka day

    def test_news_has_no_symbol_folder(self):
        rows = [kafka_row(json.dumps({"event_id": "rss:a", "event_time": "2026-07-01T10:00:00Z"}), 0, topic="crypto-news")]
        df = raw.raw_events(self.batch(rows), "crypto-news")
        self.assertNotIn("symbol", df.columns)
        self.assertEqual(df.first().date, "2026-07-01")

    def test_stream_to_files_once_per_message(self):
        source = os.path.join(self.tmp, "kafka")
        os.makedirs(source)
        target = raw.raw_path(self.tmp, "crypto-trades")
        checkpoint = os.path.join(self.tmp, "checkpoint")

        def run():
            stream = self.spark.readStream.schema(KAFKA_SCHEMA).json(source)
            query = (raw.raw_events(stream, "crypto-trades").writeStream.format("parquet")
                     .partitionBy("date", "symbol").option("path", target)
                     .option("checkpointLocation", checkpoint).trigger(availableNow=True).start())
            query.awaitTermination()

        def drop(name, rows):
            with open(os.path.join(source, name), "w") as handle:
                handle.write("\n".join(json.dumps(r) for r in rows))

        drop("a.json", [kafka_row(trade(1), 0), kafka_row(trade(2, symbol="ETHUSDT"), 1)])
        run()
        run()  # nothing new: the checkpoint prevents a second copy
        drop("b.json", [kafka_row(trade(3, event_time="2026-07-02T00:00:00.100Z"), 2)])
        run()

        self.assertTrue(os.path.isdir(os.path.join(target, "date=2026-07-01", "symbol=BTCUSDT")))
        self.assertTrue(os.path.isdir(os.path.join(target, "date=2026-07-02", "symbol=BTCUSDT")))
        stored = self.spark.read.parquet(target)
        self.assertEqual(sorted(r.offset for r in stored.collect()), [0, 1, 2])

        # The stored text goes back through the Silver parser unchanged.
        parsed = silver.parse_trades(raw.as_kafka(stored), ["BTCUSDT", "ETHUSDT"])
        self.assertEqual(parsed.filter("reason is null").count(), 3)


if __name__ == "__main__":
    unittest.main()
