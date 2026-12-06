"""Replay input conversion (run in the spark-test container: needs pyspark and bson)."""

import unittest
from datetime import datetime

from bson.int64 import Int64
from bson.decimal128 import Decimal128
from pyspark.sql import SparkSession

from cryptopulse_spark import gold, hbase
from cryptopulse_spark.jobs.replay import HISTORY_SCHEMA, history_row, history_trades, hbase_rows
from tests.spark.fake_hbase import FakeTable


class ReplayRowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").appName("replay-tests").getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_bson_int64_trade_id_is_accepted(self):
        # As read from trades_history: ids above 2^31 come back as Int64.
        doc = {"event_id": "history:BTCUSDT:6466017477", "symbol": "BTCUSDT", "trade_id": Int64(6466017477),
               "price": "107000.10", "quantity": Decimal128("0.002"), "event_time": datetime(2026, 7, 1, 0, 0, 1)}
        row = self.spark.createDataFrame([history_row(doc)], HISTORY_SCHEMA).first()
        self.assertEqual(row.trade_id, 6466017477)
        self.assertEqual(row.quantity, "0.002")

    def test_hbase_source_gives_the_same_minutes_as_mongo(self):
        # Same three trades, once as Mongo documents and once as HBase rows.
        docs = [{"event_id": f"binance:BTCUSDT:{i}", "symbol": "BTCUSDT", "trade_id": Int64(i),
                 "price": p, "quantity": "0.5", "event_time": datetime(2026, 7, 1, 13, m, 1)}
                for i, p, m in [(10, "100", 0), (11, "102", 0), (12, "101", 1)]]
        table = FakeTable()
        for d in docs:
            ms = hbase.epoch_ms(d["event_time"])
            hbase.put_rows(table, [(hbase.trade_row_key("BTCUSDT", ms, int(d["trade_id"])).encode(), {
                b"t:event_id": d["event_id"].encode(), b"t:price": d["price"].encode(),
                b"t:quantity": b"0.5"})], 10)
        # Another symbol and a trade outside the range must not be read.
        hbase.put_rows(table, [(hbase.trade_row_key("ETHUSDT", hbase.epoch_ms(datetime(2026, 7, 1, 13, 0, 1)), 1).encode(),
                                {b"t:event_id": b"binance:ETHUSDT:1", b"t:price": b"5", b"t:quantity": b"1"}),
                               (hbase.trade_row_key("BTCUSDT", hbase.epoch_ms(datetime(2026, 7, 1, 13, 2)), 13).encode(),
                                {b"t:event_id": b"binance:BTCUSDT:13", b"t:price": b"5", b"t:quantity": b"1"})], 10)

        from_hbase = hbase_rows(table, ["BTCUSDT"], datetime(2026, 7, 1, 13), datetime(2026, 7, 1, 13, 2))
        from_mongo = [history_row(d) for d in docs]
        self.assertEqual(from_hbase, from_mongo)

        def minutes(rows):
            df = gold.minute_aggregates(history_trades(self.spark.createDataFrame(rows, HISTORY_SCHEMA)))
            return sorted((r.window_start, r.trade_count, str(r.close_price)) for r in df.collect())
        self.assertEqual(minutes(from_hbase), minutes(from_mongo))
        self.assertEqual(len(minutes(from_hbase)), 2)


if __name__ == "__main__":
    unittest.main()
