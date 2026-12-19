"""History CSV -> Parquet -> HBase rows, on a local folder instead of HDFS."""

import gzip
import os
import shutil
import tempfile
import unittest
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace

from pyspark.sql import SparkSession

from cryptopulse_spark import hbase, history
from cryptopulse_spark.jobs.history_load import load_hbase, month_list, small_partitions

from tests.spark.fake_hbase import FakeConnection

CSV_BTC = """id,price,qty,quote_qty,time,is_buyer_maker,is_best_match
123456789,67000.10000000,0.02000000,1340.002,1782864006739000,True,True
123456790,67001.00000000,0.01000000,670.01,1782864006739500,false,true
123456791,-1,0.01,0,1782864007000000,true,true
123456792,abc,0.01,0,1782864007000000,true,true
123456793,67000,0.01,670,1782864007000000,maybe,true
1234567890123,67000,0.01,670,1782864007000000,true,true
123456794,67000,0.01,670,99999999999999999,true,true
"""
# Older archive: milliseconds and no header.
CSV_ETH = """55,3500.5,2,7001,1751328006739,false,true
"""


def write_gz(root, symbol, month, text):
    folder = os.path.join(root, "history", "csv", f"symbol={symbol}")
    os.makedirs(folder, exist_ok=True)
    with gzip.open(os.path.join(folder, f"{symbol}-trades-{month}.csv.gz"), "wt") as handle:
        handle.write(text)


class HistoryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("history-tests")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.root = tempfile.mkdtemp(prefix="cryptopulse-hdfs-")
        write_gz(cls.root, "BTCUSDT", "2026-07", CSV_BTC)
        write_gz(cls.root, "ETHUSDT", "2025-07", CSV_ETH)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.root, ignore_errors=True)

    def parsed(self, symbols, months):
        return history.parse_history_csv(history.read_csv(self.spark, self.root, symbols, months))

    def test_reasons(self):
        reasons = sorted((r.trade_id, r.reason) for r in self.parsed(["BTCUSDT"], ["2026-07"]).collect())
        self.assertEqual(reasons, sorted([("123456789", None), ("123456790", None), ("123456791", "non_positive_price"),
                                          ("123456792", "invalid_price"), ("123456793", "invalid_boolean"),
                                          ("123456794", "bad_timestamp"), ("1234567890123", "invalid_trade_id")],
                                         key=lambda r: r[0]))

    def test_typed_values_from_microseconds(self):
        rows = {r.trade_id: r for r in history.history_trades(self.parsed(["BTCUSDT"], ["2026-07"])).collect()}
        first = rows[123456789]
        self.assertEqual(first.event_id, "binance:BTCUSDT:123456789")
        self.assertEqual((first.symbol, first.month), ("BTCUSDT", "2026-07"))
        self.assertEqual(first.event_time, datetime(2026, 7, 1, 0, 0, 6, 739000))
        self.assertEqual(first.event_ms, 1782864006739)
        self.assertEqual(first.quote_volume, Decimal("1340.0020000000000000"))
        self.assertTrue(first.is_buyer_maker)
        # 500 microseconds later: same millisecond, so the trade id keeps the order in HBase.
        self.assertEqual(rows[123456790].event_ms, 1782864006739)
        self.assertFalse(rows[123456790].is_buyer_maker)

    def test_milliseconds_without_header(self):
        row = history.history_trades(self.parsed(["ETHUSDT"], ["2025-07"])).first()
        self.assertEqual((row.trade_id, row.event_ms, row.event_time),
                         (55, 1751328006739, datetime(2025, 7, 1, 0, 0, 6, 739000)))

    def test_parquet_then_hbase_is_repeatable(self):
        for _ in range(2):  # the second run replaces the partition instead of appending
            history.write_parquet(history.history_trades(self.parsed(["BTCUSDT"], ["2026-07"])), self.root)
        history.write_parquet(history.history_trades(self.parsed(["ETHUSDT"], ["2025-07"])), self.root)
        stored = history.read_parquet(self.spark, self.root, ["BTCUSDT"], ["2026-07"])
        self.assertEqual(stored.count(), 2)
        self.assertTrue(os.path.isdir(os.path.join(self.root, "history", "trades", "symbol=BTCUSDT", "month=2026-07")))
        self.assertEqual(history.read_parquet(self.spark, self.root, ["ETHUSDT"]).count(), 1)

        connection = FakeConnection()
        settings = SimpleNamespace(hbase_batch_size=100, hbase_rows_per_partition=100)
        self.assertEqual(load_hbase(settings, stored, connect_to=lambda _: connection), 2)
        load_hbase(settings, stored, connect_to=lambda _: connection)
        stored_rows = connection.data(hbase.TRADES_TABLE)
        self.assertEqual(sorted(stored_rows), [b"BTCUSDT#1782864006739#000123456789",
                                               b"BTCUSDT#1782864006739#000123456790"])
        cells = stored_rows[b"BTCUSDT#1782864006739#000123456789"]
        self.assertEqual(cells[b"t:price"], b"67000.1")
        self.assertEqual(cells[b"t:quote_volume"], b"1340.002")
        self.assertEqual(cells[b"t:is_best_match"], b"true")
        self.assertEqual(cells[b"t:source"], b"binance")
        # The live copy of the same trade owns these: an archive load must not blank them.
        self.assertNotIn(b"t:ingested_at", cells)
        self.assertNotIn(b"t:processed_at", cells)

    def test_a_month_is_split_into_small_ordered_partitions(self):
        # One big partition, as read from a single .csv.gz.
        rows = [(f"binance:BTCUSDT:{i}", i, 1782864000000 + (i * 7919) % 1000) for i in range(1000)]
        one = self.spark.createDataFrame(rows, "event_id string, trade_id long, event_ms long").coalesce(1)
        split = small_partitions(one, 250)
        self.assertEqual(split.rdd.getNumPartitions(), 4)
        sizes = split.rdd.glom().map(len).collect()
        self.assertEqual(sum(sizes), 1000)
        self.assertLessEqual(max(sizes), 400)  # range bounds are sampled, so roughly equal
        # Read back partition by partition, the rows come in row-key order.
        keys = [(r.event_ms, r.trade_id) for r in split.toLocalIterator()]
        self.assertEqual(keys, sorted(keys))

    def test_month_argument(self):
        self.assertEqual(month_list("2026-07, 2026-08"), ["2026-07", "2026-08"])
        with self.assertRaises(Exception):
            month_list("2026-13")


if __name__ == "__main__":
    unittest.main()
