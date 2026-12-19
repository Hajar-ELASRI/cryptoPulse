"""Replay from HBase `trades` into `indicators`, `alerts` and `runs` (in-memory HBase, needs pyspark)."""

import argparse
import unittest
from unittest import mock
from datetime import datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

from pyspark.sql import SparkSession

from cryptopulse_spark import gold, hbase
from cryptopulse_spark.jobs.replay import HISTORY_SCHEMA, hbase_rows, history_trades, replay, run_id
from tests.spark.fake_hbase import FakeConnection, FakeTable

H13 = datetime(2026, 7, 1, 13)


def put_trade(table, symbol, trade_id, price, quantity, moment, source="binance"):
    hbase.put_rows(table, [hbase.trade_cells({
        "symbol": symbol, "event_ms": hbase.epoch_ms(moment), "trade_id": trade_id, "price": Decimal(price),
        "quantity": Decimal(quantity), "quote_volume": Decimal(price) * Decimal(quantity), "is_buyer_maker": False,
        "is_best_match": True, "event_id": f"binance:{symbol}:{trade_id}", "source": source})], 10)


class ReplayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]").appName("replay-tests")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_scan_reads_one_symbol_and_period(self):
        table = FakeTable()
        for i, p, m in [(10, "100", 0), (11, "102", 0), (12, "101", 1)]:
            put_trade(table, "BTCUSDT", i, p, "0.5", H13 + timedelta(minutes=m, seconds=1))
        # Another symbol and a trade outside the range must not be read.
        put_trade(table, "ETHUSDT", 1, "5", "1", H13 + timedelta(seconds=1))
        put_trade(table, "BTCUSDT", 13, "5", "1", H13 + timedelta(minutes=2))
        rows = hbase_rows(table, ["BTCUSDT"], H13, H13 + timedelta(minutes=2))
        self.assertEqual([r[2] for r in rows], [10, 11, 12])
        df = gold.minute_aggregates(history_trades(self.spark.createDataFrame(rows, HISTORY_SCHEMA)))
        self.assertEqual(sorted((r.window_start, r.trade_count, str(r.close_price)) for r in df.collect()),
                         [(H13, 2, "102.00000000"), (H13 + timedelta(minutes=1), 1, "101.00000000")])

    def test_run_names_are_checked(self):
        self.assertEqual(run_id("replay-btc-demo"), "replay-btc-demo")
        for bad in ["live", "btc-demo", "replay-BTC", "replay-a#b"]:
            with self.assertRaises(argparse.ArgumentTypeError, msg=bad):
                run_id(bad)

    def test_replay_twice_gives_the_same_rows_and_a_complete_run(self):
        fake = FakeConnection()
        settings = SimpleNamespace(hbase_batch_size=3)
        trades = fake.table(hbase.TRADES_TABLE)
        put_trade(trades, "BTCUSDT", 1, "100", "1", H13 + timedelta(seconds=1))
        put_trade(trades, "BTCUSDT", 2, "100", "2000", H13 + timedelta(seconds=30))       # large trade
        put_trade(trades, "BTCUSDT", 3, "100.1", "1", H13 + timedelta(minutes=1, seconds=1))  # +0.1%: no price alert
        put_trade(trades, "BTCUSDT", 4, "999", "5000", H13 + timedelta(minutes=1, seconds=2), source="demo-burst")
        # Rows of an older replay of the same run, and of another run sharing its prefix.
        stale = hbase.indicator_row_key("replay-t", "BTCUSDT", H13 + timedelta(minutes=40)).encode()
        other = hbase.indicator_row_key("replay-t-2", "BTCUSDT", H13).encode()
        fake.table(hbase.INDICATORS_TABLE).put(stale, {b"i:close_price": b"1"})
        fake.table(hbase.INDICATORS_TABLE).put(other, {b"i:close_price": b"1"})

        params = gold.AlertParams()
        counts = []
        for _ in range(2):
            totals = replay(self.spark, settings, params, "replay-t", ["BTCUSDT"], H13, H13 + timedelta(minutes=3),
                            chunk_minutes=1, connect_to=fake.connect)
            counts.append((totals, len(fake.data(hbase.INDICATORS_TABLE)), len(fake.data(hbase.ALERTS_TABLE))))
        self.assertEqual(counts[0], counts[1])
        totals = counts[0][0]
        self.assertEqual(totals["trades"], 3)  # the synthetic trade is left out
        self.assertEqual(totals["large_trade_alerts"], 1)

        indicators = fake.data(hbase.INDICATORS_TABLE)
        self.assertNotIn(stale, indicators)
        self.assertIn(other, indicators)
        self.assertEqual(sorted(k for k in indicators if k.startswith(b"replay-t#")),
                         [b"replay-t#BTCUSDT#202607011300", b"replay-t#BTCUSDT#202607011301"])
        # The second minute's context is the first minute, from the previous chunk.
        self.assertEqual(indicators[b"replay-t#BTCUSDT#202607011301"][b"i:change_pct"], b"0.1")

        (alert,) = fake.data(hbase.ALERTS_TABLE).values()
        self.assertIn(alert[b"a:ref_trade"], fake.data(hbase.TRADES_TABLE))

        run = fake.data(hbase.RUNS_TABLE)[b"replay-t"]
        self.assertEqual(run[b"r:status"], b"complete")
        self.assertEqual(run[b"r:symbols"], b"BTCUSDT")
        self.assertEqual(run[b"r:indicator_count"], b"2")
        self.assertEqual(run[b"r:alert_count"], b"1")
        self.assertEqual(run[b"r:data_start"], b"2026-07-01T13:00:01.000Z")
        self.assertEqual(run[b"r:data_end"], b"2026-07-01T13:01:01.000Z")
        self.assertEqual(run[b"r:large_trade_quote"], b"100000")

    def test_a_failed_replay_says_so(self):
        fake = FakeConnection()
        settings = SimpleNamespace(hbase_batch_size=3)
        put_trade(fake.table(hbase.TRADES_TABLE), "BTCUSDT", 1, "100", "1", H13)

        def broken(spark, *args, **kwargs):
            raise RuntimeError("spark went away")

        with mock.patch("cryptopulse_spark.hbase_sink.process_windows", broken):
            with self.assertRaises(RuntimeError):
                replay(self.spark, settings, gold.AlertParams(), "replay-f", ["BTCUSDT"], H13,
                       H13 + timedelta(minutes=1), chunk_minutes=1, connect_to=fake.connect)
        self.assertEqual(fake.data(hbase.RUNS_TABLE)[b"replay-f"][b"r:status"], b"failed")


if __name__ == "__main__":
    unittest.main()
