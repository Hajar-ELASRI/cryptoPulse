"""Candles from HDFS trades (history + raw), with alert counts, checked by hand."""

import json
import os
import shutil
import tempfile
import unittest
from datetime import datetime
from decimal import Decimal

from pyspark.sql import SparkSession

from cryptopulse_spark import candles, hbase, hbase_sink, history, raw
from cryptopulse_spark.jobs.candles import interval_list, scan_live_alerts, write_candles
from tests.spark.fake_hbase import FakeTable

SYMBOLS = ["BTCUSDT", "ETHUSDT"]
H13 = datetime(2026, 7, 1, 13)
KAFKA_SCHEMA = "value string, topic string, partition int, offset long, timestamp timestamp"


def history_rows(spark, rows):
    """rows: (trade_id, price, quantity, event_time) for BTCUSDT."""
    data = [(f"binance:BTCUSDT:{i}", "BTCUSDT", "2026-07", i, Decimal(p), Decimal(q), Decimal(p) * Decimal(q), t,
             hbase.epoch_ms(t), False, True) for i, p, q, t in rows]
    return spark.createDataFrame(data, "event_id string, symbol string, month string, trade_id long, "
                                       "price decimal(18,8), quantity decimal(18,8), quote_volume decimal(37,16), "
                                       "event_time timestamp, event_ms long, is_buyer_maker boolean, is_best_match boolean")


def kafka_trade(trade_id, price, quantity, event_time, offset):
    value = json.dumps({"event_id": f"binance:BTCUSDT:{trade_id}", "source": "binance", "symbol": "BTCUSDT",
                        "trade_id": trade_id, "price": price, "quantity": quantity,
                        "event_time": event_time.isoformat() + "Z", "is_buyer_maker": False})
    return (value, "crypto-trades", 0, offset, event_time)


class CandleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("candle-tests")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.root = tempfile.mkdtemp(prefix="cryptopulse-candles-")
        # History: trades 1-4 in hour 13, trade 5 in hour 14.
        history.write_parquet(history_rows(cls.spark, [
            (1, "100", "1", datetime(2026, 7, 1, 13, 0, 5)),
            (2, "104", "2", datetime(2026, 7, 1, 13, 20)),
            (3, "98", "1", datetime(2026, 7, 1, 13, 40)),
            (4, "101", "1", datetime(2026, 7, 1, 13, 59, 59)),
            (5, "110", "1", datetime(2026, 7, 1, 14, 0, 1)),
        ]), cls.root)
        # Raw: trade 4 again (also in history) and a new trade 6 at the same time as 4: the
        # trade id breaks the tie, so 6 is the close. One invalid message.
        kafka = cls.spark.createDataFrame([
            kafka_trade(4, "101", "1", datetime(2026, 7, 1, 13, 59, 59), 0),
            kafka_trade(6, "102", "0.5", datetime(2026, 7, 1, 13, 59, 59), 1),
            ("not json", "crypto-trades", 0, 2, datetime(2026, 7, 1, 13, 30)),
        ], KAFKA_SCHEMA)
        (raw.raw_events(kafka, "crypto-trades").write.partitionBy("date", "symbol")
         .parquet(raw.raw_path(cls.root, "crypto-trades")))

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.root, ignore_errors=True)

    def trades(self, start=H13, end=datetime(2026, 7, 2)):
        return candles.combine([candles.history_source(self.spark, self.root, SYMBOLS, start, end),
                                candles.raw_source(self.spark, self.root, SYMBOLS, start, end)])

    def test_hour_by_hand(self):
        rows = {r.period_start: r for r in candles.candle_aggregates(self.trades(), "1h").collect()}
        h = rows[H13]
        # Trades 1, 2, 3, 4, 6 (4 counted once): open 100, high 104, low 98, close 102 (trade 6).
        self.assertEqual((h.open, h.high, h.low, h.close),
                         (Decimal("100"), Decimal("104"), Decimal("98"), Decimal("102")))
        self.assertEqual(h.trade_count, 5)
        self.assertEqual(h.base_volume, Decimal("5.5"))            # 1 + 2 + 1 + 1 + 0.5
        self.assertEqual(h.quote_volume, Decimal("558"))           # 100 + 208 + 98 + 101 + 51
        self.assertEqual(rows[datetime(2026, 7, 1, 14)].trade_count, 1)

    def test_day_and_range(self):
        day = candles.candle_aggregates(self.trades(), "1d").collect()
        self.assertEqual([(r.period_start, r.trade_count, r.close) for r in day],
                         [(datetime(2026, 7, 1), 6, Decimal("110"))])
        only_13 = candles.candle_aggregates(self.trades(H13, datetime(2026, 7, 1, 14)), "1h").collect()
        self.assertEqual([r.period_start for r in only_13], [H13])

    def test_missing_folders_are_not_an_error(self):
        empty = tempfile.mkdtemp()
        try:
            self.assertIsNone(candles.combine([candles.history_source(self.spark, empty, SYMBOLS, H13, datetime(2026, 7, 2)),
                                               candles.raw_source(self.spark, empty, SYMBOLS, H13, datetime(2026, 7, 2))]))
        finally:
            shutil.rmtree(empty)

    def test_empty_folders_are_not_an_error(self):
        # hadoop-init creates the folders before anything is written in them.
        empty = tempfile.mkdtemp()
        try:
            os.makedirs(history.trades_path(empty))
            os.makedirs(raw.raw_path(empty, "crypto-trades"))
            trades = candles.combine([candles.history_source(self.spark, empty, SYMBOLS, H13, datetime(2026, 7, 2)),
                                      candles.raw_source(self.spark, empty, SYMBOLS, H13, datetime(2026, 7, 2))])
            self.assertEqual(trades.count(), 0)
        finally:
            shutil.rmtree(empty)

    def test_an_unreadable_folder_is_an_error(self):
        broken = tempfile.mkdtemp()
        try:
            folder = os.path.join(broken, "history", "trades")
            os.makedirs(folder)
            with open(os.path.join(folder, "part-0.parquet"), "w") as handle:
                handle.write("not parquet")
            with self.assertRaises(Exception):
                candles.history_source(self.spark, broken, SYMBOLS, H13, datetime(2026, 7, 2)).count()
        finally:
            shutil.rmtree(broken)

    def test_alert_counts_follow_the_minute_they_are_about(self):
        alerts = self.spark.createDataFrame([
            ("BTCUSDT", "VOLUME_SPIKE", datetime(2026, 7, 1, 13, 59), datetime(2026, 7, 1, 14, 0)),
            ("BTCUSDT", "LARGE_TRADE", datetime(2026, 7, 1, 13, 20), datetime(2026, 7, 1, 13, 20, 1)),
            ("BTCUSDT", "LARGE_TRADE", datetime(2026, 7, 1, 13, 21), datetime(2026, 7, 1, 13, 21, 1)),
            ("BTCUSDT", "PRICE_MOVE", datetime(2026, 7, 1, 14, 0), datetime(2026, 7, 1, 14, 1)),
        ], candles.ALERTS_SCHEMA)
        rows = candles.with_alerts(candles.candle_aggregates(self.trades(), "1h"),
                                   candles.alert_counts(alerts, "1h")).collect()
        got = {r.period_start: (r.volume_spike, r.price_move, r.large_trade) for r in rows}
        # The spike ends at 14:00 but is about 13:59, so it counts for hour 13.
        self.assertEqual(got, {H13: (1, 0, 2), datetime(2026, 7, 1, 14): (0, 1, 0)})

    def test_live_alerts_are_read_from_hbase_by_the_minute_they_are_about(self):
        table = FakeTable()
        def alert(run, kind, window_start, event_time, trade_id=None):
            return hbase_sink.alert_cells({"type": kind, "severity": "warning", "symbol": "BTCUSDT",
                                           "event_time": event_time, "window_start": window_start,
                                           "observed_value": 1.0, "threshold": 1.0, "unit": "x", "reason": "r",
                                           "trade_id": trade_id}, run, H13)
        end = datetime(2026, 7, 1, 14)
        hbase.put_rows(table, [
            alert("live", "VOLUME_SPIKE", datetime(2026, 7, 1, 13, 59), end),          # about 13:59: in
            alert("live", "PRICE_MOVE", end, datetime(2026, 7, 1, 14, 1)),             # about 14:00: out
            alert("live", "LARGE_TRADE", H13, datetime(2026, 7, 1, 13, 0, 1), 5),       # in
            alert("replay-x", "LARGE_TRADE", H13, datetime(2026, 7, 1, 13, 0, 1), 5),   # another run: out
        ], 10)
        rows = scan_live_alerts(table, ["BTCUSDT"], H13, end)
        self.assertEqual(sorted((r[1], r[2]) for r in rows),
                         [("LARGE_TRADE", H13), ("VOLUME_SPIKE", datetime(2026, 7, 1, 13, 59))])

    def test_cells_and_column_owners(self):
        rows = candles.with_alerts(candles.candle_aggregates(self.trades(), "1h"), None).collect()
        table = FakeTable()
        self.assertEqual(write_candles(table, rows, "1h", 50), 2)
        cells = table.rows[b"BTCUSDT#1h#2026070113"]
        self.assertEqual(cells[b"p:close"], b"102")
        self.assertEqual(cells[b"v:quote"], b"558")
        self.assertEqual(cells[b"v:trades"], b"5")
        self.assertEqual(cells[b"a:large_trade"], b"0")

        day = candles.with_alerts(candles.candle_aggregates(self.trades(), "1d"), None).collect()
        write_candles(table, day, "1d", 50)
        daily = table.rows[b"BTCUSDT#1d#20260701"]
        self.assertEqual(daily[b"v:base"], b"6.5")
        # Daily quote volume and trade count belong to the MapReduce job.
        self.assertNotIn(b"v:quote", daily)
        self.assertNotIn(b"v:trades", daily)
        # A run with --no-alerts keeps the alert counts already stored.
        table.rows[b"BTCUSDT#1h#2026070113"][b"a:large_trade"] = b"2"
        write_candles(table, rows, "1h", 50, alerts=False)
        self.assertEqual(table.rows[b"BTCUSDT#1h#2026070113"][b"a:large_trade"], b"2")
        # Scan of one day of hourly rows, as the API does.
        start, stop = hbase.candle_scan_range("BTCUSDT", "1h", datetime(2026, 7, 1), datetime(2026, 7, 2))
        keys = [k for k, _ in table.scan(row_start=start.encode(), row_stop=stop.encode())]
        self.assertEqual(keys, [b"BTCUSDT#1h#2026070113", b"BTCUSDT#1h#2026070114"])

    def test_period_helpers(self):
        self.assertEqual(candles.align(datetime(2026, 7, 1, 13, 30), datetime(2026, 7, 1, 15, 1), "1h"),
                         (H13, datetime(2026, 7, 1, 16)))
        self.assertEqual(candles.align(datetime(2026, 7, 1, 13), datetime(2026, 7, 2), "1d"),
                         (datetime(2026, 7, 1), datetime(2026, 7, 2)))
        self.assertEqual(candles.months(datetime(2026, 11, 30), datetime(2027, 2, 1)), ["2026-11", "2026-12", "2027-01"])
        self.assertEqual(interval_list("1h,1d"), ["1h", "1d"])
        with self.assertRaises(Exception):
            interval_list("5m")


if __name__ == "__main__":
    unittest.main()
