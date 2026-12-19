"""Row keys, cell encoding and scans for HBase (no cluster and no Spark needed)."""

import unittest
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace

from cryptopulse_spark import hbase
from tests.spark.fake_hbase import FakeConnection, FakeTable

T = datetime(2026, 7, 1, 0, 0, 6, 739000)


class EncodingTests(unittest.TestCase):
    def test_values_follow_the_agreed_text_format(self):
        self.assertEqual(hbase.encode(Decimal("67000.10000000")), b"67000.1")
        self.assertEqual(hbase.encode(1.0), b"1")
        self.assertEqual(hbase.encode(0.62), b"0.62")
        self.assertEqual(hbase.encode(1.5e-07), b"0.00000015")  # no exponent
        self.assertEqual(hbase.encode(T), b"2026-07-01T00:00:06.739Z")
        self.assertEqual(hbase.encode(datetime(2026, 7, 1)), b"2026-07-01T00:00:00.000Z")
        self.assertEqual(hbase.encode(True), b"true")
        self.assertEqual(hbase.encode(["BTC", "ETH"]), b"BTC,ETH")
        self.assertEqual(hbase.encode([]), b"")
        self.assertEqual(hbase.encode(42), b"42")

    def test_null_is_an_empty_value_not_the_word_none(self):
        self.assertEqual(hbase.encode(None), b"")
        self.assertIsNone(hbase.text({b"a:baseline": b""}, b"a:baseline"))
        self.assertIsNone(hbase.text({}, b"a:baseline"))

    def test_times_round_trip(self):
        self.assertEqual(hbase.parse_time_text(hbase.encode(T)), T)
        self.assertIsNone(hbase.parse_time_text(b""))

    def test_refused_values(self):
        with self.assertRaises(ValueError):
            hbase.encode(float("nan"))
        with self.assertRaises(ValueError):
            hbase.encode(["A,B"])

    def test_decimal_text(self):
        self.assertEqual(hbase.decimal_text(Decimal("100.00000000")), "100")
        self.assertEqual(hbase.decimal_text(Decimal("0E-8")), "0")
        self.assertEqual(hbase.decimal_text("0.00012000"), "0.00012")


class KeyTests(unittest.TestCase):
    def test_trade_key_matches_the_documented_example(self):
        self.assertEqual(hbase.epoch_ms(T), 1782864006739)
        self.assertEqual(hbase.trade_row_key("BTCUSDT", 1782864006739, 123456789),
                         "BTCUSDT#1782864006739#000123456789")

    def test_byte_order_is_time_then_trade_id(self):
        keys = [hbase.trade_row_key("BTCUSDT", ms, tid) for ms, tid in
                [(999, 5), (1000, 2), (1000, 10), (10**12, 3), (1782864006739, 1)]]
        self.assertEqual(sorted(k.encode() for k in keys), [k.encode() for k in keys])

    def test_key_round_trip(self):
        key = hbase.trade_row_key("ETHUSDT", 1782864006739, 3651234567)
        self.assertEqual(hbase.parse_trade_row_key(key.encode()), ("ETHUSDT", 1782864006739, 3651234567))

    def test_out_of_range_values_are_refused(self):
        for bad in [lambda: hbase.trade_row_key("BTCUSDT", 1, 10**12),
                    lambda: hbase.trade_row_key("btcusdt", 1, 1),
                    lambda: hbase.trade_row_key("BTC#USDT", 1, 1),
                    lambda: hbase.trade_row_key("BTCUSDT", -1, 1),
                    lambda: hbase.rejected_row_key("crypto-trades", 1000, 1)]:
            with self.assertRaises(ValueError):
                bad()

    def test_indicator_and_alert_keys(self):
        minute = datetime(2026, 7, 1, 13, 5)
        self.assertEqual(hbase.indicator_row_key("live", "BTCUSDT", minute), "live#BTCUSDT#202607011305")
        self.assertEqual(hbase.parse_indicator_row_key(b"replay-x#BTCUSDT#202607011305"),
                         ("replay-x", "BTCUSDT", minute))
        self.assertEqual(hbase.alert_row_key("live", "BTCUSDT", T, "LARGE_TRADE", 7),
                         "live#BTCUSDT#1782864006739#LARGE_TRADE#000000000007")
        self.assertEqual(hbase.alert_row_key("live", "BTCUSDT", T, "VOLUME_SPIKE", None),
                         "live#BTCUSDT#1782864006739#VOLUME_SPIKE#000000000000")

    def test_run_names(self):
        self.assertEqual(hbase.check_run("replay-btc_demo-2"), "replay-btc_demo-2")
        for bad in ["", "replay-", "replay-BTC", "replay-a#b", "other", "live2"]:
            with self.assertRaises(ValueError, msg=bad):
                hbase.check_run(bad)
        # The prefix keeps its `#`: `replay-btc` must not match the rows of `replay-btc-2`.
        self.assertEqual(hbase.run_prefix("replay-btc"), "replay-btc#")
        self.assertFalse(hbase.indicator_row_key("replay-btc-2", "BTCUSDT", T).startswith(hbase.run_prefix("replay-btc")))

    def test_news_and_rejected_keys(self):
        self.assertEqual(hbase.news_row_key("ALL", 1782864006739, "rss:abc"), "ALL#1782864006739#rss:abc")
        self.assertEqual(hbase.rejected_row_key("crypto-trades", 2, 41), "crypto-trades#002#000000000041")
        self.assertFalse(hbase.valid_symbol("ALL"))
        self.assertFalse(hbase.valid_symbol("btc"))
        self.assertTrue(hbase.valid_symbol("BTCUSDT"))

    def test_candle_keys(self):
        self.assertEqual(hbase.candle_row_key("BTCUSDT", "1h", datetime(2026, 7, 1, 13)), "BTCUSDT#1h#2026070113")
        self.assertEqual(hbase.candle_row_key("BTCUSDT", "1d", datetime(2026, 7, 1)), "BTCUSDT#1d#20260701")
        with self.assertRaises(ValueError):
            hbase.candle_row_key("BTCUSDT", "5m", datetime(2026, 7, 1))


class TradeTests(unittest.TestCase):
    def trade(self, ms, trade_id, price="100.5", source=None):
        row = {"symbol": "BTCUSDT", "event_ms": ms, "trade_id": trade_id, "price": Decimal(price),
               "quantity": Decimal("0.01000000"), "quote_volume": Decimal(price) * Decimal("0.01"),
               "is_buyer_maker": True, "is_best_match": False, "event_id": f"binance:BTCUSDT:{trade_id}"}
        if source:
            row["source"] = source
        return row

    def test_archive_cells_are_text(self):
        key, cells = hbase.trade_cells(self.trade(1782864006739, 7))
        self.assertEqual(key, b"BTCUSDT#1782864006739#000000000007")
        self.assertEqual(cells[b"t:price"], b"100.5")
        self.assertEqual(cells[b"t:quantity"], b"0.01")
        self.assertEqual(cells[b"t:quote_volume"], b"1.005")
        self.assertEqual(cells[b"t:is_buyer_maker"], b"true")
        self.assertEqual(cells[b"t:source"], b"binance")

    def test_live_and_archive_copies_share_one_row(self):
        live = {"event_id": "binance:BTCUSDT:7", "source": "binance", "symbol": "BTCUSDT", "trade_id": 7,
                "price": Decimal("100.50000000"), "quantity": Decimal("0.01"), "quote_volume": Decimal("1.005"),
                "event_time": T, "ingested_at": T, "processed_at": None, "is_buyer_maker": True}
        live_key, live_cells = hbase.live_trade_cells(live)
        archive_key, _ = hbase.trade_cells(self.trade(hbase.epoch_ms(T), 7))
        self.assertEqual(live_key, archive_key)
        self.assertEqual(live_cells[b"t:processed_at"], b"")
        self.assertNotIn(b"t:is_best_match", live_cells)

    def test_put_then_scan_a_half_open_time_range(self):
        table = FakeTable()
        start, end = datetime(2026, 7, 1, 13), datetime(2026, 7, 1, 14)
        ms = hbase.epoch_ms
        trades = [self.trade(ms(start) - 1, 1), self.trade(ms(start), 2), self.trade(ms(start), 3),
                  self.trade(ms(end) - 1, 4), self.trade(ms(end), 5), self.trade(ms(start) + 5, 6, source="demo-burst")]
        self.assertEqual(hbase.put_rows(table, (hbase.trade_cells(t) for t in reversed(trades)), batch_size=2), 6)
        # A second load of the same trades replaces them.
        hbase.put_rows(table, (hbase.trade_cells(t) for t in trades), batch_size=2)
        self.assertEqual(len(table.rows), 6)

        rows = list(hbase.scan_trades(table, "BTCUSDT", start, end))
        self.assertEqual([r[2] for r in rows], [2, 3, 4])  # the synthetic trade 6 is left out
        self.assertEqual(rows[0], ("binance:BTCUSDT:2", "BTCUSDT", 2, "100.5", "0.01", start))
        self.assertEqual(len(list(hbase.scan_trades(table, "BTCUSDT", start, end, include_synthetic=True))), 4)


class SessionTests(unittest.TestCase):
    def test_connection_is_closed_even_on_error(self):
        closed = []

        class Recording(FakeConnection):
            def close(self):
                closed.append(True)

        with hbase.session(settings=None, connect_to=lambda _: Recording()) as connection:
            connection.table(hbase.TRADES_TABLE).put(b"k", {b"t:price": b"1"})
        with self.assertRaises(RuntimeError):
            with hbase.session(settings=None, connect_to=lambda _: Recording()):
                raise RuntimeError("thrift went away")
        self.assertEqual(closed, [True, True])

    def test_write_opens_one_connection_per_batch(self):
        fake = FakeConnection()
        rows = [(f"BTCUSDT#{i:013d}#000000000001".encode(), {b"t:price": b"1"}) for i in range(5)]
        self.assertEqual(hbase.write(None, hbase.TRADES_TABLE, iter(rows), 2, fake.connect), 5)
        self.assertEqual(fake.opened, 3)  # 2 + 2 + 1
        self.assertEqual(len(fake.data(hbase.TRADES_TABLE)), 5)

    def test_prefix_delete_and_multi_get(self):
        fake, settings = FakeConnection(), SimpleNamespace()
        rows = [(k, {b"i:close_price": b"1"}) for k in
                [b"replay-btc#BTCUSDT#202607011300", b"replay-btc-2#BTCUSDT#202607011300", b"live#BTCUSDT#202607011300"]]
        hbase.write(settings, hbase.INDICATORS_TABLE, rows, 10, fake.connect)
        keys = hbase.prefix_keys(settings, hbase.INDICATORS_TABLE, hbase.run_prefix("replay-btc"), fake.connect)
        self.assertEqual(keys, [b"replay-btc#BTCUSDT#202607011300"])
        hbase.delete_rows(settings, hbase.INDICATORS_TABLE, keys, 10, fake.connect)
        self.assertEqual(sorted(fake.data(hbase.INDICATORS_TABLE)),
                         [b"live#BTCUSDT#202607011300", b"replay-btc-2#BTCUSDT#202607011300"])
        got = hbase.get_rows(settings, hbase.INDICATORS_TABLE, [b"live#BTCUSDT#202607011300", b"missing"],
                             None, fake.connect)
        self.assertEqual(list(got), [b"live#BTCUSDT#202607011300"])


if __name__ == "__main__":
    unittest.main()
