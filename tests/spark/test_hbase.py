"""Row keys, cell encoding and scans for HBase (no cluster needed)."""

import unittest
from datetime import datetime
from decimal import Decimal

from cryptopulse_spark import hbase
from tests.spark.fake_hbase import FakeConnection, FakeTable

T = datetime(2026, 7, 1, 0, 0, 6, 739000)


class KeyTests(unittest.TestCase):
    def test_trade_key_matches_the_documented_example(self):
        self.assertEqual(hbase.epoch_ms(T), 1782864006739)
        self.assertEqual(hbase.trade_row_key("BTCUSDT", 1782864006739, 123456789),
                         "BTCUSDT#1782864006739#000123456789")

    def test_byte_order_is_time_then_trade_id(self):
        keys = [hbase.trade_row_key("BTCUSDT", ms, tid) for ms, tid in
                [(999, 5), (1000, 2), (1000, 10), (10**12, 3), (1782864006739, 1)]]
        self.assertEqual(sorted(k.encode() for k in keys), [k.encode() for k in keys])

    def test_unpadded_ids_would_sort_wrongly(self):
        # The reason for the padding: as plain text, trade 10 sorts before trade 9.
        self.assertLess("BTCUSDT#1000#10", "BTCUSDT#1000#9")
        self.assertLess(hbase.trade_row_key("BTCUSDT", 1000, 9), hbase.trade_row_key("BTCUSDT", 1000, 10))

    def test_key_round_trip(self):
        key = hbase.trade_row_key("ETHUSDT", 1782864006739, 3651234567)
        self.assertEqual(hbase.parse_trade_row_key(key.encode()), ("ETHUSDT", 1782864006739, 3651234567))

    def test_out_of_range_values_are_refused(self):
        with self.assertRaises(ValueError):
            hbase.trade_row_key("BTCUSDT", 1, 10**12)
        with self.assertRaises(ValueError):
            hbase.trade_row_key("btcusdt", 1, 1)
        with self.assertRaises(ValueError):
            hbase.trade_row_key("BTC#USDT", 1, 1)

    def test_candle_keys(self):
        self.assertEqual(hbase.candle_row_key("BTCUSDT", "1h", datetime(2026, 7, 1, 13)), "BTCUSDT#1h#2026070113")
        self.assertEqual(hbase.candle_row_key("BTCUSDT", "1d", datetime(2026, 7, 1)), "BTCUSDT#1d#20260701")
        with self.assertRaises(ValueError):
            hbase.candle_row_key("BTCUSDT", "5m", datetime(2026, 7, 1))

    def test_decimal_text(self):
        self.assertEqual(hbase.decimal_text(Decimal("67000.10000000")), "67000.1")
        self.assertEqual(hbase.decimal_text(Decimal("100.00000000")), "100")
        self.assertEqual(hbase.decimal_text(Decimal("0E-8")), "0")
        self.assertEqual(hbase.decimal_text("0.00012000"), "0.00012")
        with self.assertRaises(ValueError):
            hbase.decimal_text(Decimal("NaN"))


class ScanTests(unittest.TestCase):
    def trade(self, ms, trade_id, price="100.5"):
        return {"symbol": "BTCUSDT", "event_ms": ms, "trade_id": trade_id, "price": Decimal(price),
                "quantity": Decimal("0.01000000"), "quote_volume": Decimal(price) * Decimal("0.01"),
                "is_buyer_maker": True, "is_best_match": False, "event_id": f"binance:BTCUSDT:{trade_id}"}

    def test_cells_are_text(self):
        key, cells = hbase.trade_cells(self.trade(1782864006739, 7))
        self.assertEqual(key, b"BTCUSDT#1782864006739#000000000007")
        self.assertEqual(cells[b"t:price"], b"100.5")
        self.assertEqual(cells[b"t:quantity"], b"0.01")
        self.assertEqual(cells[b"t:quote_volume"], b"1.005")
        self.assertEqual(cells[b"t:is_buyer_maker"], b"true")
        self.assertEqual(cells[b"t:event_id"], b"binance:BTCUSDT:7")

    def test_put_then_scan_a_half_open_time_range(self):
        table = FakeTable()
        start, end = datetime(2026, 7, 1, 13), datetime(2026, 7, 1, 14)
        ms = hbase.epoch_ms
        trades = [self.trade(ms(start) - 1, 1), self.trade(ms(start), 2), self.trade(ms(start), 3),
                  self.trade(ms(end) - 1, 4), self.trade(ms(end), 5)]
        written = hbase.put_rows(table, (hbase.trade_cells(t) for t in reversed(trades)), batch_size=2)
        self.assertEqual(written, 5)
        self.assertEqual(table.batch_sizes, [2])
        # A second load of the same trades replaces them: still five rows.
        hbase.put_rows(table, (hbase.trade_cells(t) for t in trades), batch_size=2)
        self.assertEqual(len(table.rows), 5)

        rows = list(hbase.scan_trades(table, "BTCUSDT", start, end))
        self.assertEqual([r[2] for r in rows], [2, 3, 4])
        self.assertEqual(rows[0], ("binance:BTCUSDT:2", "BTCUSDT", 2, "100.5", "0.01", start))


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
        connection, opened = FakeConnection(), []

        def connect_to(_):
            opened.append(True)
            return connection

        rows = [(f"BTCUSDT#{i:013d}#000000000001".encode(), {b"t:price": b"1"}) for i in range(5)]
        self.assertEqual(hbase.write(None, hbase.TRADES_TABLE, iter(rows), 2, connect_to), 5)
        self.assertEqual(len(opened), 3)  # 2 + 2 + 1
        self.assertEqual(len(connection.table(hbase.TRADES_TABLE).rows), 5)


if __name__ == "__main__":
    unittest.main()
