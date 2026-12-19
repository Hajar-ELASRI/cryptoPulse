"""The cluster check (`jobs/check_hbase.py`) on rows built by the real writers (in-memory HBase)."""

import contextlib
import io
import json
import os
import tempfile
import unittest
from datetime import datetime, timedelta
from decimal import Decimal

from cryptopulse_spark import gold, hbase, hbase_sink
from cryptopulse_spark.jobs import check_hbase
from tests.spark.fake_hbase import FakeConnection

T0 = datetime(2026, 10, 16, 9)


def fill(connection: FakeConnection) -> None:
    put = lambda name, rows: hbase.put_rows(connection.table(name), rows, 100)
    put(hbase.TRADES_TABLE, [hbase.live_trade_cells({
        "event_id": "binance:BTCUSDT:7", "source": "binance", "symbol": "BTCUSDT", "trade_id": 7,
        "event_time": T0 + timedelta(seconds=5, milliseconds=1), "price": Decimal("68000.10"),
        "quantity": Decimal("2"), "quote_volume": Decimal("136000.20"), "is_buyer_maker": False,
        "ingested_at": T0, "processed_at": None})])
    put(hbase.INDICATORS_TABLE, [hbase_sink.indicator_cells({
        "symbol": "BTCUSDT", "window_start": T0, "trade_count": 1, "base_volume": Decimal("2"),
        "quote_volume": Decimal("136000.2"), "min_price": Decimal("68000.1"), "max_price": Decimal("68000.1"),
        "avg_price": Decimal("68000.1"), "open_price": Decimal("68000.1"), "close_price": Decimal("68000.1"),
        "change_pct": None, "prev_window_start": None}, run, T0) for run in ("live", "replay-check")])
    put(hbase.ALERTS_TABLE, [hbase_sink.alert_cells({
        "type": "LARGE_TRADE", "severity": "warning", "symbol": "BTCUSDT",
        "event_time": T0 + timedelta(seconds=5, milliseconds=1), "window_start": T0,
        "observed_value": 136000.2, "threshold": 100000.0, "baseline": None, "unit": "USDT",
        "reason": "r", "ref_event_id": "binance:BTCUSDT:7", "trade_id": 7}, "live", T0)])
    put(hbase.RUNS_TABLE, [(b"live", hbase.cells("r", hbase_sink.threshold_values(gold.AlertParams()))),
                           (b"replay-check", hbase.cells("r", {"status": "complete"}))])


def run(connection, *argv) -> tuple[int, dict]:
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        code = check_hbase.main(list(argv), connect_to=connection.connect)
    return code, json.loads(out.getvalue().rsplit("\n", 2)[0])


class CheckHBaseTests(unittest.TestCase):
    def setUp(self):
        self.connection = FakeConnection()
        fill(self.connection)

    def test_rows_from_the_writers_pass(self):
        code, report = run(self.connection)
        self.assertEqual(report["failures"], [])
        self.assertEqual(code, 0)
        self.assertEqual(report["rows"]["indicators"], 2)
        self.assertIn("candles: empty", report["warnings"])  # optional on a short run

    def test_empty_required_table_fails(self):
        self.connection.data(hbase.TRADES_TABLE).clear()
        code, report = run(self.connection)
        self.assertEqual(code, 1)
        self.assertIn("trades: empty", report["failures"])

    def test_bad_values_and_broken_reference_fail(self):
        row = next(iter(self.connection.data(hbase.INDICATORS_TABLE).values()))
        row[b"i:change_pct"] = b"None"
        row[b"i:avg_price"] = b"6.8E+4"
        row[b"i:updated_at"] = b"2026-10-16 09:00:00"
        self.connection.data(hbase.TRADES_TABLE).clear()
        self.connection.data(hbase.TRADES_TABLE)[b"BTCUSDT#1#2"] = {b"t:price": b"1.50"}
        code, report = run(self.connection)
        text = "\n".join(report["failures"])
        for expected in ("'None' instead of an empty value", "'6.8E+4' has an exponent",
                         "not ISO UTC", "bad row key 'BTCUSDT#1#2'", "'1.50' has an exponent or a trailing zero",
                         "a:ref_trade BTCUSDT#1792141205001#000000000007 not found"):
            self.assertIn(expected, text)
        self.assertEqual(code, 1)

    def test_live_row_needs_every_threshold(self):
        del self.connection.data(hbase.RUNS_TABLE)[b"live"][b"r:warmup_minutes"]
        _, report = run(self.connection)
        self.assertIn("runs live: missing thresholds ['warmup_minutes']", report["failures"])

    def test_replay_run_saved_then_compared(self):
        with tempfile.TemporaryDirectory() as folder:
            saved = os.path.join(folder, "first.json")
            code, report = run(self.connection, "--run", "replay-check", "--save", saved)
            self.assertEqual((code, report["rows"]["replay-check"]),
                             (0, {"status": "complete", "indicators": 1, "alerts": 0}))
            self.assertEqual(run(self.connection, "--run", "replay-check", "--compare", saved)[0], 0)

            # A second replay that adds a row is not idempotent.
            self.connection.data(hbase.INDICATORS_TABLE)[b"replay-check#BTCUSDT#202610160901"] = {}
            code, report = run(self.connection, "--run", "replay-check", "--compare", saved)
            self.assertEqual(code, 1)
            self.assertIn("rows changed on the second replay", report["failures"][0])

    def test_unfinished_replay_fails(self):
        self.connection.data(hbase.RUNS_TABLE)[b"replay-check"][b"r:status"] = b"running"
        _, report = run(self.connection, "--run", "replay-check")
        self.assertIn("runs replay-check: status 'running', expected 'complete'", report["failures"])


if __name__ == "__main__":
    unittest.main()
