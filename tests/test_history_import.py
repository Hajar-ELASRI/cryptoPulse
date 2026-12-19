"""History loader and status report against an in-memory HDFS: download, copy, rerun."""

import io
import json
import os
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts import hdfs, historical_loader, history_status
from tests.test_hdfs import FakeWebHdfs, make_archive

MONTHS = ("2026-07", "2026-08")


class FakeHdfs(FakeWebHdfs):
    ready = True

    def status(self, path):
        if path == "/cryptopulse/history":
            return {"type": "DIRECTORY", "length": 0} if self.ready else None
        return super().status(path)


class HistoryTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.client = FakeHdfs()
        environment = {"HISTORY_DIR": temporary.name, "HISTORY_SYMBOLS": "BTCUSDT",
                       "HISTORY_PERIODS": ",".join(MONTHS), "HISTORY_MIN_FREE_GB": "0"}
        for patcher in (patch.dict(os.environ, environment),
                        patch.object(hdfs, "from_environment", return_value=(self.client, "/cryptopulse"))):
            patcher.start()
            self.addCleanup(patcher.stop)

    def download(self, *months):
        for month in months:
            make_archive(self.directory, f"BTCUSDT-trades-{month}.zip")

    def report(self, *arguments):
        output = io.StringIO()
        with patch("sys.argv", ["history_status", *arguments]), redirect_stdout(output):
            code = history_status.main()
        return code, json.loads(output.getvalue())

    def test_loader_fills_hdfs_and_a_rerun_writes_nothing(self):
        self.download(*MONTHS)  # A valid local ZIP is used as is: no network here.
        historical_loader.run()
        self.assertEqual(set(self.client.files), {
            path("/cryptopulse", "BTCUSDT", month) for path in (hdfs.archive_path, hdfs.csv_path) for month in MONTHS})
        writes = len(self.client.writes)
        historical_loader.run()
        self.assertEqual(len(self.client.writes), writes)
        code, report = self.report("--require-complete")
        self.assertEqual((code, report["all_complete"]), (0, True))

    def test_loader_stops_when_hadoop_init_has_not_run(self):
        self.client.ready = False
        with self.assertRaisesRegex(RuntimeError, "hadoop-init"):
            historical_loader.run()
        self.assertEqual(self.client.writes, [])

    def test_status_tells_each_stage_apart(self):
        def states():
            return [entry["status"] for entry in self.report()[1]["archives"]]

        self.assertEqual(states(), ["pending", "pending"])
        (self.directory / "BTCUSDT-trades-2026-07.zip.part").write_bytes(b"abc")
        self.download("2026-08")
        self.assertEqual(states(), ["partial_download", "downloaded"])
        self.client.files[hdfs.archive_path("/cryptopulse", "BTCUSDT", "2026-08")] = b"zip"
        self.assertEqual(states(), ["partial_download", "partial_copy"])
        self.assertEqual(self.report("--require-complete")[0], 1)
        self.assertEqual(self.report()[0], 0)


if __name__ == "__main__":
    unittest.main()
