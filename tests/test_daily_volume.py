import os
import subprocess
import sys
import unittest
from pathlib import Path


WORKERS = Path(__file__).resolve().parents[1] / "batch" / "mapreduce"


class DailyVolumeTests(unittest.TestCase):
    def run_worker(self, script, data, source="", *, check=True):
        return subprocess.run(
            [sys.executable, str(WORKERS / script)],
            input=data,
            text=True,
            capture_output=True,
            env={**os.environ, "mapreduce_map_input_file": source},
            check=check,
        )

    def test_aggregates_quote_volume_by_symbol_and_utc_day(self):
        header = "id,price,qty,quoteQty,time,isBuyerMaker,isBestMatch\n"
        btc_first_chunk = (
            header
            + "1,10.00,0.2,2.00,1735689599999,false,true\n"
            + "2,10.00,0.01,0.10,1735689600000000,false,true\n"
        )
        btc_second_chunk = "3,10.00,0.02,0.20,1735775999999999,true,true\n"
        eth_csv = "4,10.00,0.05,0.50,1735689600000000,false,true\n"
        root = "hdfs://namenode:8020/cryptopulse/history/csv"
        btc_path = f"{root}/symbol=BTCUSDT/BTCUSDT-trades-2025-01.csv.gz"
        eth_path = f"{root}/symbol=ETHUSDT/ETHUSDT-trades-2025-01.csv.gz"
        chunks = [
            self.run_worker("mapper.py", btc_first_chunk, btc_path).stdout,
            self.run_worker("mapper.py", btc_second_chunk, btc_path).stdout,
            self.run_worker("mapper.py", eth_csv, eth_path).stdout,
        ]
        combined = [self.run_worker("reducer.py", chunk).stdout for chunk in chunks]
        shuffled = "\n".join(sorted("".join(combined).splitlines())) + "\n"
        result = self.run_worker("reducer.py", shuffled)
        self.assertEqual(
            result.stdout,
            "BTCUSDT#1d#20241231\t2.00\t1\n"
            "BTCUSDT#1d#20250101\t0.30\t2\n"
            "ETHUSDT#1d#20250101\t0.50\t1\n",
        )

    def test_rejects_invalid_volume_instead_of_importing_a_partial_total(self):
        result = self.run_worker(
            "mapper.py", "1,10,1,NaN,1735689600000000,false,true\n",
            "/history/csv/symbol=BTCUSDT/archive.csv.gz", check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")
        self.assertIn("Quote volume must be finite and positive", result.stderr)

    def test_requires_a_symbol_partition(self):
        result = self.run_worker("mapper.py", "", "/history/archive.csv.gz", check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("symbol=SYM", result.stderr)


if __name__ == "__main__":
    unittest.main()
