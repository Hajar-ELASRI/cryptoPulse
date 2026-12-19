"""Report which monthly Binance archives are in HDFS, as JSON."""

import argparse
import json
import os
from pathlib import Path

from scripts import hdfs
from scripts.historical_loader import configured_months


def archive_state(client, base: str, directory: Path, symbol: str, month: str) -> dict:
    """State of one month. `complete` means the archive and its CSV are both in HDFS.

    The loader gives a file its final name only after checking its length, so present means whole.
    """
    name = f"{symbol}-trades-{month}.zip"
    local, partial = directory / name, directory / f"{name}.part"
    archive = client.status(hdfs.archive_path(base, symbol, month))
    csv = client.status(hdfs.csv_path(base, symbol, month))
    entry = {"archive": name, "symbol": symbol, "month": month,
             "hdfs_archive_bytes": archive and archive["length"], "hdfs_csv_bytes": csv and csv["length"]}
    if archive and csv:
        entry["status"] = "complete"
    elif archive or csv:
        entry["status"] = "partial_copy"
    elif local.exists():
        entry["status"] = "downloaded"
    elif partial.exists():
        entry["status"] = "partial_download"
        entry["downloaded_bytes"] = partial.stat().st_size
    else:
        entry["status"] = "pending"
    return entry


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--require-complete", action="store_true", help="Exit 1 until every planned archive is in HDFS")
    args = parser.parse_args()
    symbols = [part.strip().upper() for part in os.getenv("HISTORY_SYMBOLS", "BTCUSDT,ETHUSDT").split(",") if part.strip()]
    directory = Path(os.getenv("HISTORY_DIR", "data/history"))
    client, base = hdfs.from_environment()
    entries = [archive_state(client, base, directory, symbol, month)
               for symbol in symbols for month in configured_months()]
    complete = bool(entries) and all(entry["status"] == "complete" for entry in entries)
    print(json.dumps({"all_complete": complete, "archives": entries}, indent=2))
    return 0 if complete or not args.require_complete else 1


if __name__ == "__main__":
    raise SystemExit(main())
