"""Emit the quote volume and trade count for each Binance trade's UTC day."""

import csv
import os
import re
import sys
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import PurePosixPath


def main():
    # Hadoop Streaming exposes mapreduce.map.input.file to each mapper.
    source = os.environ.get("mapreduce_map_input_file", "")
    partition = PurePosixPath(source).parent.name
    match = re.fullmatch(r"symbol=([A-Z0-9]+)", partition)
    if match is None:
        sys.exit(f"Expected a Binance CSV under symbol=SYM, got {source!r}")
    symbol = match.group(1)

    reader = csv.reader(sys.stdin, strict=True)
    try:
        for row in reader:
            if not row or row[0].lstrip("\ufeff").lower() in ("id", "trade id", "tradeid"):
                continue
            if len(row) < 7 or not row[0].lstrip("\ufeff").isdigit():
                raise ValueError("Expected a 7-column Binance trade with a numeric ID")

            quote = Decimal(row[3])
            if not quote.is_finite() or quote <= 0:
                raise ValueError("Quote volume must be finite and positive")

            timestamp = int(row[4])
            # Binance Spot archives switched from milliseconds to microseconds in 2025.
            if timestamp >= 100_000_000_000_000:
                timestamp //= 1_000_000
            else:
                timestamp //= 1_000
            day = datetime.fromtimestamp(timestamp, timezone.utc).strftime("%Y%m%d")
            print(f"{symbol}#1d#{day}\t{quote:f}\t1")
    except (csv.Error, InvalidOperation, ValueError, OverflowError, OSError) as error:
        sys.exit(f"{source}, mapper input line {reader.line_num}: {error}")


if __name__ == "__main__":
    main()
