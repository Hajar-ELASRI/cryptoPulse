"""Sum quote volume and count for each sorted daily candle key."""

import sys
from decimal import Decimal, Inexact, localcontext
from itertools import groupby


def plain(total):
    """Plain decimal without a trailing zero (the HBase value format, docs/contracts.md)."""
    text = f"{total:f}"
    return text.rstrip("0").rstrip(".") if "." in text else text


def main():
    rows = (line.rstrip("\n").split("\t") for line in sys.stdin)
    with localcontext() as context:
        # Leave room for large daily totals and fail if addition would lose precision.
        context.prec = 50
        context.traps[Inexact] = True
        for key, trades in groupby(rows, key=lambda row: row[0]):
            quote_total = Decimal(0)
            trade_count = 0
            for _, quote, count in trades:
                quote_total += Decimal(quote)
                trade_count += int(count)
            print(f"{key}\t{plain(quote_total)}\t{trade_count}")


if __name__ == "__main__":
    main()
