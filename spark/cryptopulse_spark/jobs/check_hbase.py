"""Read-only check of what the Spark jobs wrote to HBase, for a run on the real cluster.

It counts the rows of the 8 tables, checks a sample of each against docs/hbase-only.md
(row keys, section 5 value format), follows alert and news references, and checks the `live`
row of `runs`. With `--run` it also checks one replay: its `runs` row must be `complete`, and
`--save` / `--compare` show that running the replay again writes the same rows.

Runs in the Spark image without Spark:
  docker compose --profile spark run --rm --no-deps spark-trades \
      python3 -m cryptopulse_spark.jobs.check_hbase
  ... check_hbase --run replay-check --save /tmp/first.json      # after the first replay
  ... check_hbase --run replay-check --compare /tmp/first.json   # after the same replay again

Exit code 0 when every check passes, 1 otherwise. Nothing is written to HBase.
"""

import argparse
import json
import re
import sys

from cryptopulse_spark import hbase
from cryptopulse_spark.config import Settings

RUN = r"(?:live|replay-[a-z0-9][a-z0-9_-]*)"
SYM = r"[A-Z0-9]+"
KEY_PATTERNS = {
    hbase.TRADES_TABLE: rf"{SYM}#\d{{13}}#\d{{12}}",
    hbase.INDICATORS_TABLE: rf"{RUN}#{SYM}#\d{{12}}",
    hbase.CANDLES_TABLE: rf"{SYM}#(?:1h#\d{{10}}|1d#\d{{8}})",
    hbase.ALERTS_TABLE: rf"{RUN}#{SYM}#\d{{13}}#[A-Z_]+#\d{{12}}",
    hbase.ARTICLES_TABLE: r".+",
    hbase.NEWS_TABLE: rf"{SYM}#\d{{13}}#.+",
    hbase.RUNS_TABLE: RUN,
    hbase.REJECTED_TABLE: r"[a-z-]+#\d{3}#\d{12}",
}
FAMILIES = {
    hbase.TRADES_TABLE: {"t"}, hbase.INDICATORS_TABLE: {"i"}, hbase.CANDLES_TABLE: {"p", "v", "a"},
    hbase.ALERTS_TABLE: {"a"}, hbase.ARTICLES_TABLE: {"c", "s"}, hbase.NEWS_TABLE: {"n"},
    hbase.RUNS_TABLE: {"r"}, hbase.REJECTED_TABLE: {"e"},
}
# The live jobs must have written these; the others can be empty on a short run.
REQUIRED = (hbase.TRADES_TABLE, hbase.INDICATORS_TABLE, hbase.RUNS_TABLE)
# gold.AlertParams field names (not imported: this check runs without Spark).
THRESHOLDS = ("volume_spike_factor", "lookback_minutes", "warmup_minutes",
              "price_move_pct", "large_trade_quote", "max_gap_minutes")
TIME = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z")
TIME_COLUMN = re.compile(r"(_at|_time|_start|_end)$")
EXPONENT = re.compile(r"-?\d+(\.\d+)?[eE][-+]?\d+")
TRAILING_ZERO = re.compile(r"-?\d+\.\d*0")
KEY_ONLY = b"FirstKeyOnlyFilter() AND KeyOnlyFilter()"


class Report:
    def __init__(self):
        self.failures, self.warnings, self.facts = [], [], {}

    def fail(self, message):
        self.failures.append(message)

    def warn(self, message):
        self.warnings.append(message)


def count_rows(table, prefix: bytes | None = None, cap: int = 1_000_000) -> int:
    count = 0
    for _ in table.scan(row_prefix=prefix, filter=KEY_ONLY, batch_size=5000, limit=cap):
        count += 1
    return count


def check_row(report: Report, name: str, key: bytes, cells: dict) -> None:
    text_key = key.decode()
    if not re.fullmatch(KEY_PATTERNS[name], text_key):
        report.fail(f"{name}: bad row key {text_key!r}")
    for column, value in cells.items():
        family, _, qualifier = column.decode().partition(":")
        where = f"{name} {text_key} {family}:{qualifier}"
        if family not in FAMILIES[name]:
            report.fail(f"{where}: unknown family")
        text = value.decode()
        if qualifier == "raw":  # the rejected message as it came, not ours to format
            continue
        if text in ("None", "null", "NaN"):
            report.fail(f"{where}: {text!r} instead of an empty value")
        elif text and TIME_COLUMN.search(qualifier) and not TIME.fullmatch(text):
            report.fail(f"{where}: time {text!r} is not ISO UTC with milliseconds")
        elif EXPONENT.fullmatch(text) or TRAILING_ZERO.fullmatch(text):
            report.fail(f"{where}: decimal {text!r} has an exponent or a trailing zero")


def check_references(report: Report, connection, alerts: list, news: list) -> None:
    trades, indicators = connection.table(hbase.TRADES_TABLE), connection.table(hbase.INDICATORS_TABLE)
    for key, cells in alerts:
        for column, table in ((b"a:ref_trade", trades), (b"a:ref_indicator", indicators)):
            target = cells.get(column)
            if target and not table.rows([target]):
                report.fail(f"alerts {key.decode()}: {column.decode()} {target.decode()} not found")
    articles = connection.table(hbase.ARTICLES_TABLE)
    for key in news:
        event_id = key.decode().split("#", 2)[2]
        if not articles.rows([event_id.encode()]):
            report.fail(f"news_by_symbol {key.decode()}: article {event_id} not found")


def check_tables(report: Report, connection, sample: int) -> None:
    alerts, news = [], []
    for name in KEY_PATTERNS:
        table = connection.table(name)
        count = count_rows(table)
        report.facts[name] = count
        if count == 0:
            (report.fail if name in REQUIRED else report.warn)(f"{name}: empty")
        # Newest rows first: a reversed scan from the highest possible key.
        rows = list(table.scan(reverse=True, limit=sample))
        for key, cells in rows:
            check_row(report, name, key, cells)
        if name == hbase.ALERTS_TABLE:
            alerts = rows
        elif name == hbase.NEWS_TABLE:
            news = [key for key, _ in rows]
    check_references(report, connection, alerts, news)
    live = dict(connection.table(hbase.RUNS_TABLE).rows([hbase.LIVE_RUN.encode()]))
    cells = live.get(hbase.LIVE_RUN.encode(), {})
    missing = [name for name in THRESHOLDS if not cells.get(f"r:{name}".encode())]
    if missing:
        report.fail(f"runs live: missing thresholds {missing}")


def check_run(report: Report, connection, run: str) -> dict:
    prefix = hbase.run_prefix(run).encode()
    found = dict(connection.table(hbase.RUNS_TABLE).rows([run.encode()])).get(run.encode())
    if not found:
        report.fail(f"runs {run}: no row")
        return {}
    status = hbase.text(found, b"r:status")
    if status != "complete":
        report.fail(f"runs {run}: status {status!r}, expected 'complete'")
    counts = {table: count_rows(connection.table(table), prefix)
              for table in (hbase.INDICATORS_TABLE, hbase.ALERTS_TABLE)}
    if counts[hbase.INDICATORS_TABLE] == 0:
        report.fail(f"{run}: no indicators")
    report.facts[run] = {"status": status, **counts}
    return counts


def compare(report: Report, run: str, counts: dict, path: str) -> None:
    with open(path) as handle:
        before = json.load(handle)
    if before.get("run") != run:
        report.fail(f"{path} is for run {before.get('run')!r}, not {run!r}")
    elif before["counts"] != counts:
        report.fail(f"{run}: rows changed on the second replay, {before['counts']} -> {counts}")


def main(argv=None, connect_to=hbase.connect) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sample", type=int, default=200, help="newest rows checked per table")
    parser.add_argument("--run", type=hbase.check_run, help="a replay run to check, e.g. replay-check")
    parser.add_argument("--save", help="write the run's row counts to this JSON file")
    parser.add_argument("--compare", help="fail unless the run's row counts equal this saved file")
    args = parser.parse_args(argv)
    if (args.save or args.compare) and not args.run:
        parser.error("--save and --compare need --run")

    report = Report()
    with hbase.session(Settings.from_env(), connect_to) as connection:
        check_tables(report, connection, args.sample)
        if args.run:
            counts = check_run(report, connection, args.run)
            if args.save:
                with open(args.save, "w") as handle:
                    json.dump({"run": args.run, "counts": counts}, handle)
            if args.compare:
                compare(report, args.run, counts, args.compare)

    print(json.dumps({"rows": report.facts, "warnings": report.warnings, "failures": report.failures},
                     indent=2))
    print("OK" if not report.failures else f"FAILED ({len(report.failures)})")
    return 1 if report.failures else 0


if __name__ == "__main__":
    sys.exit(main())
