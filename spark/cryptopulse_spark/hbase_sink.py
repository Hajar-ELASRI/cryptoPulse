"""Idempotent HBase writes for the live jobs and replay (docs/hbase-only.md sections 3 to 5).

Micro-batches are collected on the driver (they are bounded by maxOffsetsPerTrigger) and put
under row keys built only from the data, so a retried batch writes the same rows again.

HBase does not check references between tables, so the target of a reference is always written
first: `trades` before large-trade `alerts`, `indicators` before window `alerts`, `articles`
before `news_by_symbol`. If a job stops in between, the retried batch writes the same keys.

Every function takes `connect_to`, so the tests can pass an in-memory HBase.
"""

import logging
from dataclasses import asdict
from datetime import datetime
from decimal import Decimal

from cryptopulse_spark import hbase
from cryptopulse_spark.hbase import (ALERTS_TABLE, ARTICLES_TABLE, INDICATORS_TABLE, NEWS_TABLE, REJECTED_TABLE,
                                     RUNS_TABLE, SEP, TRADES_TABLE)

LOG = logging.getLogger(__name__)

WINDOW_ALERTS = ("VOLUME_SPIKE", "PRICE_MOVE")
INDICATOR_COLUMNS = ("trade_count", "base_volume", "quote_volume", "min_price", "max_price", "avg_price",
                     "open_price", "close_price", "change_pct", "prev_window_start")
CONTEXT_SCHEMA = "symbol string, window_start timestamp, close_price decimal(18,8), quote_volume decimal(38,16)"


def _put(settings, table: str, rows, connect_to) -> int:
    return hbase.write(settings, table, rows, settings.hbase_batch_size, connect_to)


# ---- Silver ---------------------------------------------------------------------------

def write_silver_batch(settings, valid_df, rejected_df, connect_to=hbase.connect) -> tuple[int, int]:
    """Valid trades to `trades`, rejected messages to `rejected`."""
    valid = _put(settings, TRADES_TABLE, (hbase.live_trade_cells(r.asDict()) for r in valid_df.collect()),
                 connect_to)
    rejected = _put(settings, REJECTED_TABLE, (hbase.rejected_cells(r.asDict()) for r in rejected_df.collect()),
                    connect_to)
    return valid, rejected


# ---- Gold -----------------------------------------------------------------------------

def indicator_cells(row: dict, run: str, now: datetime) -> tuple[bytes, dict]:
    key = hbase.indicator_row_key(run, row["symbol"], row["window_start"])
    values = {name: row.get(name) for name in INDICATOR_COLUMNS}
    values["updated_at"] = now
    return key.encode(), hbase.cells("i", values)


def alert_cells(row: dict, run: str, now: datetime) -> tuple[bytes, dict]:
    """One `alerts` row. A large-trade alert points to its trade (`ref_trade`), a window alert to
    its minute (`ref_indicator`); a large-trade alert has no indicator on purpose, it is raised
    before its minute is finished."""
    symbol, trade_id = row["symbol"], row.get("trade_id")
    key = hbase.alert_row_key(run, symbol, row["event_time"], row["type"], trade_id)
    ref_trade = (hbase.trade_row_key(symbol, hbase.epoch_ms(row["event_time"]), trade_id)
                 if trade_id is not None else None)
    ref_indicator = (hbase.indicator_row_key(run, symbol, row["window_start"])
                     if row["type"] in WINDOW_ALERTS else None)
    return key.encode(), hbase.cells("a", {
        "type": row["type"],
        "severity": row["severity"],
        "event_time": row["event_time"],
        "window_start": row["window_start"],
        "observed_value": row["observed_value"],
        "threshold": row["threshold"],
        "baseline": row.get("baseline"),
        "unit": row["unit"],
        "reason": row["reason"],
        "ref_event_id": row.get("ref_event_id"),
        "ref_trade": ref_trade,
        "ref_indicator": ref_indicator,
        "created_at": now,
    })


def write_alerts(settings, rows, run: str, now: datetime, connect_to=hbase.connect) -> int:
    return _put(settings, ALERTS_TABLE, (alert_cells(r, run, now) for r in rows), connect_to)


def write_large_trade_alerts(settings, alerts_df, run: str, now: datetime, connect_to=hbase.connect) -> int:
    """Call after the trades themselves are in `trades` (live) or already there (replay)."""
    return write_alerts(settings, (r.asDict() for r in alerts_df.collect()), run, now, connect_to)


def context_rows(settings, run: str, first_starts: dict, lookback: int, connect_to=hbase.connect) -> list[tuple]:
    """Up to `lookback` stored minutes before each symbol's first new minute, newest first.

    A reversed scan includes its start row, so the start row itself is skipped: a retried batch
    must not read its own result as context.
    """
    rows = []
    with hbase.session(settings, connect_to) as connection:
        table = connection.table(INDICATORS_TABLE)
        for symbol, start in first_starts.items():
            first_key = hbase.indicator_row_key(run, symbol, start).encode()
            stop = f"{hbase.run_prefix(run)}{symbol}{SEP}".encode()
            found = 0
            for key, data in table.scan(row_start=first_key, row_stop=stop, reverse=True, limit=lookback + 1,
                                        columns=[b"i:close_price", b"i:quote_volume"]):
                if key >= first_key or found >= lookback:
                    continue
                _, _, window_start = hbase.parse_indicator_row_key(key)
                rows.append((symbol, window_start, Decimal(data[b"i:close_price"].decode()),
                             Decimal(data[b"i:quote_volume"].decode())))
                found += 1
    return rows


def process_windows(spark, settings, windows, run: str, params, now: datetime,
                    connect_to=hbase.connect) -> tuple[int, int]:
    """Add change and baseline to new windows, then write `indicators`, then window `alerts`.

    Used by the live stream (finalised windows) and by replay (one chunk at a time), so both apply
    the same rules. Prior windows come from `indicators` of the same run.
    """
    from pyspark.sql import functions as F
    from cryptopulse_spark import gold

    firsts = {r.symbol: r.first for r in windows.groupBy("symbol").agg(F.min("window_start").alias("first")).collect()}
    if not firsts:
        return 0, 0
    history = spark.createDataFrame(
        context_rows(settings, run, firsts, params.lookback_minutes, connect_to), CONTEXT_SCHEMA)
    columns = {f.name: f.dataType for f in windows.schema.fields}
    history = history.select(*[F.col(c).cast(columns[c]) for c in history.columns]).withColumn("is_new", F.lit(False))
    combined = history.unionByName(windows.withColumn("is_new", F.lit(True)), allowMissingColumns=True)
    context = gold.add_context(combined, params).filter("is_new").cache()
    try:
        indicators = _put(settings, INDICATORS_TABLE,
                          (indicator_cells(r.asDict(), run, now) for r in context.collect()), connect_to)
        alerts = write_alerts(settings, (r.asDict() for r in gold.window_alerts(context, params).collect()),
                              run, now, connect_to)
    finally:
        context.unpersist()
    return indicators, alerts


# ---- runs -----------------------------------------------------------------------------

def threshold_values(params) -> dict:
    """The six alert thresholds, as `runs` columns (`AlertParams` field names)."""
    return asdict(params)


def write_live_run(settings, params, connect_to=hbase.connect) -> None:
    """The `live` row of `runs` holds only the thresholds the live jobs use."""
    _put(settings, RUNS_TABLE, [(hbase.LIVE_RUN.encode(), hbase.cells("r", threshold_values(params)))], connect_to)


def write_run(settings, run: str, values: dict, connect_to=hbase.connect) -> None:
    _put(settings, RUNS_TABLE, [(hbase.check_run(run).encode(), hbase.cells("r", values))], connect_to)


def clear_run(settings, run: str, connect_to=hbase.connect) -> dict:
    """Delete the old `indicators` and `alerts` rows of one run (by its prefix, `#` included)."""
    removed = {}
    for table in (ALERTS_TABLE, INDICATORS_TABLE):
        keys = hbase.prefix_keys(settings, table, hbase.run_prefix(run), connect_to)
        removed[table] = hbase.delete_rows(settings, table, keys, settings.hbase_batch_size, connect_to)
    return removed


# ---- Editorial ------------------------------------------------------------------------

CONTENT_TOPICS = ("crypto-news", "crypto-social")
SENTIMENT_TOPIC = "crypto-sentiment"


def _list(values) -> list[str]:
    return [v for v in (values or []) if v and "," not in v and SEP not in v]


def content_cells(row: dict, topic: str, fields: dict, event_time: datetime) -> tuple[bytes, dict]:
    """`c:` cells of a news or social message. Every field of its topic is written, empty when null."""
    values = {name: row.get(name) for name in fields}
    values.update(topic=topic, event_time=event_time, stored_at=row["stored_at"])
    return row["event_id"].encode(), hbase.cells("c", values)


def sentiment_cells(row: dict, event_time: datetime, article_known: bool) -> tuple[bytes, dict]:
    """`s:` cells of a sentiment message, on the row of its article. When the article itself is not
    stored yet, also its `c:event_time`, `c:topic` and `c:source`, so the index has a time."""
    values = hbase.cells("s", {
        "event_id": row["event_id"],
        "symbols": _list(row.get("symbols")),
        "trade_symbols": [s for s in _list(row.get("trade_symbols")) if hbase.valid_symbol(s)],
        "label": row["label"],
        "score": row["score"],
        "model": row.get("model"),
        "processed_at": row.get("processed_at"),
        "stored_at": row["stored_at"],
    })
    if not article_known:
        values.update(hbase.cells("c", {"event_time": event_time, "topic": row.get("source_topic"),
                                        "source": row.get("source")}))
    return row["source_event_id"].encode(), values


def news_keys(symbols: list[str], event_time: datetime, event_id: str) -> list[bytes]:
    ms = hbase.epoch_ms(event_time)
    return [hbase.news_row_key(s, ms, event_id).encode() for s in [*symbols, hbase.ALL_SYMBOLS]]


def latest_sentiment(rows: list[dict]) -> list[dict]:
    """One sentiment per article: the latest processed one."""
    latest = {}
    for row in rows:
        known = latest.get(row["source_event_id"])
        if known is None or (row.get("processed_at") or datetime.min) >= (known.get("processed_at") or datetime.min):
            latest[row["source_event_id"]] = row
    return list(latest.values())


def write_editorial_batch(settings, batch, connect_to=hbase.connect) -> dict:
    """The index rows of symbols an article no longer has are deleted first, then `articles`
    (content and sentiment), then `news_by_symbol`. Rejected messages go to `rejected`.

    The deletes come first because the stale symbols are found by comparing with the stored
    `s:trade_symbols`: once `articles` holds the new list, a retried batch could not find them.
    Nothing points to an index row, so deleting it early is safe.

    The first time saved for an article wins (docs/hbase-only.md section 5, rule 6): RSS can give
    the same article a new time after a restart, which would otherwise add a second index row.
    """
    from cryptopulse_spark import editorial

    content = {t: [r.asDict() for r in editorial.typed(batch, t).collect()] for t in CONTENT_TOPICS}
    sentiment = latest_sentiment([r.asDict() for r in editorial.typed(batch, SENTIMENT_TOPIC).collect()])
    rejected = [r.asDict() for r in editorial.rejected(batch).collect()]

    ids = sorted({r["event_id"] for rows in content.values() for r in rows} | {r["source_event_id"] for r in sentiment})
    stored = hbase.get_rows(settings, ARTICLES_TABLE, [i.encode() for i in ids],
                            [b"c:event_time", b"s:trade_symbols"], connect_to)
    times = {key.decode(): hbase.parse_time_text(cells.get(b"c:event_time"))
             for key, cells in stored.items() if cells.get(b"c:event_time")}
    known = set(times)
    for rows in content.values():
        for row in rows:
            times.setdefault(row["event_id"], row["event_time"])
            known.add(row["event_id"])
    for row in sentiment:
        times.setdefault(row["source_event_id"], row["event_time"])

    index, stale = [], []
    for row in sentiment:
        event_id, moment = row["source_event_id"], times[row["source_event_id"]]
        symbols = [s for s in _list(row.get("trade_symbols")) if hbase.valid_symbol(s)]
        try:
            keys = news_keys(symbols, moment, event_id)
        except ValueError as error:
            LOG.warning("article %s not indexed: %s", event_id, error)
            continue
        cells = hbase.cells("n", {"label": row["label"], "score": row["score"]})
        index += [(key, cells) for key in keys]
        before = hbase.text(stored.get(event_id.encode(), {}), b"s:trade_symbols")
        dropped = set(before.split(",") if before else []) - set(symbols)
        stale += news_keys(sorted(s for s in dropped if hbase.valid_symbol(s)), moment, event_id)[:-1]
    counts = {"news_by_symbol_removed": hbase.delete_rows(settings, NEWS_TABLE, stale, settings.hbase_batch_size,
                                                          connect_to)}

    articles = [content_cells(r, topic, editorial.TOPICS[topic][0], times[r["event_id"]])
                for topic, rows in content.items() for r in rows]
    articles += [sentiment_cells(r, times[r["source_event_id"]], r["source_event_id"] in known) for r in sentiment]
    counts["articles"] = _put(settings, ARTICLES_TABLE, articles, connect_to)
    counts["news_by_symbol"] = _put(settings, NEWS_TABLE, index, connect_to)
    counts["rejected"] = _put(settings, REJECTED_TABLE, (hbase.rejected_cells(r) for r in rejected), connect_to)
    return counts
