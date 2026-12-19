"""HBase tables, row keys, cell encoding and Thrift access (docs/hbase-only.md sections 3 to 5).

Row keys (`SYM` is a symbol such as `BTCUSDT`, `run` is `live` or `replay-<name>`, `ms` is epoch
milliseconds on 13 digits, ids are padded so byte order equals number order):

- `trades`          `SYM#ms#trade_id(12)`
- `indicators`      `run#SYM#yyyyMMddHHmm`
- `candles`         `SYM#1h#yyyyMMddHH`, `SYM#1d#yyyyMMdd`
- `alerts`          `run#SYM#ms#TYPE#trade_id(12)`, `ms` = `event_time`, window alerts use trade id 0
- `articles`        `event_id`
- `news_by_symbol`  `SYM#ms#event_id` and `ALL#ms#event_id`
- `runs`            `run`
- `rejected`        `topic#partition(3)#offset(12)`

Values are UTF-8 text (`encode`): decimals and floats without exponent or trailing zeros, times as
ISO UTC with milliseconds, booleans `true`/`false`, lists joined with commas, and an empty value
for null. A Put only replaces the cells it contains, so optional columns are always written, empty
when there is nothing.

Writes go through `write`, which takes any iterable of `(row_key, cells)`: the jobs feed it from
the driver, so the Spark executors need no HBase library. The Thrift client (`happybase`) is
imported only by `connect`, so keys and cells can be tested without it.

The HBase Thrift server drops a connection after 60 s without a request
(`hbase.thrift.server.socket.read.timeout`). `write` therefore opens a fresh connection for each
batch it sends, and reads use `session` per read.
"""

import re
from contextlib import contextmanager
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Iterable, Iterator

TRADES_TABLE = "trades"
INDICATORS_TABLE = "indicators"
CANDLES_TABLE = "candles"
ALERTS_TABLE = "alerts"
ARTICLES_TABLE = "articles"
NEWS_TABLE = "news_by_symbol"
RUNS_TABLE = "runs"
REJECTED_TABLE = "rejected"

LIVE_RUN = "live"
ALL_SYMBOLS = "ALL"
SYNTHETIC_SOURCE = "demo-burst"
INTERVALS = {"1h": "%Y%m%d%H", "1d": "%Y%m%d"}
MINUTE_FORMAT = "%Y%m%d%H%M"
SEP = "#"
EPOCH = datetime(1970, 1, 1)
MAX_TRADE_ID = 10**12 - 1
MAX_EPOCH_MS = 10**13 - 1
MAX_PARTITION = 999
MAX_OFFSET = 10**12 - 1
RUN_PATTERN = re.compile(r"live|replay-[a-z0-9][a-z0-9_-]*")


# ---- encoding --------------------------------------------------------------------------

def decimal_text(value) -> str:
    """Canonical text of a number: `67000.10000000` -> `67000.1`, `1E+2` -> `100`, `1.5e-07` -> `0.00000015`."""
    number = value if isinstance(value, Decimal) else Decimal(repr(value) if isinstance(value, float) else str(value))
    if not number.is_finite():
        raise ValueError(f"Not a finite number: {value!r}")
    text_value = format(number.normalize(), "f")
    return "0" if text_value in ("0", "-0") else text_value


def time_text(moment: datetime) -> str:
    """`2026-07-01T00:00:06.739Z` for a naive UTC datetime (the Spark session runs in UTC)."""
    if moment.tzinfo is not None:
        raise ValueError("Use naive UTC datetimes")
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"


def parse_time_text(value) -> datetime | None:
    """Inverse of `time_text`; empty or missing gives None."""
    raw = value.decode() if isinstance(value, bytes) else value
    if not raw:
        return None
    return datetime.strptime(raw, "%Y-%m-%dT%H:%M:%S.%fZ")


def encode(value) -> bytes:
    """Cell value as agreed in docs/hbase-only.md section 5. None becomes an empty value."""
    if value is None:
        return b""
    if isinstance(value, bool):
        return b"true" if value else b"false"
    if isinstance(value, (Decimal, float)):
        return decimal_text(value).encode()
    if isinstance(value, datetime):
        return time_text(value).encode()
    if isinstance(value, (list, tuple)):
        if any(SEP in str(v) or "," in str(v) for v in value):
            raise ValueError(f"List items cannot contain ',' or '#': {value!r}")
        return ",".join(str(v) for v in value).encode()
    return str(value).encode()


def text(cells_read: dict, column: bytes) -> str | None:
    """Read a cell back: empty or missing is None."""
    value = cells_read.get(column)
    return value.decode() if value else None


def epoch_ms(moment: datetime) -> int:
    """Milliseconds since 1970 for a naive UTC datetime."""
    if moment.tzinfo is not None:
        raise ValueError("Use naive UTC datetimes")
    return (moment - EPOCH) // timedelta(milliseconds=1)


def from_epoch_ms(value: int) -> datetime:
    return EPOCH + timedelta(milliseconds=value)


# ---- row keys --------------------------------------------------------------------------

def _symbol(symbol: str) -> str:
    if not symbol or not isinstance(symbol, str) or SEP in symbol or symbol != symbol.upper() \
            or not symbol.isascii():
        raise ValueError(f"Invalid symbol for a row key: {symbol!r}")
    return symbol


def valid_symbol(symbol) -> bool:
    """Usable as the `SYM` part of a key (and not the reserved `ALL`)."""
    try:
        _symbol(symbol)
    except ValueError:
        return False
    return symbol != ALL_SYMBOLS


def check_run(run: str) -> str:
    """`live` or `replay-<name>` with lower-case letters, digits, `-` and `_` only."""
    if not isinstance(run, str) or not RUN_PATTERN.fullmatch(run):
        raise ValueError(f"Invalid run name {run!r}: use 'live' or 'replay-' + lower-case letters, digits, '-' or '_'")
    return run


def _ms(value: int) -> str:
    if not 0 <= value <= MAX_EPOCH_MS:
        raise ValueError(f"time out of range for 13 digits: {value}")
    return f"{value:013d}"


def _trade_id(value: int) -> str:
    if not 0 <= value <= MAX_TRADE_ID:
        raise ValueError(f"trade_id out of range for 12 digits: {value}")
    return f"{value:012d}"


def trade_row_key(symbol: str, event_ms: int, trade_id: int) -> str:
    return SEP.join((_symbol(symbol), _ms(event_ms), _trade_id(trade_id)))


def parse_trade_row_key(key) -> tuple[str, int, int]:
    """`BTCUSDT#1782864006739#000123456789` -> (`BTCUSDT`, 1782864006739, 123456789)."""
    text_key = key.decode() if isinstance(key, bytes) else key
    symbol, millis, trade_id = text_key.split(SEP)
    return symbol, int(millis), int(trade_id)


def trade_scan_range(symbol: str, start: datetime, end: datetime) -> tuple[str, str]:
    """Row keys for a scan of trades with `start <= event_time < end` (stop key is exclusive)."""
    return (SEP.join((_symbol(symbol), _ms(epoch_ms(start)))),
            SEP.join((_symbol(symbol), _ms(epoch_ms(end)))))


def indicator_row_key(run: str, symbol: str, window_start: datetime) -> str:
    return SEP.join((check_run(run), _symbol(symbol), window_start.strftime(MINUTE_FORMAT)))


def parse_indicator_row_key(key) -> tuple[str, str, datetime]:
    run, symbol, minute = (key.decode() if isinstance(key, bytes) else key).split(SEP)
    return run, symbol, datetime.strptime(minute, MINUTE_FORMAT)


def alert_row_key(run: str, symbol: str, event_time: datetime, alert_type: str, trade_id: int | None) -> str:
    if not alert_type or SEP in alert_type:
        raise ValueError(f"Invalid alert type: {alert_type!r}")
    return SEP.join((check_run(run), _symbol(symbol), _ms(epoch_ms(event_time)), alert_type,
                     _trade_id(trade_id or 0)))


def alert_scan_range(run: str, symbol: str, start: datetime, end: datetime) -> tuple[str, str]:
    """Alerts with `start <= event_time < end`."""
    prefix = SEP.join((check_run(run), _symbol(symbol)))
    return f"{prefix}{SEP}{_ms(epoch_ms(start))}", f"{prefix}{SEP}{_ms(epoch_ms(end))}"


def news_row_key(symbol: str, event_ms: int, event_id: str) -> str:
    if not event_id:
        raise ValueError("news_by_symbol needs an event_id")
    return SEP.join((_symbol(symbol), _ms(event_ms), event_id))


def rejected_row_key(topic: str, partition: int, offset: int) -> str:
    if not topic or SEP in topic:
        raise ValueError(f"Invalid topic: {topic!r}")
    if not 0 <= partition <= MAX_PARTITION or not 0 <= offset <= MAX_OFFSET:
        raise ValueError(f"Kafka position out of range for the key: {partition}/{offset}")
    return f"{topic}{SEP}{partition:03d}{SEP}{offset:012d}"


def run_prefix(run: str) -> str:
    """Prefix of one run's rows, with the `#`: otherwise `replay-btc` also matches `replay-btc-2`."""
    return check_run(run) + SEP


def candle_row_key(symbol: str, interval: str, period_start: datetime) -> str:
    if interval not in INTERVALS:
        raise ValueError(f"Unknown interval {interval!r}; expected one of {sorted(INTERVALS)}")
    return SEP.join((_symbol(symbol), interval, period_start.strftime(INTERVALS[interval])))


def candle_scan_range(symbol: str, interval: str, start: datetime, end: datetime) -> tuple[str, str]:
    return candle_row_key(symbol, interval, start), candle_row_key(symbol, interval, end)


def cells(family: str, values: dict) -> dict:
    """`{"price": Decimal("1.50")}` -> `{b"t:price": b"1.5"}`."""
    return {f"{family}:{name}".encode(): encode(value) for name, value in values.items()}


# ---- trades and rejected messages -------------------------------------------------------

def trade_cells(row: dict) -> tuple[bytes, dict]:
    """`trades` row from a typed archive trade (see `history.history_trades`).

    `ingested_at` and `processed_at` are left out: they belong to the live copy, and the archive
    copy of the same trade lands on the same row.
    """
    key = trade_row_key(row["symbol"], row["event_ms"], row["trade_id"])
    return key.encode(), cells("t", {
        "event_id": row["event_id"],
        "source": row.get("source") or "binance",
        "price": row["price"],
        "quantity": row["quantity"],
        "quote_volume": row["quote_volume"],
        "is_buyer_maker": bool(row["is_buyer_maker"]),
        "is_best_match": bool(row["is_best_match"]),
    })


def live_trade_cells(row: dict) -> tuple[bytes, dict]:
    """`trades` row from a Silver trade (`silver.silver_trades`)."""
    key = trade_row_key(row["symbol"], epoch_ms(row["event_time"]), row["trade_id"])
    return key.encode(), cells("t", {
        "event_id": row["event_id"],
        "source": row["source"],
        "price": row["price"],
        "quantity": row["quantity"],
        "quote_volume": row["quote_volume"],
        "is_buyer_maker": bool(row["is_buyer_maker"]),
        "ingested_at": row.get("ingested_at"),
        "processed_at": row.get("processed_at"),
    })


def history_trade(key, data: dict) -> tuple:
    """A scanned `trades` row as `replay.HISTORY_SCHEMA`:
    (event_id, symbol, trade_id, price, quantity, event_time)."""
    symbol, millis, trade_id = parse_trade_row_key(key)
    return (data[b"t:event_id"].decode(), symbol, trade_id, data[b"t:price"].decode(),
            data[b"t:quantity"].decode(), from_epoch_ms(millis))


def rejected_cells(row: dict) -> tuple[bytes, dict]:
    key = rejected_row_key(row["topic"], row["partition"], row["offset"])
    return key.encode(), cells("e", {"reason": row["reason"], "raw": row["raw"], "rejected_at": row["rejected_at"]})


# ---- Thrift access ---------------------------------------------------------------------

def connect(settings):
    import happybase  # only in the Spark image, see spark/Dockerfile

    return happybase.Connection(host=settings.hbase_host, port=settings.hbase_port, timeout=60_000,
                                transport=settings.hbase_transport, protocol=settings.hbase_protocol)


@contextmanager
def session(settings, connect_to=connect):
    """A connection for one write or read, always closed."""
    connection = connect_to(settings)
    try:
        yield connection
    finally:
        connection.close()


def put_rows(table, rows: Iterable[tuple[bytes, dict]], batch_size: int) -> int:
    """Write `(row_key, cells)` pairs in batches. A put replaces the same cells, so re-running a
    load writes the same rows again instead of adding new ones."""
    count = 0
    with table.batch(batch_size=batch_size) as batch:
        for key, row_cells in rows:
            batch.put(key, row_cells)
            count += 1
    return count


def write(settings, table_name: str, rows: Iterable[tuple[bytes, dict]], batch_size: int,
          connect_to=connect) -> int:
    """Put `(row_key, cells)` pairs, one short connection per batch of `batch_size` rows."""
    count, pending = 0, []

    def flush():
        with session(settings, connect_to) as connection:
            put_rows(connection.table(table_name), pending, batch_size)

    for row in rows:
        pending.append(row)
        if len(pending) >= batch_size:
            flush()
            count += len(pending)
            pending = []
    if pending:
        flush()
        count += len(pending)
    return count


def delete_rows(settings, table_name: str, keys: Iterable[bytes], batch_size: int, connect_to=connect) -> int:
    """Delete whole rows, one short connection per batch."""
    keys = list(keys)
    for first in range(0, len(keys), batch_size):
        with session(settings, connect_to) as connection:
            with connection.table(table_name).batch(batch_size=batch_size) as batch:
                for key in keys[first:first + batch_size]:
                    batch.delete(key)
    return len(keys)


def prefix_keys(settings, table_name: str, prefix: str, connect_to=connect) -> list[bytes]:
    """Row keys starting with `prefix`. The filter returns only the first cell of each row, without
    its value, so the scan stays light."""
    with session(settings, connect_to) as connection:
        return [key for key, _ in connection.table(table_name).scan(
            row_prefix=prefix.encode(), filter=b"FirstKeyOnlyFilter() AND KeyOnlyFilter()")]


def get_rows(settings, table_name: str, keys: list[bytes], columns: list[bytes] | None = None,
             connect_to=connect) -> dict[bytes, dict]:
    """Multi-Get: `{key: cells}` for the keys that exist."""
    if not keys:
        return {}
    with session(settings, connect_to) as connection:
        return dict(connection.table(table_name).rows(keys, columns=columns))


def scan_trades(table, symbol: str, start: datetime, end: datetime, batch_size: int = 5000,
                include_synthetic: bool = False) -> Iterator[tuple]:
    """Trades of one symbol with `start <= event_time < end`, oldest first, as `history_trade`
    tuples. Synthetic trades (`source = demo-burst`) are left out unless asked for."""
    row_start, row_stop = trade_scan_range(symbol, start, end)
    for key, data in table.scan(row_start=row_start.encode(), row_stop=row_stop.encode(),
                                columns=[b"t"], batch_size=batch_size):
        if not include_synthetic and data.get(b"t:source") == SYNTHETIC_SOURCE.encode():
            continue
        yield history_trade(key, data)
