"""HBase row keys, cell encoding and Thrift access (docs/hadoop-hbase.md sections 3 and 5).

Row keys are built so that byte order equals time order inside a symbol:

- `trades_history`: `SYM#<epoch_ms, 13 digits>#<trade_id, 12 digits>`
- `candles`:        `SYM#1h#yyyyMMddHH` or `SYM#1d#yyyyMMdd`

Values are UTF-8 text. Decimals use `decimal_text` (no exponent, no trailing zeros), so the
same number is always stored the same way, whatever its Spark scale.

Writes go through `put_rows`, which takes any iterable of `(row_key, cells)`: the jobs feed it
from `DataFrame.toLocalIterator()` on the driver (like `mongo_sink`), so the Spark executors
need no HBase library. The Thrift client (`happybase`) is imported only by `connect`, so the
key and cell functions can be tested without it.

The HBase Thrift server drops a connection after 60 s without a request
(`hbase.thrift.server.socket.read.timeout`). Writes therefore use `write`, which buffers
`batch_size` rows and opens a fresh connection for each batch it sends: a slow Spark read
between two batches cannot leave a connection idle. Scans use `session` per scan.
"""

from contextlib import contextmanager
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Iterable, Iterator

TRADES_TABLE = "trades_history"
CANDLES_TABLE = "candles"
INTERVALS = {"1h": "%Y%m%d%H", "1d": "%Y%m%d"}
SEP = "#"
EPOCH = datetime(1970, 1, 1)
MAX_TRADE_ID = 10**12 - 1
MAX_EPOCH_MS = 10**13 - 1


# ---- encoding --------------------------------------------------------------------------

def decimal_text(value) -> str:
    """Canonical text of a decimal: `67000.10000000` -> `67000.1`, `1E+2` -> `100`."""
    number = value if isinstance(value, Decimal) else Decimal(str(value))
    if not number.is_finite():
        raise ValueError(f"Not a finite decimal: {value!r}")
    text = format(number.normalize(), "f")
    return "0" if text in ("0", "-0") else text


def encode(value) -> bytes:
    """Cell value: decimals via `decimal_text`, booleans as `true`/`false`, the rest as text."""
    if isinstance(value, bool):
        return b"true" if value else b"false"
    if isinstance(value, Decimal):
        return decimal_text(value).encode()
    return str(value).encode()


def epoch_ms(moment: datetime) -> int:
    """Milliseconds since 1970 for a naive UTC datetime (the Spark session runs in UTC)."""
    if moment.tzinfo is not None:
        raise ValueError("Use naive UTC datetimes")
    return (moment - EPOCH) // timedelta(milliseconds=1)


def from_epoch_ms(value: int) -> datetime:
    return EPOCH + timedelta(milliseconds=value)


# ---- row keys --------------------------------------------------------------------------

def _symbol(symbol: str) -> str:
    if not symbol or SEP in symbol or symbol != symbol.upper():
        raise ValueError(f"Invalid symbol for a row key: {symbol!r}")
    return symbol


def trade_row_key(symbol: str, event_ms: int, trade_id: int) -> str:
    if not 0 <= event_ms <= MAX_EPOCH_MS:
        raise ValueError(f"event time out of range for 13 digits: {event_ms}")
    if not 0 <= trade_id <= MAX_TRADE_ID:
        raise ValueError(f"trade_id out of range for 12 digits: {trade_id}")
    return f"{_symbol(symbol)}{SEP}{event_ms:013d}{SEP}{trade_id:012d}"


def parse_trade_row_key(key) -> tuple[str, int, int]:
    """`BTCUSDT#1782864006739#000123456789` -> (`BTCUSDT`, 1782864006739, 123456789)."""
    text = key.decode() if isinstance(key, bytes) else key
    symbol, millis, trade_id = text.split(SEP)
    return symbol, int(millis), int(trade_id)


def trade_scan_range(symbol: str, start: datetime, end: datetime) -> tuple[str, str]:
    """Row keys for a scan of trades with `start <= event_time < end` (stop key is exclusive)."""
    return (f"{_symbol(symbol)}{SEP}{epoch_ms(start):013d}",
            f"{_symbol(symbol)}{SEP}{epoch_ms(end):013d}")


def candle_row_key(symbol: str, interval: str, period_start: datetime) -> str:
    if interval not in INTERVALS:
        raise ValueError(f"Unknown interval {interval!r}; expected one of {sorted(INTERVALS)}")
    return f"{_symbol(symbol)}{SEP}{interval}{SEP}{period_start.strftime(INTERVALS[interval])}"


def candle_scan_range(symbol: str, interval: str, start: datetime, end: datetime) -> tuple[str, str]:
    return candle_row_key(symbol, interval, start), candle_row_key(symbol, interval, end)


# ---- cells -----------------------------------------------------------------------------

def trade_cells(row: dict) -> tuple[bytes, dict]:
    """`trades_history` row from a typed history trade (see `history.parse_history_csv`)."""
    key = trade_row_key(row["symbol"], row["event_ms"], row["trade_id"])
    cells = {
        b"t:price": encode(row["price"]),
        b"t:quantity": encode(row["quantity"]),
        b"t:quote_volume": encode(row["quote_volume"]),
        b"t:is_buyer_maker": encode(bool(row["is_buyer_maker"])),
        b"t:is_best_match": encode(bool(row["is_best_match"])),
        b"t:event_id": encode(row["event_id"]),
    }
    return key.encode(), cells


def history_trade(key, data: dict) -> tuple:
    """A scanned `trades_history` row as `replay.HISTORY_SCHEMA`:
    (event_id, symbol, trade_id, price, quantity, event_time)."""
    symbol, millis, trade_id = parse_trade_row_key(key)
    return (data[b"t:event_id"].decode(), symbol, trade_id, data[b"t:price"].decode(),
            data[b"t:quantity"].decode(), from_epoch_ms(millis))


# ---- Thrift access ---------------------------------------------------------------------

def connect(settings):
    import happybase  # only in the Spark image, see spark/Dockerfile

    return happybase.Connection(host=settings.hbase_host, port=settings.hbase_port, timeout=60_000,
                                transport=settings.hbase_transport, protocol=settings.hbase_protocol)


@contextmanager
def session(settings, connect_to=connect):
    """A connection for one write or scan, always closed."""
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
        for key, cells in rows:
            batch.put(key, cells)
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


def scan_trades(table, symbol: str, start: datetime, end: datetime, batch_size: int = 5000) -> Iterator[tuple]:
    """Trades of one symbol with `start <= event_time < end`, oldest first, as `history_trade` tuples."""
    row_start, row_stop = trade_scan_range(symbol, start, end)
    for key, data in table.scan(row_start=row_start.encode(), row_stop=row_stop.encode(),
                                columns=[b"t"], batch_size=batch_size):
        yield history_trade(key, data)
