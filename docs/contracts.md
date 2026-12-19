# CryptoPulse data contracts (proposed v1)

Hajar publishes UTF-8 JSON to Kafka. Ali should confirm this contract before implementing Spark. All timestamps in Kafka are ISO 8601 UTC strings, such as `2026-10-16T09:00:00Z`. `event_id` is stable across retries and is the deduplication key. Prices and quantities are decimal **strings** to preserve exchange precision; Spark should cast them to `DecimalType`, not floating point.

## Topics

- `crypto-trades`: key and `event_id` = `binance:<SYMBOL>:<trade_id>`; fields `source`, `symbol`, `trade_id`, `price`, `quantity`, `event_time`, `ingested_at`, `is_buyer_maker`.
- `crypto-news`: key and `event_id` = `rss:<SHA256 of article id or URL>`; fields `source`, `title`, `summary`, `url`, `event_time`, `published_at`, `ingested_at`.
- `crypto-social`: key and `event_id` = `reddit:<post_id>`; fields `source`, `subreddit`, `title`, `text`, `url`, `score`, `num_comments`, `event_time`, `ingested_at`.
- `crypto-sentiment`: key and `event_id` = `sentiment:<source_event_id>`; fields `source_event_id`, `source_topic`, `source`, `symbols`, `label` (`positive`, `neutral`, `negative`), `score` (VADER compound score from -1 to 1), `model`, `event_time`, `processed_at`. This is Hajar's proposed handoff to Ali for HBase storage; confirm it together.

Example trade:

```json
{"event_id":"binance:BTCUSDT:123456","source":"binance","symbol":"BTCUSDT","trade_id":123456,"price":"67000.10","quantity":"0.025","event_time":"2026-10-16T09:00:00Z","ingested_at":"2026-10-16T09:00:01Z","is_buyer_maker":false}
```

## MongoDB history

Database `crypto_pulse`, collection `trades_history`. The historical loader inserts `event_id`, `source`, `symbol`, `trade_id`, `price`, `quantity`, `quote_quantity`, `event_time` (BSON UTC datetime), `is_buyer_maker` and `is_best_match`. It inserts in batches and tolerates duplicate trade keys so a restart does not duplicate rows or overwrite existing records. The initial indexes are `(symbol, trade_id)` unique and `(symbol, event_time)` descending. Other collections initialized for Ali are `trades`, `news`, `social_posts`, `indicators`, `alerts`, and `sentiment`; Ali owns their final schemas.

Hajar also owns the operational `history_imports` collection: one document per archive filename (`_id`), with `symbol`, `sha256`, `archive_bytes`, `rows_processed`, `csv_records`, `first_trade_id`, `last_trade_id`, `inserted_total`, `status` (`running`, `sampled`, `complete`) and `updated_at` (BSON UTC date). These are committed import checkpoints, not market indicators. On recovery the importer checks the archive fingerprint and count of stored trades in the checkpoint's ID range before skipping prior CSV records. A crash after insertion but before a checkpoint can replay one batch safely. `running` records the last committed progress and does not prove a container is still running; inspect Docker status as well.

## Processing expectations for Ali

- Parse trade `event_time` as a timestamp and cast `price` and `quantity` to decimal values.
- Deduplicate live trades by `event_id` with a watermark; the producers can resend after a restart.
- News and social events should also deduplicate by `event_id`.
- Consume `crypto-sentiment` so sentiment appears in HBase `articles` and the dashboard.
- Read HBase `trades` for replay (archives loaded from HDFS by `history_load`, plus live trades).

## Spark output contracts (v2, HBase, Ali)

What the Spark jobs write in HBase. Keys, tables and the reasons behind them are in [hbase-only.md](hbase-only.md) sections 3 to 5; this part records the columns exactly as written. Once agreed, a change of key, column or format must be announced before consumers change their code.

### Value format (all tables)

- Values are UTF-8 text. Decimals and floats have no exponent and no trailing zeros (`67000.1`, `0.00000015`, `1`); readers parse money as decimals, never floats.
- Times are ISO UTC with milliseconds: `2026-07-01T00:00:06.739Z`. Booleans are `true`/`false`. Lists are joined with commas (`BTC,ETH`).
- **An empty value means null.** Optional columns (marked *) are always written, empty when there is nothing, so a rewrite clears an old value.
- `symbol`, `run_id` and the window or time come from the row key; they are not repeated in columns. `mode` is `live` when the run is `live`, otherwise `replay`.

### Live vs replay

`indicators` and `alerts` keys start with the run: `live` for the streaming jobs, `replay-<name>` for a replay (lower-case letters, digits, `-`, `_`). Read one run with the prefix `run#`, `#` included. Re-running a replay deletes that run's rows first, so it is reproducible and never touches live data.

### `trades` — `SYM#ms#trade_id(12)`, family `t`

One row per trade, live or from a Binance archive: both copies of a trade have the same key and land on one row.

| Column | Notes |
|---|---|
| `event_id` | `binance:<SYMBOL>:<trade_id>` |
| `source` | `binance`, or `demo-burst` for synthetic demo trades |
| `price`, `quantity` | exact decimals |
| `quote_volume` | `price × quantity`, in the quote currency |
| `is_buyer_maker` | boolean |
| `is_best_match` | boolean, archives only |
| `ingested_at`, `processed_at` | collector and Spark times, live only (the archive load does not write them) |

Validation (Silver): required fields present; `price > 0` and `quantity > 0`, parseable as `DECIMAL(18,8)`; `symbol` in the configured list; `trade_id` between 0 and 999999999999 (12 digits, `invalid_trade_id` otherwise); `event_time` from 1970 and not more than 1 day in the future. Deduplication by `event_id` within a 10-minute watermark; a later duplicate rewrites the same row.

### `rejected` — `topic#partition(3)#offset(12)`, family `e`

Messages that fail validation, from every topic: `reason` (`invalid_json`, `missing_field:<name>`, `invalid_trade_id`, `invalid_price`, `invalid_quantity`, `non_positive_price`, `non_positive_quantity`, `unknown_symbol`, `bad_timestamp`), `raw` (original text), `rejected_at`. Rows expire after 30 days.

### `indicators` — `run#SYM#yyyyMMddHHmm`, family `i`

| Column | Notes |
|---|---|
| `trade_count` | integer, always present and at least 1 (a minute without trades has no row) |
| `base_volume` | sum of `quantity` (BTC, ETH) |
| `quote_volume` | sum of `quote_volume` (USDT) |
| `min_price`, `max_price`, `avg_price` | `avg_price` is the simple mean of trade prices |
| `open_price`, `close_price` | first and last trade of the minute by `(event_time, trade_id)` |
| `change_pct`* | `100 × (close − previous close) / previous close`, rounded to 6 decimals; empty without a previous minute |
| `prev_window_start`* | the minute the change is measured against: the latest earlier row of the same symbol and run |
| `updated_at` | |

The window is `[start, start + 1 minute)`. Live windows are written once, after a 1-minute watermark closes them; a later trade is kept in `trades` but not counted. The volume baseline reads the 20 rows before the new minute (a reversed scan, strictly before it). A minute without trades has no row.

### `alerts` — `run#SYM#ms#TYPE#trade_id(12)`, family `a`

`ms` is `event_time`. Window alerts use trade id `000000000000`. Re-evaluating the same minute or trade rewrites the same row.

| Column | Notes |
|---|---|
| `type` | `VOLUME_SPIKE`, `PRICE_MOVE`, `LARGE_TRADE` |
| `severity` | `warning` when the threshold is crossed, `critical` at twice the threshold |
| `event_time` | end of the minute for window alerts, trade time for `LARGE_TRADE` |
| `window_start` | the minute the alert is about |
| `observed_value`, `threshold` | |
| `baseline`* | the 20-minute mean volume, or the previous close; empty for `LARGE_TRADE` |
| `unit` | `ratio`, `percent`, `USDT`… |
| `reason` | readable sentence for the dashboard |
| `ref_event_id`* | `event_id` of the trade, `LARGE_TRADE` only |
| `ref_trade`* | row key in `trades`, `LARGE_TRADE` only |
| `ref_indicator`* | row key in `indicators`, window alerts only |
| `created_at` | |

Rules and **demo** defaults (configuration, not market constants):

- `VOLUME_SPIKE`: `quote_volume` of the minute ÷ mean `quote_volume` of the previous 20 rows ≥ `ALERT_VOLUME_SPIKE_FACTOR` (2.0), once `ALERT_WARMUP_MINUTES` (20) rows exist in the run.
- `PRICE_MOVE`: `|change_pct|` ≥ `ALERT_PRICE_MOVE_PCT` (0.5), unless the previous minute is more than `ALERT_MAX_GAP_MINUTES` (5) older.
- `LARGE_TRADE`: one trade's `quote_volume` ≥ `ALERT_LARGE_TRADE_QUOTE` (100000), evaluated by the Silver job after the trade is written.

### `runs` — `run`, family `r`

The live jobs write the row `live` when they start, with only the six thresholds. A replay writes its row before it starts and after each chunk:

`status` (`running`, `complete`, `failed`), `symbols`, `requested_start`, `requested_end`, `data_start`*, `data_end`* (first and last trade found), `indicator_count`, `alert_count`, the thresholds `volume_spike_factor`, `lookback_minutes`, `warmup_minutes`, `price_move_pct`, `large_trade_quote`, `max_gap_minutes`, `started_at`, `updated_at`. A replay stopped by force stays `running`; `updated_at` shows it no longer moves.

### `articles` — `event_id`, families `c` and `s`

One row per news item or Reddit post. Its sentiment is on the same row.

- `c:` `topic` (`crypto-news`, `crypto-social`), `source`, `title` (trimmed), `summary` (news) or `text`, `subreddit`, `score`, `num_comments` (Reddit), `url`, `event_time`, `published_at`* (news), `ingested_at`, `stored_at`.
- `s:` `event_id` (of the sentiment message), `symbols` (assets such as `BTC`), `trade_symbols` (pairs such as `BTCUSDT`), `label` (`positive`, `neutral`, `negative`), `score` (VADER compound, -1 to 1), `model`, `processed_at`, `stored_at`. `symbols` and `trade_symbols` are always written; empty means an empty list.

The first `c:event_time` saved wins: RSS can give an article a new time after a restart, and the index below depends on it. When a sentiment arrives before its article, it also writes `c:event_time`, `c:topic` and `c:source`. News and posts with an empty title, and sentiment with an unknown label, a score outside [-1, 1] or no `source_event_id`, are dropped. Messages without `event_id` or a valid `event_time` go to `rejected`.

### `news_by_symbol` — `SYM#ms#event_id` and `ALL#ms#event_id`, family `n`

One row per pair in `trade_symbols`, plus one under `ALL`, for every article with a sentiment. `ms` is the article's `c:event_time`. Columns `label` and `score`; the rest is read from `articles` with the `event_id` at the end of the key. When a new sentiment drops a pair, its old row is deleted. Sentiment is an observed association, not a cause.

### `candles` (Spark and MapReduce)

As in [hadoop-hbase.md](hadoop-hbase.md#5-hbase-tables), section 5. Synthetic trades are left out. `a:volume_spike`, `a:price_move`, `a:large_trade` count the `live` rows of `alerts` whose `window_start` is in the period.

### Open questions for the team

1. Close price (current) or mean price for `change_pct`?
2. Are the demo thresholds a good start, and who tunes them?
3. Is `trade_symbols` (asset + `USDT`) the right way to link sentiment to trade pairs?

## HDFS outputs (Ali)

- **`history/trades` Parquet** (`symbol=SYM/month=YYYY-MM/`): `event_id`, `trade_id` (long), `price`, `quantity` (`DECIMAL(18,8)`), `quote_volume` (`price × quantity`, `DECIMAL(37,16)`), `event_time` (timestamp, UTC, microseconds kept), `event_ms` (long, epoch milliseconds), `is_buyer_maker`, `is_best_match` (boolean). Partition columns `symbol`, `month`. `history_load` puts the same trades in HBase `trades` with `source = binance`.
- **`raw/` Parquet**: every Kafka message unchanged, see [hadoop-hbase.md](hadoop-hbase.md) section 4.

## REST API handoff (Mossab)

The API consumes the Spark columns above, including close-based `change_pct`, the run at the start of the keys and sentiment `trade_symbols`. Decimal values are serialized as JSON strings; counters remain integers. Lists use JSON arrays. See [api.md](api.md) for routes, filters, replay run discovery, pagination and frontend examples. No market transformations are duplicated in the API. The Spark contract was retrieved from `origin/main` at `2ff9e21` on 24 October 2026; a real end-to-end integration check is still required.
