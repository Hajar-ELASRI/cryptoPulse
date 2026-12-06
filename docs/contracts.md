# CryptoPulse data contracts (proposed v1)

Hajar publishes UTF-8 JSON to Kafka. Ali should confirm this contract before implementing Spark. All timestamps in Kafka are ISO 8601 UTC strings, such as `2026-10-16T09:00:00Z`. `event_id` is stable across retries and is the deduplication key. Prices and quantities are decimal **strings** to preserve exchange precision; Spark should cast them to `DecimalType`, not floating point.

## Topics

- `crypto-trades`: key and `event_id` = `binance:<SYMBOL>:<trade_id>`; fields `source`, `symbol`, `trade_id`, `price`, `quantity`, `event_time`, `ingested_at`, `is_buyer_maker`.
- `crypto-news`: key and `event_id` = `rss:<SHA256 of article id or URL>`; fields `source`, `title`, `summary`, `url`, `event_time`, `published_at`, `ingested_at`.
- `crypto-social`: key and `event_id` = `reddit:<post_id>`; fields `source`, `subreddit`, `title`, `text`, `url`, `score`, `num_comments`, `event_time`, `ingested_at`.
- `crypto-sentiment`: key and `event_id` = `sentiment:<source_event_id>`; fields `source_event_id`, `source_topic`, `source`, `symbols`, `label` (`positive`, `neutral`, `negative`), `score` (VADER compound score from -1 to 1), `model`, `event_time`, `processed_at`. This is Hajar's proposed handoff to Ali for MongoDB storage; confirm it together.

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
- Consume `crypto-sentiment` if sentiment is to appear in MongoDB and the dashboard.
- Read `trades_history` for replay. Its `event_time` is already a BSON date.

## Spark output contracts (proposed v1, Ali)

Proposed by Ali for review by Hajar, Mossab and Mohammed. Nothing here is implemented until the matching Spark PR merges; once agreed, field or type changes must be announced before consumers change their code. All collections live in database `crypto_pulse`. Timestamps are BSON UTC dates. Money and quantity fields are BSON `Decimal128` (Spring Data maps them to `BigDecimal`); they are never floats.

### Live vs replay

Every `indicators` and `alerts` document carries `run_id` and `mode`. Live streaming writes `mode: "live"`, `run_id: "live"`. A replay of `trades_history` writes `mode: "replay"` and `run_id: "replay-<name>"` (for example `replay-btc-2026-07-01`). Re-running a replay with the same `run_id` overwrites its own documents only, so it is reproducible and never touches live data. The API should filter `mode: "live"` unless a replay `run_id` is requested.

### `trades` (Silver)

One document per valid, deduplicated live trade. `_id` = `event_id`, so writes are idempotent upserts.

| Field | Type | Notes |
|---|---|---|
| `_id`, `event_id` | string | `binance:<SYMBOL>:<trade_id>` |
| `source` | string | `binance` |
| `symbol` | string | upper-case pair, e.g. `BTCUSDT` |
| `trade_id` | long | |
| `price`, `quantity` | Decimal128 | exact values from Kafka |
| `quote_volume` | Decimal128 | `price × quantity`, in the quote currency (USDT for BTCUSDT/ETHUSDT) |
| `event_time` | date | exchange time, UTC |
| `window_start` | date | `event_time` truncated to the minute |
| `ingested_at`, `processed_at` | date | collector time and Spark time, for latency measures |
| `is_buyer_maker` | bool | |

Validation: required fields present; `price > 0` and `quantity > 0`, both parseable as `DECIMAL(18,8)`; `symbol` in the configured list; `event_time` not more than 1 day in the future. Deduplication is by `event_id` with a watermark of 10 minutes (configurable); a duplicate older than the watermark may be written again but the upsert on `_id` keeps one document.

### `trades_rejected` (quarantine)

Messages that fail validation are kept, not dropped: `_id` (`<topic>:<partition>:<offset>`), `reason` (`invalid_json`, `missing_field:<name>`, `invalid_price`, `invalid_quantity`, `non_positive_price`, `non_positive_quantity`, `unknown_symbol`, `bad_timestamp`), `raw` (original string), `topic`, `partition`, `offset`, `rejected_at`.

### `indicators` (Gold, one row per symbol and minute)

`_id` = `<run_id>:<symbol>:<window_start ISO>`.

| Field | Type | Notes |
|---|---|---|
| `run_id`, `mode` | string | see above |
| `symbol` | string | |
| `window_start`, `window_end` | date | one-minute tumbling window, `[start, end)` |
| `trade_count` | int | |
| `base_volume` | Decimal128 | sum of `quantity` (BTC, ETH) |
| `quote_volume` | Decimal128 | sum of `quote_volume` (USDT) |
| `min_price`, `max_price`, `avg_price` | Decimal128 | `avg_price` is the simple mean of trade prices |
| `open_price`, `close_price` | Decimal128 | first and last trade of the window by `(event_time, trade_id)` |
| `change_pct` | double or null | `100 × (close_price − prev_close_price) / prev_close_price`; null when no previous window exists |
| `prev_window_start` | date or null | window the change is measured against: the latest earlier window of the same symbol and `run_id` (it can be more than one minute earlier if a minute had no trades) |
| `updated_at` | date | |

**Price choice:** the variation uses the **close** price, which is unambiguous and can be checked by hand. `avg_price` is stored as well, for display. This is a proposal for the team to confirm.

Live windows are written once, after the window is closed by a 1-minute watermark (so about two minutes after the minute starts); a trade later than that is kept in `trades` but not counted in its indicator. Replay windows are always complete. "Previous 20 windows" means the previous 20 rows of that symbol and run; a minute without trades has no row. Index: `(run_id, symbol, window_start desc)`.

### `alerts` (Gold)

`_id` = `<run_id>:<type>:<symbol>:<key>` where `key` is the `window_start` ISO for window alerts and the `event_id` for `LARGE_TRADE`. Re-evaluating the same window overwrites the same alert.

| Field | Type | Notes |
|---|---|---|
| `run_id`, `mode`, `symbol` | string | |
| `type` | string | `VOLUME_SPIKE`, `PRICE_MOVE`, `LARGE_TRADE` |
| `severity` | string | `warning` when the threshold is crossed, `critical` at twice the threshold |
| `event_time` | date | `window_end` for window alerts, trade time for `LARGE_TRADE` |
| `window_start` | date or null | |
| `observed_value` | double | measured value (see below) |
| `threshold` | double | value that was exceeded |
| `baseline` | double or null | e.g. the 20-minute mean volume, or the previous close |
| `unit` | string | `ratio`, `percent`, `USDT`… |
| `reason` | string | readable sentence for the dashboard |
| `ref_event_id` | string or null | trade that triggered a `LARGE_TRADE` |
| `created_at` | date | |

Rules and **demo** defaults (configurable, not market constants; to be tuned after observing the data):

- `VOLUME_SPIKE`: `quote_volume` of the minute ÷ mean `quote_volume` of the previous 20 windows ≥ `ALERT_VOLUME_SPIKE_FACTOR` (2.0). Active only after `ALERT_WARMUP_MINUTES` (20) of history in the same run. `observed_value` is the ratio, `threshold` the factor, `baseline` the 20-minute mean.
- `PRICE_MOVE`: `|change_pct|` ≥ `ALERT_PRICE_MOVE_PCT` (0.5). `observed_value` is `change_pct`, in percent and `baseline` the previous close. Not raised when the previous window is more than `ALERT_MAX_GAP_MINUTES` (5) older, for example after an outage.
- `LARGE_TRADE`: one trade's `quote_volume` ≥ `ALERT_LARGE_TRADE_QUOTE` (100000 USDT). Evaluated on every Silver trade by the Silver job.

Index: `(run_id, symbol, event_time desc)` and `(run_id, type, event_time desc)`.

### `news`, `social_posts`, `sentiment` (editorial)

`_id` = `event_id`; idempotent upserts. Timestamps are BSON dates, plus `stored_at` (Spark write time). Messages without `event_id` or a valid `event_time` go to `editorial_rejected` (`reason`, `raw`, `topic`, `partition`, `offset`, `rejected_at`); news/posts with an empty title and sentiment with an unknown label, a score outside [-1, 1] or no `source_event_id` are dropped.

- `news`: `event_id`, `source`, `title` (trimmed), `summary`, `url`, `event_time`, `published_at`, `ingested_at`, `stored_at`.
- `social_posts`: `event_id`, `source`, `subreddit`, `title`, `text`, `url`, `score` (long), `num_comments` (long), `event_time`, `ingested_at`, `stored_at`.
- `sentiment`: `event_id`, `source_event_id`, `source_topic`, `source`, `symbols` (assets such as `BTC`), `trade_symbols` (pairs such as `BTCUSDT`), `label`, `score` (double, VADER compound), `model`, `event_time`, `processed_at` (sentiment service), `stored_at`. `trade_symbols` is each asset plus `USDT`, so the API can join sentiment to `indicators` by symbol and time. Sentiment is an observed association, not a cause.

### Open questions for the team

1. Close price (proposed) or mean price for `change_pct`?
2. Is the live/replay separation by `run_id` and `mode` acceptable for the API and dashboard?
3. Are the demo thresholds a good start, and who tunes them?
4. Is `Decimal128` acceptable for Mossab, or should the API contract expect strings?
5. Is `trade_symbols` (asset + `USDT`) the right way to link sentiment to trade pairs?

## HDFS and HBase outputs (v1, Ali)

Layout, row keys and owners are in [hadoop-hbase.md](hadoop-hbase.md) sections 3 to 6; this part records what the Spark jobs actually write.

- **Decimal text.** HBase values are UTF-8 text. Decimals are written without exponent and without trailing zeros (`67000.10000000` -> `67000.1`, `100.00000000` -> `100`), so one number always has one spelling. Readers parse them as decimals, never floats.
- **`history/trades` Parquet** (`symbol=SYM/month=YYYY-MM/`): `event_id`, `trade_id` (long), `price`, `quantity` (`DECIMAL(18,8)`), `quote_volume` (`price × quantity`, `DECIMAL(37,16)`), `event_time` (timestamp, UTC, microseconds kept), `event_ms` (long, epoch milliseconds), `is_buyer_maker`, `is_best_match` (boolean). Partition columns `symbol`, `month`.
- **HBase `trades_history`**: row key `SYM#<event_ms, 13 digits>#<trade_id, 12 digits>`; family `t`: `price`, `quantity`, `quote_volume`, `is_buyer_maker` and `is_best_match` (`true`/`false`), `event_id`. The key keeps milliseconds; trades of the same millisecond are ordered by `trade_id`. A scan for `[from, to)` uses start row `SYM#<from ms>` and stop row `SYM#<to ms>`.
- **Replay** reads either MongoDB `trades_history` or HBase `trades_history` (`--source`); the `indicators` and `alerts` it writes are the same documents as above.

## REST API handoff (Mossab)

The API consumes the Spark field names above, including close-based `change_pct`, explicit `mode`/`run_id` partitions and sentiment `trade_symbols`. Decimal values are serialized as JSON strings; counters remain integers. Lists use JSON arrays. See [api.md](api.md) for routes, filters, replay run discovery, pagination and frontend examples. No market transformations are duplicated in the API. The Spark contract was retrieved from `origin/main` at `2ff9e21` on 24 October 2026; a real end-to-end integration check is still required.
