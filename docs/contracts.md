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

## Storage design

HBase is the only database, for live data and history. HDFS keeps every original message and archive. The sentence for the presentation: *HDFS keeps everything as it arrived, and HBase answers every question the app asks.* To change a row key, tell the team and update this file first.

### The 8 HBase tables

HBase has no joins and no built-in secondary indexes. Rows are sorted by row key, and the only fast reads are "this exact key" and "from this key to that key". So each key is built from the question it answers.

`SYM` is a symbol such as `BTCUSDT`. `run` is `live` or `replay-<name>`. `ms` is epoch milliseconds on 13 digits, `trade_id` has 12 digits. All times are UTC.

| Table | Row key | Families | Question it answers |
|---|---|---|---|
| `trades` | `SYM#ms#trade_id` | `t` | Trades of a symbol in a period (History page, `replay.py`) |
| `indicators` | `run#SYM#yyyyMMddHHmm` | `i` | Latest minutes, or a period (Live, Analytics, Replay pages; volume baseline) |
| `candles` | `SYM#1h#yyyyMMddHH`, `SYM#1d#yyyyMMdd` | `p`, `v`, `a` | Candles of a symbol in a period (History page) |
| `alerts` | `run#SYM#ms#TYPE#trade_id` | `a` | Latest alerts by symbol, type, severity (Alerts, Replay pages) |
| `articles` | `event_id` (`rss:…`, `reddit:…`) | `c`, `s` | One article and its sentiment |
| `news_by_symbol` | `SYM#ms#event_id`, `ALL#ms#event_id` | `n` | Latest news of a symbol (Sentiment page), then one multi-Get on `articles` |
| `runs` | `run` | `r` | Which replays exist (Replay page) |
| `rejected` | `topic#partition#offset` (3 and 12 digits) | `e` | Which messages were refused, and why |

`hbase/init/tables.rb` creates them. `trades` and `candles` are split at `BTCUSDT` and `ETHUSDT`; the others start with one region. The columns are listed in the [Spark output contracts](#spark-output-contracts-v2-hbase-ali).

### Why is this here and not there?

| Question | Answer |
|---|---|
| Why one `trades` table for live and history? | It is the same thing from two sources. The live copy and the archive copy of a trade have the same key, so they land on one row. |
| Why are `indicators` and `candles` separate? | Indicators are fast, per minute and per run. Candles are calculated later from the complete data in HDFS and belong to no run. |
| Why is sentiment inside `articles`? | One article has one sentiment, so a second table would only add a join. Two families, because they come from two different messages. |
| Why does `news_by_symbol` exist? | `articles` is sorted by id, so it cannot answer "latest news about BTC". An article can mention BTC and ETH, so it gets one small row per symbol, plus one under `ALL`. |
| Why does `run` come first in `indicators` and `alerts`? | Every read is about one run. It also keeps replays away from live data. |
| Why does `SYM` come before the time? | The time range of one symbol is then one block of neighbouring rows. With the time first, each scan would also read the other symbols. |
| Why not put the newest first in the key? | HBase can scan backwards. One key order serves both the charts (oldest first) and the lists (newest first). |
| Is `live#…` a hotspot? | Yes, live writes go to one region. That is fine for two symbols and one RegionServer. At scale we would put a hash or the symbol first. |
| Why keep trades in HBase if HDFS has them? | HDFS is for reading whole files and rebuilding. HBase finds one trade or a short period without reading the rest. The price is storing them twice. |

### Links between tables

**A reference is a row key, or part of one**, so following it is one direct read.

| From | Field or key | To | When |
|---|---|---|---|
| `alerts` | `a:ref_trade` | row key in `trades` | `LARGE_TRADE` |
| `alerts` | `a:ref_indicator` | row key in `indicators` | `VOLUME_SPIKE`, `PRICE_MOVE` |
| `indicators`, `alerts` | `run` at the start of the key | row key in `runs` | always |
| `news_by_symbol` | `event_id` at the end of the key | row key in `articles` | always |
| `candles` | `SYM` + period in the key | the `trades` of that period | calculated from the same trades in HDFS |
| `candles` | `a:*` | the `live` rows of `alerts` whose `window_start` is in that period | count |
| `candles` (`1d`) | `v:quote`, `v:trades` | HDFS `mapreduce/daily_volume/` line with the same key | loaded by ImportTsv |
| `trades` | `t:event_id` | Kafka key, HDFS `raw/trades.event_id` | same value |
| `rejected` | the whole key | HDFS `raw/…` `topic`, `partition`, `offset` | same values |

**HBase does not check any of these links.** It has no foreign keys and no transaction over several rows. Our code writes the target first, then the row that points to it. If a job stops in between, it runs the batch again and writes the same keys. A large-trade alert has no `ref_indicator` on purpose: it is raised before its minute is finished.

### HBase rules

The format of the values is in [Value format](#value-format-all-tables).

1. **Same input, same key.** Keys never contain the current time, so running a batch twice changes nothing.
2. **Trade ids have at most 12 digits.** Silver rejects longer ones (`invalid_trade_id`). Synthetic ids start at 900,000,000,000.
3. **Synthetic trades** (`source = demo-burst`) count in live indicators and alerts, which is their purpose. They are left out of candles, replays and `/api/history/trades`.
4. **The first time saved for an article wins.** RSS can give a new time to the same article after a restart, which would create a second row in `news_by_symbol`. So the job reads `articles` first and reuses `c:event_time` if it exists.
5. **Scan limits.** `from` is included and `to` is excluded. A reversed scan includes its start row, so start it just before `to`. Search one run with the prefix `run#`, with the `#`: otherwise `replay-btc` also matches `replay-btc-2`.
6. **Python opens a new Thrift connection per batch** (`hbase.write` does it). The server closes a connection after 60 seconds without a request.

### HDFS folders

Under `hdfs://namenode:8020/cryptopulse`. Dates are UTC. Files are only added, never edited.

| Path | Format | Written by |
|---|---|---|
| `raw/trades/date=YYYY-MM-DD/symbol=SYM/` | Parquet: `event_id`, `topic`, `partition`, `offset`, `kafka_time`, `raw` (JSON string) | Spark `raw_stream` |
| `raw/news/`, `raw/social/`, `raw/sentiment/`, each with `date=YYYY-MM-DD/` | same columns | Spark `raw_stream` |
| `history/archives/SYM-trades-YYYY-MM.zip` | Binance archive, as downloaded | `historical_loader.py` |
| `history/csv/symbol=SYM/SYM-trades-YYYY-MM.csv.gz` | Binance CSV, gzip (Spark and MapReduce input) | `historical_loader.py` |
| `history/trades/symbol=SYM/month=YYYY-MM/` | Parquet, typed trades | Spark `history_load` |
| `mapreduce/daily_volume/run=YYYYMMDDHHMM/` | TSV `SYM#1d#yyyyMMdd<TAB>quote<TAB>count` | MapReduce job |

HBase keeps its own files in `/hbase`. The `date=` and `symbol=` folders let a query on one day or one symbol read only that folder. `raw` keeps the original JSON, so Silver can be run again on it. The raw job writes every 2 minutes, because many small files cost NameNode memory.

### Business logic for the future

Designed for, not built now. None of these needs a change to an existing key.

| Later we want | What we would do |
|---|---|
| Another coin | New rows with a new prefix. The allowed symbols are fixed in `MarketFilter.java` today, and would come from configuration. |
| Another exchange | The symbol part becomes `KRAKEN:BTCUSD`. Binance symbols stay as they are. |
| 5-minute candles | `SYM#5m#yyyyMMddHHmm` in `candles`. |
| Thresholds and keywords per coin | New table `assets`, key `SYM`: base and quote currency, search words, thresholds. A 100,000 USDT trade is ordinary for BTC and huge for a small coin. |
| Users, watchlists, personal alert rules | New tables with the user first in the key: `user_id#SYM`, `user_id#SYM#TYPE`. |
| Compare sentiment and price | Hourly sentiment cells in `candles`. An observed association, not a cause. |
| Compare two sets of thresholds | Already possible: each replay saves its thresholds in `runs`. |

### Known limits

- If HBase is down, the whole dashboard is down.
- Archived months of `trades`, and most of `candles`, can be rebuilt from HDFS. Live trades that are not in a monthly archive yet, `articles`, `indicators` and `alerts` have no rebuild job yet, even though their original messages are in HDFS.
- A replay of a period can change once the archive of that period is loaded, because the live stream may have missed trades.
- Never delete the `raw-*` Spark checkpoints or the whole `spark-checkpoints` volume: the raw job would skip batches and lose messages in HDFS without an error.

## Processing expectations for Ali

- Parse trade `event_time` as a timestamp and cast `price` and `quantity` to decimal values.
- Deduplicate live trades by `event_id` with a watermark; the producers can resend after a restart.
- News and social events should also deduplicate by `event_id`.
- Consume `crypto-sentiment` so sentiment appears in HBase `articles` and the dashboard.
- Read HBase `trades` for replay (archives loaded from HDFS by `history_load`, plus live trades).

## Spark output contracts (v2, HBase, Ali)

What the Spark jobs write in HBase. Keys, tables and the reasons behind them are in [Storage design](#storage-design); this part records the columns exactly as written. Once agreed, a change of key, column or format must be announced before consumers change their code.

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

Row keys `SYM#1h#yyyyMMddHH` and `SYM#1d#yyyyMMdd`. Candles are computed from the trades in HDFS, not from `indicators`. Synthetic trades are left out. Each column has one writer:

| Columns | Rows | Writer |
|---|---|---|
| `p:open`, `p:high`, `p:low`, `p:close`, `v:base` | `1h` and `1d` | Spark `candles` |
| `v:quote`, `v:trades` | `1h` | Spark `candles` |
| `v:quote`, `v:trades` | `1d` | MapReduce and ImportTsv |
| `a:volume_spike`, `a:price_move`, `a:large_trade` | `1h` and `1d` | Spark `candles` |

In the `a:` family, `a:volume_spike`, `a:price_move`, `a:large_trade` count the `live` rows of `alerts` whose `window_start` is in the period.

### Open questions for the team

1. Close price (current) or mean price for `change_pct`?
2. Are the demo thresholds a good start, and who tunes them?
3. Is `trade_symbols` (asset + `USDT`) the right way to link sentiment to trade pairs?

## HDFS outputs (Ali)

- **`history/trades` Parquet** (`symbol=SYM/month=YYYY-MM/`): `event_id`, `trade_id` (long), `price`, `quantity` (`DECIMAL(18,8)`), `quote_volume` (`price × quantity`, `DECIMAL(37,16)`), `event_time` (timestamp, UTC, microseconds kept), `event_ms` (long, epoch milliseconds), `is_buyer_maker`, `is_best_match` (boolean). Partition columns `symbol`, `month`. `history_load` puts the same trades in HBase `trades` with `source = binance`.
- **`raw/` Parquet**: every Kafka message unchanged, see [HDFS folders](#hdfs-folders).

## REST API handoff (Mossab)

The API consumes the Spark columns above, including close-based `change_pct`, the run at the start of the keys and sentiment `trade_symbols`. Decimal values are serialized as JSON strings; counters remain integers. Lists use JSON arrays. See [api.md](api.md) for routes, filters, replay run discovery, pagination and frontend examples. No market transformations are duplicated in the API. The Spark contract was retrieved from `origin/main` at `2ff9e21` on 24 October 2026; a real end-to-end integration check is still required.
