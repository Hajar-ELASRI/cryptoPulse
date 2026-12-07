# CryptoPulse — moving everything to HBase (plan v2)

The teacher asked us to migrate from MongoDB to HBase completely, with no trace of MongoDB left, and to think about the business logic for the future. This plan replaces the storage part of [hadoop-hbase.md](hadoop-hbase.md) (plan v1), where MongoDB stayed as the live store.

Read sections 1 to 6 together, then your own task in section 7. The row keys are the hard part to change later, so **raise any objection to sections 3 and 4 before you start coding**. After that, change a key only by telling the team and updating this file first.

The design was checked against the code. It has not been run on a cluster yet.

## 1. What changes and what stays

```text
                          ┌─> Spark Streaming ───────────────> HBase  trades, indicators, alerts,
Collectors ─> Kafka ──────┤                                           articles, news_by_symbol, rejected
                          └─> Spark raw sink ─> HDFS raw/
                                                  │
Binance monthly archives ─────────> HDFS history/ ┤
                                                  ├─> Spark batch ───────────> HBase  trades, candles
                                                  └─> MapReduce + ImportTsv ─> HBase  candles (daily volume)

HBase trades ─> Spark replay ─> HBase  runs, indicators, alerts
HBase ─> Spring Boot API ─> React dashboard
```

| Part | Change |
|---|---|
| MongoDB | Removed: container, volume, libraries, settings, code, tests, docs |
| HBase | Becomes the only database, for live data and history |
| HDFS | Unchanged: keeps every original message and archive |
| Kafka, collectors, sentiment service | Unchanged (except the demo burst script, section 5) |
| MapReduce | Unchanged: still writes `v:quote` and `v:trades` of the daily candles |
| API | Same routes, same JSON field names. Only the repository behind them changes |
| Dashboard | Same pages. Only texts that name MongoDB change |

The sentence for the presentation: *HDFS keeps everything as it arrived, and HBase answers every question the app asks.*

## 2. The rule behind the design

HBase has no joins and no built-in secondary indexes. Rows are sorted by row key, and the only fast reads are "this exact key" and "from this key to that key". So **we list the questions first, then build each key from its question**.

| Question | Asked by | Read |
|---|---|---|
| Latest minutes of a symbol | Live page, `/api/live` | reversed scan of `indicators` |
| Minutes of a symbol in a period | Analytics page, `/api/analytics` | scan of `indicators` |
| Latest alerts, by symbol, type, severity | Alerts page, `/api/alerts` | reversed scan of `alerts` + column filter |
| Latest news and sentiment of a symbol | Sentiment page, `/api/sentiment` | reversed scan of `news_by_symbol`, then one multi-Get on `articles` |
| Which replays exist | Replay page, `/api/replay/runs` | scan of `runs` (small) |
| Results of one replay | Replay page, `/api/replay/{run_id}` | scans of `indicators` and `alerts` on that run |
| Candles of a symbol in a period | History page, `/api/history/candles` | scan of `candles` |
| Trades of a symbol in a period | History page and `replay.py` | scan of `trades` |
| The 20 minutes before this one | Spark, for the volume baseline | reversed scan of `indicators`, limit 20 |

## 3. The 8 tables

They replace 10 MongoDB collections and the 2 current HBase tables. `SYM` is a symbol such as `BTCUSDT`. `run` is `live` or `replay-<name>`. `ms` is epoch milliseconds on 13 digits. All times are UTC.

| Table | Row key | Families | Replaces |
|---|---|---|---|
| `trades` | `SYM#ms#trade_id` (12 digits) | `t` | `trades`, `trades_history` (MongoDB and HBase) |
| `indicators` | `run#SYM#yyyyMMddHHmm` | `i` | `indicators` |
| `candles` | `SYM#1h#yyyyMMddHH`, `SYM#1d#yyyyMMdd` | `p`, `v`, `a` | unchanged |
| `alerts` | `run#SYM#ms#TYPE#trade_id` | `a` | `alerts` |
| `articles` | `event_id` (`rss:…`, `reddit:…`) | `c`, `s` | `news`, `social_posts`, `sentiment` |
| `news_by_symbol` | `SYM#ms#event_id`, and `ALL#ms#event_id` | `n` | the index on `sentiment.trade_symbols` |
| `runs` | `run` | `r` | the aggregation behind `/api/replay/runs` |
| `rejected` | `topic#partition#offset` (3 and 12 digits) | `e` | `trades_rejected`, `editorial_rejected` |

`history_imports` is dropped: the files in HDFS show what was loaded, and loading a trade twice writes the same row.

### Columns

- **`trades`**, `t:` `event_id`, `source`, `price`, `quantity`, `quote_volume`, `is_buyer_maker`, `is_best_match` (archives only), `ingested_at`, `processed_at` (live only).
- **`indicators`**, `i:` `trade_count`, `base_volume`, `quote_volume`, `min_price`, `max_price`, `avg_price`, `open_price`, `close_price`, `change_pct`*, `prev_window_start`*, `updated_at`.
- **`candles`**, as in [hadoop-hbase.md](hadoop-hbase.md#5-hbase-tables), section 5. `a:*` is now counted from the HBase table `alerts`.
- **`alerts`**, `a:` `type`, `severity`, `event_time`, `window_start`, `observed_value`, `threshold`, `baseline`*, `unit`, `reason`, `ref_event_id`*, `ref_trade`*, `ref_indicator`*, `created_at`. The `ms` in the key is `event_time`. Window alerts use `000000000000` as `trade_id`.
- **`articles`**, `c:` (content) `topic`, `source`, `title`, `summary` or `text`, `url`, `event_time`, `published_at`, `ingested_at`, `stored_at`, and for Reddit `subreddit`, `score`, `num_comments`. `s:` (sentiment) `event_id`, `symbols`, `trade_symbols`, `label`, `score`, `model`, `processed_at`, `stored_at`.
- **`news_by_symbol`**, `n:` `label`, `score`. Kept small: the rest is read from `articles`.
- **`runs`**, `r:` `status` (`running`, `complete`, `failed`), `symbols`, `requested_start`, `requested_end`, `data_start`*, `data_end`*, `indicator_count`, `alert_count`, the six alert thresholds used, `started_at`, `updated_at`. The row `live` holds only the thresholds.
- **`rejected`**, `e:` `reason`, `raw`, `rejected_at`. Rows expire after 30 days (TTL).

\* can be empty, see section 5. `symbol`, `run_id` and the window come from the row key. `mode` is `live` when `run` is `live`, otherwise `replay`.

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

## 4. Which table references which

In MongoDB a reference was an `_id`. In HBase **a reference is a row key, or part of one**, so following it is one direct read.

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

**HBase does not check any of these links.** It has no foreign keys and no transaction over several rows. Our code writes the target first, then the row that points to it. If a job stops in between, it runs the batch again and writes the same keys.

A large-trade alert has no `ref_indicator` on purpose: it is raised before its minute is finished.

## 5. Rules for everyone who reads or writes HBase

1. **Values are UTF-8 text.** Decimals and floats have no exponent and no trailing zeros (`67000.1`). Times are ISO UTC (`2026-07-01T00:00:06.739Z`). Booleans are `true` or `false`. Lists are joined with commas (`BTC,ETH`).
2. **An empty value means null.** A Put only replaces the cells it contains, so a value that becomes null would keep its old cell. Always write the columns marked * in section 3, with an empty value when there is nothing. Readers turn empty or missing into null. Exception: `symbols` and `trade_symbols` are always written, and empty means an empty list.
3. **Same input, same key.** Keys never contain the current time, so running a batch twice changes nothing.
4. **Trade ids have at most 12 digits.** The demo burst script uses 16 digits today, which would stop the live job. The script gets shorter ids, and Silver rejects ids that do not fit (`invalid_trade_id`), because old messages are still in Kafka.
5. **Synthetic trades** (`source = demo-burst`) count in live indicators and alerts, which is their purpose. They are left out of candles, replays and `/api/history/trades`.
6. **The first time saved for an article wins.** RSS can give a new time to the same article after a restart, which would create a second row in `news_by_symbol`. Before writing, read `articles`: if `c:event_time` exists, reuse it; if not, write the one from the message. This also works when the sentiment arrives before its article; in that case the sentiment message also writes `c:topic` (from `source_topic`) and `c:source`.
7. **Scan limits.** `from` is included and `to` is excluded. A reversed scan includes its start row, so start it just before `to`. Search one run with the prefix `run#`, with the `#`: otherwise `replay-btc` also matches `replay-btc-2`.
8. **Python opens a new Thrift connection per batch** (`hbase.write` does it). The server closes a connection after 60 seconds without a request.

## 6. Business logic for the future

These are designed for, not built now. The point is that none of them forces us to change an existing key.

| Later we want | What we would do |
|---|---|
| Another coin | New rows with a new prefix. The allowed symbols are fixed in `MarketFilter.java` today, and would come from configuration. |
| Another exchange | The symbol part becomes `KRAKEN:BTCUSD`. Binance symbols stay as they are. |
| 5-minute candles | `SYM#5m#yyyyMMddHHmm` in `candles`. |
| Thresholds and keywords per coin | New table `assets`, key `SYM`: base and quote currency, search words, thresholds. A 100,000 USDT trade is ordinary for BTC and huge for a small coin. |
| Users, watchlists, personal alert rules | New tables with the user first in the key: `user_id#SYM`, `user_id#SYM#TYPE`. |
| Compare sentiment and price | Hourly sentiment cells in `candles`. An observed association, not a cause. |
| Compare two sets of thresholds | Already possible: each replay saves its thresholds in `runs`. |

## 7. Tasks

Branch names follow [branching.md](branching.md). Each PR removes MongoDB from the files it touches, including their tests and comments.

### Hajar — infrastructure, tables, history loading

Branches: `feature/infra-hbase-tables`, `feature/ingestion-hdfs-only`, then `feature/infra-remove-mongo`.

1. `hbase/init/tables.rb`: create the 8 tables, with their own splits and TTL. `trades` and `candles` keep the splits `BTCUSDT` and `ETHUSDT`; the others start with one region. `hadoop-init.sh` prints only `trades_history` and `candles` today: list all 8.
2. Compose: HDFS, ZooKeeper and HBase start by default. Only YARN (`resourcemanager`, `nodemanager`) stays in an optional profile. `api` and the Spark jobs wait for `hadoop-init` and `hbase-thrift`. Add a health check to `hbase-regionserver`.
3. `historical_loader.py`: HDFS only. Remove the MongoDB import, `history_imports` and `HISTORY_MONGO_WRITES`. `history_status.py` reports what is in HDFS.
4. `scripts/demo_burst.py`: ids of at most 12 digits, still far above Binance ids.
5. `verify_ingestion.py`: replace the `mongo` check with a check of the 8 tables.
6. Last PR, once Ali's and Mossab's are merged: remove the `mongo` and `mongo-init` services, the `mongo-data` volume, `mongo-init.js`, `pymongo`, the `MONGO_*` settings in `.env.example`, and the mentions in `history_download.py` and `hadoop/hadoop.env`.
7. Docs: `README.md`, `ingestion-operations.md`, `validation-ingestion.md`, `project-context.md`, `plan-travail.md`.

Done when: a plain `docker compose up -d` gives a healthy HBase with the 8 tables, and one month of BTCUSDT is in HDFS.

### Ali — Spark jobs

Branches: `feature/spark-hbase-sink`, then `feature/spark-hbase-replay`.

1. `hbase.py`: keys for the new tables and the encodings of section 5. Today `encode(None)` gives `"None"`, and dates and lists are not in the agreed format.
2. New `hbase_sink.py` instead of `mongo_sink.py`, used by `trades_stream`, `indicators_stream` and `editorial_stream`. Write order: `trades` before large-trade `alerts`, `indicators` before window `alerts`, `articles` before `news_by_symbol`. If an article's symbols change, delete its old index rows.
3. `silver.py`: reject trade ids and times that do not fit the key. `gold.large_trade_alerts` must also return `trade_id`.
4. `context_rows`: reversed scan of `indicators`, strictly before the new window. Otherwise a retried batch reads its own result.
5. `replay.py`: read `trades` only (remove `--source`), check the run name, delete the old rows of the run, and keep `runs` up to date. The live jobs write the `live` row of `runs` when they start.
6. `history_load` writes `trades`, with `source`. `candles` leaves out synthetic trades and counts alerts from HBase: scan one minute past the end, then filter on `window_start`, because a window alert is dated at the end of its minute.
7. Remove `pymongo` from the Spark image. Update the tests, `contracts.md` and `spark-operations.md`.

Done when: the three live jobs fill their tables, running a batch twice changes no row count, and a replay appears in `runs` as `complete`.

### Mossab — API

Branch: `feature/api-hbase`.

1. `MarketRepository` and `MarketService` read HBase. Same routes, same JSON field names, same errors (`400`, `503`). Reuse the connection of `HistoryConfiguration`, and remove the `API_HBASE_ENABLED` switch: HBase is always needed.
2. `type`, `severity` and `label` are server-side column filters, with `filterIfMissing(true)`.
3. `/api/alerts` and `/api/replay/{run_id}` (indicators and alerts) without a symbol: one scan per symbol, merged by time. Read `(page + 1) × limit` rows per symbol, then skip. Lower the maximum `page`: 10,000 pages of 500 rows will not fit in the 5-second timeout. The dashboard asks for pages 0 to 19, so keep at least those.
4. `/api/sentiment`: scan `news_by_symbol` (`ALL` without a symbol), then one multi-Get on `articles`.
5. `/api/replay/runs`: read `runs`, without the `live` row. `start` and `end` are `data_start` and `data_end`, newest `start` first as today. Add `status` to the response, so the page can show a replay that is still running.
6. `/api/history/trades` reads `trades` and leaves out synthetic trades.
7. Readiness checks HBase instead of MongoDB. Remove the MongoDB starter, the `org.bson` types, `MongoIntegrationTest` and `scripts/api-demo.js`. Update the tests and `docs/api.md`.

Done when: every page of the dashboard works on the real API, and `mvn verify` passes.

### Mohammed — dashboard, data map, demo

Branches: `feature/dashboard-hbase`, `docs/hbase-data-map`.

1. Landing page ("How the data moves"), comments and `dashboard/README.md`: HBase instead of MongoDB. Also the texts that say `trades_history` or "collection" in the pages (`History.jsx` shows the old table name): the check in section 10 does not find those. Replay page: show `status`.
2. New data map from sections 3 and 4: the 8 tables, their keys, and the links with the field names on the arrows. It replaces `data-map.svg` and the `docs/data-map/` folder, and stays the centre of the talk.
3. Rewrite `mohammed-qui-pointe-vers-quoi.md`: follow one trade through Kafka, HDFS, `trades` and its alert, with real values. Prepare the "why" table of section 3.
4. `docs/demo.md`: replace the MongoDB steps with `hbase shell`, for example `scan 'alerts', {STARTROW => 'live#BTCUSDT$', STOPROW => 'live#BTCUSDT#', REVERSED => true, LIMIT => 3}` (`$` is the character just after `#`), then `get 'trades', '<ref_trade>'`. Check each command on the real cluster.
5. Fallback: there is no second database any more. Prepare screenshots, and the dashboard's demo mode (`VITE_USE_MOCKS`), clearly presented as demo data.
6. Remaining docs: `dashboard-api-needs.md`, `dashboard-api-review.md`, and the briefs in `docs/team/`.

Done when: the demo runs once from start to finish on the laptop used on the day.

## 8. Order of work

| Step | What | Who | Waits for |
|---|---|---|---|
| 1 | Agree on sections 3 to 5 | everyone | — |
| 2 | Tables and Compose | Hajar | 1 |
| 3 | Live jobs, history and candles on HBase | Ali | 1 (code), 2 (real test) |
| 4 | API on HBase | Mossab | 1 (code), 3 (real data) |
| 5 | Data map, texts, demo script | Mohammed | 1 |
| 6 | Full run on one machine, section 9 | Hajar or Mohammed, with everyone | 2, 3, 4 |
| 7 | Remove the MongoDB services and the last mentions | Hajar, then everyone | 6 |
| 8 | Rehearsal | everyone | 7 |

Steps 3, 4 and 5 can be coded at the same time. **Merge the Spark and API PRs on the same day**: in between, the jobs write to HBase while the API still reads MongoDB.

## 9. Switching over

Nothing is copied from MongoDB. History comes back from HDFS, and recent live data from Kafka.

1. Stop the Spark jobs.
2. Start HDFS and HBase, and run `hadoop-init`.
3. Delete **only** the checkpoints `silver-trades`, `gold-indicators` and `editorial`, so these jobs read Kafka again from the start. **Never delete the `raw-*` checkpoints or the whole `spark-checkpoints` volume**: the raw job would skip batches and lose messages in HDFS without an error.
4. Start the Spark jobs. Live data goes back only as far as Kafka keeps it (7 days by default, we set nothing else).
5. Run `history_load`, the MapReduce job, then `candles`. A month of BTCUSDT is expected to take more than an hour, so do it well before the demo. For live periods older than what Kafka still has, use `candles --no-alerts`, so that the alert counts are not replaced by 0.
6. Run the demo replays again with `replay.py`: old runs are not copied.
7. Check the points below, then drop the old HBase table `trades_history`.
8. Delete the `mongo-data` volume only after step 7 of section 8. This permanently loses the live indicators, alerts and articles that are older than what Kafka keeps, so ask the team first.

Checks:

- Each page shows data, and `/actuator/health` is `UP`.
- For a few trades present both live and in an archive, there is one row in `trades`, not two. This depends on both sources giving the same millisecond.
- For one alert, `get 'trades', '<ref_trade>'` returns the trade.
- The same replay run twice gives the same counts.
- The laptop has enough memory with everything running. The Hadoop image is amd64 only, so it is slower on Apple silicon.

## 10. "No trace" check

After step 7 this must print nothing:

```bash
git grep -ilE 'mongo|bson'
```

That includes this file and `hadoop-hbase.md`: in the last PR, the final tables and links move to `contracts.md`, and both plans are deleted. Links to them in code comments then point to `contracts.md`. The Git history keeps the old version, which is normal.

## 11. Known limits

- If HBase is down, the whole dashboard is down.
- Archived months of `trades`, and most of `candles`, can be rebuilt from HDFS. Live trades that are not in a monthly archive yet, `articles`, `indicators` and `alerts` have no rebuild job yet, even though their original messages are in HDFS.
- A replay of a period can change once the archive of that period is loaded, because the live stream may have missed trades.
- A replay stopped by force stays `running` in `runs`. `updated_at` shows that it is no longer moving.
