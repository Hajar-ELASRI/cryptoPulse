# Demo procedure (draft, Mohammed)

> **HBase only** ([hbase-only.md](hbase-only.md)). This guide describes the system once the Spark, API and infrastructure changes of that plan are merged. The HBase shell commands were tried on temporary tables; the full run has **not** been done yet.

Goal: show the full flow from raw events to an explained alert on the dashboard, in about 10 minutes, with a fallback if an external source is down. It uses what is on `main`: Hajar's ingestion, Ali's Spark jobs, Mossab's API and the dashboard.

## 0. Before the presentation (the day before)

1. `docker compose up --build -d` (Kafka, HDFS, HBase, Spark, collectors), plus `docker compose --profile hadoop up -d` for YARN: see `README.md`.
2. Make sure July 2026 BTCUSDT is loaded: archives in HDFS (`docs/ingestion-operations.md`), then `history_load`, the MapReduce job and `candles` (`docs/spark-operations.md`). A full month takes more than an hour.
3. Prepare the reproducible replay (same result every time, see `docs/spark-operations.md`):
   ```sh
   docker compose --profile spark run --rm --no-deps spark-trades /opt/spark/bin/spark-submit \
     --master 'local[2]' --conf spark.sql.shuffle.partitions=4 \
     /opt/cryptopulse/cryptopulse_spark/jobs/replay.py \
     --run-id replay-btc-demo --symbols BTCUSDT --start 2026-07-01T00:00:00Z --end 2026-07-01T06:00:00Z
   ```
4. Start the live jobs at least 25 minutes before the talk, so the 20-minute warm-up of `VOLUME_SPIKE` is over:
   ```sh
   docker compose --profile spark up -d spark-trades
   docker compose --profile spark up -d spark-indicators
   ```
5. Start the API (`docs/api.md`) and check it, then the dashboard on the real API:
   ```sh
   docker compose up --build -d api
   curl http://localhost:8081/actuator/health
   cd dashboard
   VITE_USE_MOCKS=false npm run dev    # PowerShell: $env:VITE_USE_MOCKS='false'; npm run dev
   ```
   Open http://localhost:5173: the top bar must say "API online" and the demo badge must be gone.
6. Take screenshots of each view as a fallback.

## 1. Script

| Step | Show | Say |
|---|---|---|
| 1 | Landing page (`/`): live price, then "How the data moves" | Sources → Kafka → Spark → HBase → API → dashboard, with HDFS keeping everything. |
| 2 | A raw `crypto-trades` message, then the same trade with `get 'trades', '<row key>'` | Before/after: types, dedup, `quote_volume`, and a row key built from symbol, time and trade id. |
| 3 | **Live** | One row per symbol and minute; change is close vs previous close; ~2 min delay because of the watermark. |
| 4 | Run the burst (below), then **Alerts** two minutes later, filter on a type | Each alert shows observed value, threshold, baseline and the reason sentence; thresholds are demo settings. Say that the burst is synthetic. |
| 5 | **Sentiment** | Score/label per article, linked pair, “observed correlation, not cause”, VADER limits. |
| 6 | **Analytics**, choose a period | Same indicators over a period, alerts on the chart. |
| 7 | **Replay** → `replay-btc-demo` (status `complete`) | Same rules on history, separated by the run at the start of the row key; re-running gives identical results. |
| 8 | Hadoop part (section 4) | HDFS keeps everything, MapReduce and Spark aggregate it, HBase answers every read of the app. |
| 9 | Data map (`docs/data-map.svg`) | Follow one trade to its alert ([fiche](team/mohammed-qui-pointe-vers-quoi.md)). |

## 2. Fallbacks

There is no second database: if HBase is down, every page of the real API is down.

| Problem | Fallback |
|---|---|
| Binance / RSS unreachable | Use **Replay**, **History** and Analytics on an earlier period (already in HBase). |
| API or HBase down | Restart the dashboard with `VITE_USE_MOCKS=true`: synthetic fixtures, clearly badged **Demo data**. Say that they are demo data. |
| Everything down | Screenshots in `docs/demo-screenshots/`. Pictures 1 to 6 date from 24 October 2026, before the move to HBase. |

## 3. Live alert on stage (synthetic burst)

`scripts/demo_burst.py` publishes a few synthetic trades to `crypto-trades`, priced at the latest close and marked `source: "demo-burst"`, so they can never be mistaken for Binance trades:

```sh
docker compose run --rm --build --no-deps binance-collector python -m scripts.demo_burst --symbol BTCUSDT --volume-factor 3
```

- Default: 3 large trades of 150k, 150k and 250k USDT, giving 2 `LARGE_TRADE` warnings and 1 critical.
- `--volume-factor 3` adds 3x the 20-minute mean volume, giving a `VOLUME_SPIKE` (needs 20 minutes of live data first).
- No `PRICE_MOVE` is faked: the price stays at the last close.
- Alerts show up about 2 minutes later (end of the minute plus the Spark watermark).

No clean-up is needed: synthetic trades are left out of candles, replays and the History page. Alerts computed from the burst stay in `alerts` and read as normal alerts, so mention the burst when showing them.

## 4. Hadoop part (HDFS, MapReduce, HBase)

Plan and owners: [hbase-only.md](hbase-only.md). Start the cluster the day before and check that `hadoop-init` finished. History covers July 2026 (BTCUSDT, ETHUSDT).

| Step | Show | Say |
|---|---|---|
| H1 | HDFS UI http://localhost:9870 → *Utilities* → *Browse the file system* → `/cryptopulse/raw/trades/date=<day of the live run>/symbol=BTCUSDT/` | Every raw Kafka event is kept here as it arrived, append-only. The `date=` and `symbol=` folders let a query read only one day and one symbol. A file every 2 minutes, not every second (small-files problem). |
| H2 | YARN UI http://localhost:8088 → *Applications* → the finished `daily_volume` job and the `ImportTsv` job | MapReduce reads the Binance CSV in `history/csv`, sums quote volume and trades per symbol and day, then ImportTsv (a MapReduce job too) loads the result into HBase. |
| H3 | `docker compose exec hbase-master hbase shell`, then `scan 'candles', {STARTROW => 'BTCUSDT#1d#2026070', LIMIT => 5}` | Row key = symbol, interval, date. Rows are sorted by key, so "BTC, daily, July" is one contiguous scan. Families `p` (price), `v` (volume), `a` (alerts) are stored separately. |
| H4 | Dashboard **History** (`/app/history`), BTC, 1 hour, then 1 day; click a candle | The page shows the scan it asks for (`scan candles BTCUSDT#1h#…`). Clicking a candle reads its trades from `trades`, with their row keys. |
| H5 | Follow an alert to its trade (commands below) | A reference is a row key: one direct read, no join. |
| H6 | Replay from HBase (command below), then **Replay** in the dashboard | The replay reads `trades` and writes under its own run; `runs` shows its status. |
| H7 | Data map | One trade followed through Kafka, HDFS and HBase. |

In `hbase shell` (`$` is the character just after `#`, so this reads the newest BTC rows backwards):

```text
scan 'alerts', {STARTROW => 'live#BTCUSDT$', STOPROW => 'live#BTCUSDT#', REVERSED => true, LIMIT => 3}
get 'trades', '<value of a:ref_trade>'
scan 'indicators', {STARTROW => 'live#BTCUSDT$', STOPROW => 'live#BTCUSDT#', REVERSED => true, LIMIT => 3}
scan 'news_by_symbol', {STARTROW => 'BTCUSDT$', STOPROW => 'BTCUSDT#', REVERSED => true, LIMIT => 3}
scan 'runs'
```

```sh
docker compose --profile spark run --rm --no-deps spark-trades /opt/spark/bin/spark-submit --master 'local[2]' --conf spark.sql.shuffle.partitions=4 /opt/cryptopulse/cryptopulse_spark/jobs/replay.py --run-id replay-btc-demo --symbols BTCUSDT --start 2026-07-01T00:00:00Z --end 2026-07-01T06:00:00Z
```

Dashboard on the real API: the History page needs Mossab's `/api/history/candles` and `/api/history/trades` (the API runs inside Compose, since HBase advertises container host names).

### Fallback screenshots to take the day before

Save them in `docs/demo-screenshots/` next to the others:

- `7-hdfs-raw.jpg`: HDFS browser on a `raw/trades` partition
- `8-yarn-jobs.jpg`: YARN applications list with both jobs finished
- `9-hbase-scan.jpg`: the `scan 'candles'` output in `hbase shell`
- `10-history.jpg`: History page, BTC hourly, a candle selected with its trades
- `11-data-map.png`: export of `docs/data-map.svg`
