# CryptoPulse — HDFS, MapReduce and HBase (plan v1)

> **Storage plan replaced.** MongoDB is being removed and HBase becomes the only database: follow [hbase-only.md](hbase-only.md) for the tables, links and tasks. The HDFS layout (section 4), the `candles` table (section 5) and the MapReduce job below still apply.

This is the plan for adding the Hadoop part of the course (HDFS, MapReduce on YARN, HBase) to CryptoPulse. Nothing that works today is replaced. The new pieces form a **batch layer** next to the existing streaming pipeline (a Lambda architecture). Read sections 1–6 together, then your own task in section 8.

The decisions below were reviewed before being written down. Change one only by announcing it to the team and updating this file first, the same rule as `contracts.md`.

## 1. Architecture

```text
                          ┌─> Spark Streaming ──> MongoDB (live: trades, indicators, alerts, news, sentiment)   unchanged
Collectors ─> Kafka ──────┤
                          └─> Spark raw sink ───> HDFS /cryptopulse/raw/...                                    NEW
Binance monthly archives ───────────────────────> HDFS /cryptopulse/history/...                                NEW (was Mongo trades_history)
                                                     │
                     ┌───────────────────────────────┼──────────────────────────────┐
                     v                               v                              v
          Spark batch: load history        Spark batch: candles          MapReduce on YARN: daily volume
                     │                               │                              │ (ImportTsv)
                     v                               v                              v
              HBase trades_history            HBase candles  <──────────────────────┘
                     │                               │
          replay.py (range scan)          Spring API /api/history ──> React "History" page
```

## 2. Who holds what

| Store | Role | Holds | Rule |
|---|---|---|---|
| Kafka | Transport | Raw events for a few days | Unchanged |
| **HDFS** | **Source of truth** | Every raw event, Binance archives, MapReduce output | Append-only; never edited |
| **HBase** | Long history, queried by symbol + time range | `trades_history`, `candles` | Rebuilt from HDFS at any time |
| MongoDB | Live serving store | `trades`, `indicators`, `alerts`, `news`, `social_posts`, `sentiment`, … | Unchanged, except `trades_history` leaves (section 7) |

The sentence for the presentation: *HDFS keeps everything as it arrived, HBase answers "this symbol between these two dates" over millions of rows, MongoDB serves the live app.*

## 3. Conventions (apply everywhere)

- **Time:** UTC everywhere, including dates inside HDFS paths and HBase row keys.
- **Numbers in HBase:** UTF-8 decimal strings (`"67000.10"`), as in Kafka; never binary floats.
- **Row key parts:** separated by `#`. Epoch milliseconds padded to **13 digits**, `trade_id` padded to **12 digits**, so byte order equals time order.
- **Symbols:** upper case (`BTCUSDT`).

## 4. HDFS layout

NameNode: `hdfs://namenode:8020`. Web UI: http://localhost:9870.

| Path | Format | Written by | Owner |
|---|---|---|---|
| `/cryptopulse/raw/trades/date=YYYY-MM-DD/symbol=SYM/` | Parquet: `event_id`, `topic`, `partition`, `offset`, `kafka_time`, `raw` (JSON string) | Spark `raw_stream` job | Ali |
| `/cryptopulse/raw/news/date=YYYY-MM-DD/` | same columns | Spark `raw_stream` job | Ali |
| `/cryptopulse/raw/social/date=YYYY-MM-DD/` | same columns | Spark `raw_stream` job | Ali |
| `/cryptopulse/raw/sentiment/date=YYYY-MM-DD/` | same columns | Spark `raw_stream` job | Ali |
| `/cryptopulse/history/archives/SYM-trades-YYYY-MM.zip` | Binance archive, as downloaded | `historical_loader.py` | Hajar |
| `/cryptopulse/history/csv/symbol=SYM/SYM-trades-YYYY-MM.csv.gz` | Binance CSV, gzip (MapReduce input) | `historical_loader.py` | Hajar |
| `/cryptopulse/history/trades/symbol=SYM/month=YYYY-MM/` | Parquet, typed trades | Spark `history_load` job | Ali |
| `/cryptopulse/mapreduce/daily_volume/run=YYYYMMDDHHMM/` | TSV `SYM#1d#yyyyMMdd<TAB>quote<TAB>count` | MapReduce job | Mossab |
| `/hbase` | HBase data files | HBase | Hajar |

Why the `date=` / `symbol=` folders: a query on one day or one symbol only reads that folder (partition pruning). Why `raw` keeps the original JSON: we can always re-run Silver on it.

The raw sink triggers **every 2 minutes**, so HDFS gets fewer, bigger files (the small-files problem: every file costs NameNode memory).

## 5. HBase tables

Master UI: http://localhost:16010. Thrift (used by Python): `hbase-thrift:9090`. ZooKeeper (used by Java): `zookeeper:2181`.

HBase has no joins and no secondary indexes, so **the row key is designed from the query**. Both tables are queried as "one symbol, a time range", so both keys start with the symbol, then time.

### `trades_history`

| | |
|---|---|
| Row key | `SYM#<epoch_ms 13 digits>#<trade_id 12 digits>` e.g. `BTCUSDT#1782864006739#000123456789` (2026-07-01T00:00:06.739Z) |
| Column family `t` | `t:price`, `t:quantity`, `t:quote_volume`, `t:is_buyer_maker`, `t:is_best_match`, `t:event_id` |
| Pre-split | split points `BTCUSDT`, `ETHUSDT` (one region per symbol from the start) |
| Main query | scan `start = SYM#<t0>`, `stop = SYM#<t1>` |

Why no salting: a random prefix would spread writes but break the time-range scan, which is our only query. Writes are batch loads, so one busy region per symbol is acceptable. `trade_id` is in the key so two trades in the same millisecond do not overwrite each other.

### `candles`

| | |
|---|---|
| Row key | `SYM#1h#yyyyMMddHH` or `SYM#1d#yyyyMMdd` e.g. `BTCUSDT#1h#2026070113` |
| Family `p` (price) | `p:open`, `p:high`, `p:low`, `p:close` |
| Family `v` (volume) | `v:base`, `v:quote`, `v:trades` |
| Family `a` (alerts) | `a:volume_spike`, `a:price_move`, `a:large_trade` (counts of **live** alerts only, `run_id = live`) |
| Pre-split | `BTCUSDT`, `ETHUSDT` |
| Main query | scan `SYM#1h#<from>` → `SYM#1h#<to>` |

Three families is the maximum HBase recommends. We keep three because they are read separately (price chart, volume chart, alert markers) and HBase stores each family in its own files.

**One writer per column:**

| Columns | Rows | Writer |
|---|---|---|
| `v:quote`, `v:trades` | `1d` | MapReduce + ImportTsv (Mossab) |
| everything else in `p` and `v` | `1h` and `1d` | Spark `candles` job (Ali) |
| `a:*` | `1h` and `1d` | Spark `candles` job, counted from Mongo `alerts` (Ali) |

Candles are computed **from HDFS trades** (history Parquet + raw trades parsed by `silver.parse_trades`), not from Mongo `indicators`: HDFS is the source of truth, and minutes without trades would otherwise give wrong hourly values.

## 6. Data map: what references what

This is the table to know for the presentation.

| From | Field / key | Points to | Kind of link |
|---|---|---|---|
| Kafka `crypto-trades` message | key = `event_id` | Mongo `trades._id` | same value |
| HDFS `raw/trades` | `event_id` column | Mongo `trades._id`, Kafka key | same value |
| HDFS `raw/trades` | `topic`/`partition`/`offset` | Mongo `trades_rejected._id` (`topic:partition:offset`) | same value |
| HBase `trades_history` | `t:event_id`, and `trade_id` inside the row key | Binance trade `binance:SYM:trade_id` | same value |
| HBase `trades_history` row key prefix `SYM#` | | HDFS folder `symbol=SYM/` | same split in two systems |
| HBase `candles` `SYM#1h#yyyyMMddHH` | | the 60 Mongo `indicators` with `run_id=live`, `symbol=SYM`, `window_start` in that hour | same period, computed independently (useful as a cross-check) |
| HBase `candles` `a:*` | | Mongo `alerts` with `run_id=live`, `symbol`, and the minute they are about (`window_start`) in the period | count |
| HBase `candles` `v:quote` (`1d`) | | HDFS `mapreduce/daily_volume/` line with the same key | loaded by ImportTsv |
| Mongo `alerts.ref_event_id` | | Mongo `trades._id` | reference |
| Mongo `sentiment.source_event_id` | | Mongo `news._id` or `social_posts._id` | reference |
| Mongo `sentiment.trade_symbols` | | Mongo `indicators.symbol`, HBase row key prefix | same value |
| Mongo `indicators.run_id` (`replay-…`) | | built from HBase `trades_history` by `replay.py --source hbase` | derived |

The contrast to explain: **MongoDB links documents by `_id` and the application follows the reference. HBase puts the access path into the row key and duplicates data, so that every read is one scan.**

## 7. Moving `trades_history` out of MongoDB (in stages)

1. `historical_loader.py` writes archives and CSV to HDFS (Mongo writes still on).
2. Spark `history_load` fills HDFS Parquet and HBase `trades_history`.
3. `replay.py --source mongo|hbase` (default `mongo`). Run the same replay with both sources under two run ids and compare indicator and alert counts and a few values.
4. When they match: default becomes `hbase`, the loader stops writing Mongo, and the Mongo collection is dropped. Update `contracts.md`, `demo.md`, `spark-operations.md`, `ingestion-operations.md`.
5. Demo fallback if HBase is down: `--source mongo` stays available until the presentation is over (keep a Mongo copy of the demo period).

## 8. Tasks

Branch names follow [branching.md](branching.md). A new area, `batch`, is used for MapReduce.

### Hajar — Hadoop/HBase infrastructure and history ingestion

Branches: `feature/infra-hadoop-hbase`, then `feature/ingestion-history-hdfs`.

1. Compose profile `hadoop` with: `namenode`, `datanode`, `resourcemanager`, `nodemanager` (image `apache/hadoop:3.4.x`; check it runs on the team's Macs, arm64), `zookeeper` (official `zookeeper:3.9`), `hbase-master`, `hbase-regionserver`, `hbase-thrift`.
2. HBase image: `hbase/Dockerfile` built from the latest `hbase-2.5.x-hadoop3-bin`, with `hbase.rootdir=hdfs://namenode:8020/hbase`, ZooKeeper `zookeeper:2181`, Thrift server on 9090. HBase stored on HDFS is part of the demo.
3. Init service `hadoop-init`: creates the HDFS folders in section 4, and the two HBase tables with their families and pre-splits (section 5). Idempotent (re-running changes nothing).
4. Volumes for NameNode, DataNode and ZooKeeper data. Host ports: 9870 (HDFS), 8088 (YARN), 16010 (HBase master).
5. `historical_loader.py`: after download, put the `.zip` in `history/archives/` and a `.csv.gz` copy in `history/csv/symbol=SYM/`. Keep the existing resume and checkpoint logic; add a flag to turn Mongo writes off (stage 4 of section 7).
6. Extend `scripts/verify_ingestion.py` (`verify` profile): HDFS reachable, folders exist, HBase tables exist, Thrift answers.
7. Runbook: update `docs/ingestion-operations.md` (start, stop, reset HDFS/HBase).

Done when: `docker compose --profile hadoop up -d` gives a healthy HDFS, YARN and HBase; `hadoop-init` creates everything; one month of BTCUSDT is in `history/archives` and `history/csv`.

### Ali — Spark jobs for HDFS and HBase

Branches: `feature/spark-hdfs-raw`, `feature/spark-hbase-history`, `feature/spark-candles`.

1. Add `happybase` to the Spark image. HBase writes use `table.batch()` from the driver (`toLocalIterator`), not `foreachPartition`: the Spark worker runs the plain `apache/spark` image, without happybase or our package. Batch jobs run with `--master 'local[2]'`, like the replay.
2. New job `jobs/raw_stream.py` (service `spark-raw`): Kafka (all four topics) → HDFS `raw/...` Parquet, partitioned as in section 4, trigger 2 minutes, checkpoint in the existing volume.
3. New batch job `jobs/history_load.py`: HDFS `history/csv` → `history/trades` Parquet → HBase `trades_history` (row key and columns of section 5). Re-running gives the same rows.
4. New batch job `jobs/candles.py --interval 1h|1d --start --end`: HDFS trades → HBase `candles` `p:*` and `v:*` (except the MapReduce columns), plus `a:*` counted from Mongo `alerts` (`run_id=live`). Reuse `silver.parse_trades`.
5. `replay.py --source mongo|hbase`: HBase range scan in the driver (same chunking as today). Run the comparison in section 7 and write down the result.
6. Tests in `tests/spark/` for the row-key builder (padding, sort order) and candle values on a hand-computed example.
7. Update `contracts.md` (HDFS paths, HBase tables) and `spark-operations.md` (how to run the three jobs).

Done when: raw files appear in HDFS for all topics; one month of history is in HBase; `candles` has `1h` and `1d` rows; both replay sources give the same counts.

Depends on: Hajar's step 1–3 for integration (code and unit tests can start before).

### Mossab — MapReduce job and HBase API

Branches: `feature/batch-mapreduce-daily-volume`, then `feature/api-history`.

1. MapReduce with Hadoop Streaming (Python) in `batch/mapreduce/`: `mapper.py` reads Binance CSV lines from `history/csv`, emits `SYM#1d#yyyyMMdd<TAB>quote_volume<TAB>1`; `reducer.py` sums volume and count. Run on YARN; output in `mapreduce/daily_volume/run=.../`.
2. Load the output into HBase `candles` (`v:quote`, `v:trades`) with `ImportTsv` in direct-put mode (`-Dimporttsv.columns=HBASE_ROW_KEY,v:quote,v:trades`). ImportTsv is itself a MapReduce job and runs on YARN.
3. A script `batch/run_daily_volume.sh` that runs both steps, and a test of mapper/reducer on a few CSV lines (no cluster needed).
4. API: add `hbase-client` 2.5.x to `backend/`, connection through ZooKeeper `zookeeper:2181` (the API must run inside Compose: HBase advertises container hostnames).
5. Routes:
   - `GET /api/history/candles?symbol&interval=1h|1d&from&to` → scan `candles`, oldest first.
   - `GET /api/history/trades?symbol&from&to&limit` → scan `trades_history`, limit ≤ 500.
   Same JSON rules as today (decimals as strings, ISO UTC dates, `400`/`503` errors).
6. HBase health indicator in `/actuator/health`, tests, and `docs/api.md` update.

Done when: the job runs on YARN (visible at http://localhost:8088), daily `v:quote` values match the sum of the CSV by hand for one day, and both routes return data.

### Mohammed — Dashboard, data-map diagram and demo

Branches: `feature/dashboard-history`, `docs/demo-hadoop-hbase`.

1. New page `/app/history`: symbol, interval (`1h`/`1d`) and period pickers; candle or line chart from `/api/history/candles`, volume bars, alert markers from `a:*`; small table of trades from `/api/history/trades`. Add mock fixtures in the same shape first so you can start right away.
2. Landing page: add HDFS, HBase and MapReduce to "How the data moves".
3. **Data-map diagram** for the presentation (`docs/data-map.png` or `.svg`): every store, every collection/table/folder, and the links in section 6 with the field names on the arrows. This is what the teacher looked at last time; make it the centre of the talk.
4. Update `docs/demo.md` with a Hadoop part: HDFS UI and a `raw` partition, the YARN UI with the finished MapReduce job, `hbase shell` `scan 'candles', {STARTROW => 'BTCUSDT#1d#2026070', LIMIT => 5}`, the History page, replay `--source hbase`. Add fallback screenshots.
5. Prepare the answers for "which one refers to which": walk section 6 with real values (one `event_id` followed from Kafka to Mongo, HDFS and HBase).

Done when: the History page works on the real API, the diagram matches section 6, and the demo runs end to end once.

## 9. Order of work

| Step | What | Who | Blocks |
|---|---|---|---|
| 1 | This plan agreed | everyone | everything |
| 2 | Hadoop/HBase containers + `hadoop-init` | Hajar | integration of steps 3–5 |
| 3 | History in HDFS; raw sink; HBase `trades_history` | Hajar, Ali | 4, 5 |
| 4 | `candles` (Spark) and daily volume (MapReduce) | Ali, Mossab | 5 |
| 5 | `/api/history` and History page | Mossab, Mohammed | demo |
| 6 | Replay comparison, drop Mongo `trades_history` | Ali, Hajar | — |
| 7 | Data-map diagram, demo rehearsal | Mohammed + everyone | — |

Steps 3–5 can be coded in parallel against this document and mocks; only the integration waits for step 2.

## 10. Open points

- Confirm with the teacher that HDFS, MapReduce and HBase are all expected (assumed here).
- Check that `apache/hadoop:3.4.x` and the HBase image start on every team machine. Started and checked on Windows (amd64) with `apache/hadoop:3.4.3` and HBase 2.5.16. The Hadoop image exists for amd64 only: Compose pins `platform: linux/amd64`, and Macs with Apple silicon run it under Rosetta (slower, still to be tried on a team Mac). Runbook: [ingestion-operations.md](ingestion-operations.md#hadoop-et-hbase-profil-hadoop).
- Volume of history to load for the demo (one month is enough to show scans; more if time allows).
