# CryptoPulse — Spark pipeline (Ali)

Contracts for the output collections are in [`contracts.md`](contracts.md#spark-output-contracts-proposed-v1-ali).

## Silver trades job

`spark/cryptopulse_spark/jobs/trades_stream.py` reads `crypto-trades` from Kafka and writes MongoDB `trades` (valid, deduplicated, enriched) and `trades_rejected` (quarantine with reason and raw message).

| Step | Where |
|---|---|
| Explicit schema, decimal and UTC conversion, validation reasons | `silver.parse_trades` |
| Deduplication by `event_id` within a watermark (default 10 minutes) | `silver.deduplicate` |
| `quote_volume = price × quantity`, `window_start`, `processed_at` | `silver.silver_trades` |
| Quarantine rows | `silver.rejected_trades` |
| Idempotent bulk upserts on `_id` | `mongo_sink` |

Worked example: price `65000.50` × quantity `0.02` gives `quote_volume = 1300.01` USDT (exact, `Decimal128`).

Prices and quantities are cast to `DECIMAL(18,8)`. A value with more than 8 decimals is rounded and one above 10 digits before the point is rejected as `invalid_price` / `invalid_quantity`.

### Run

```sh
docker compose up -d --build kafka-init mongo-init spark-worker binance-collector
docker compose --profile spark up -d --build spark-trades
docker compose logs -f spark-trades
```

The first start downloads the Kafka connector jar into the `spark-ivy` volume. Spark UI: `http://localhost:8080` (port can be overridden locally, see below). To drain the topic and stop, append `--once` to the command (`docker compose --profile spark run --rm spark-trades <spark-submit command> ... trades_stream.py --once`).

Checkpoints live in the `spark-checkpoints` volume under `silver-trades`. Restarting resumes from the checkpoint; to reprocess from the beginning, stop the job and remove that checkpoint directory.

Inspect results:

```sh
docker compose exec mongo mongosh --quiet crypto_pulse --eval 'db.trades.find().sort({event_time:-1}).limit(3)'
docker compose exec mongo mongosh --quiet crypto_pulse --eval 'db.trades_rejected.find().limit(3)'
```

Run `docker compose up mongo-init` again once after pulling this change so `trades_rejected` exists.

## Gold: indicators, alerts and replay

| Piece | Where |
|---|---|
| One-minute aggregates per symbol (count, base/quote volume, min/max/avg, open/close) | `gold.minute_aggregates` |
| `change_pct`, previous window, 20-window volume baseline and ratio | `gold.add_context` |
| `VOLUME_SPIKE`, `PRICE_MOVE` alerts | `gold.window_alerts` |
| `LARGE_TRADE` alerts (written by the Silver job on every valid trade) | `gold.large_trade_alerts` |
| Live job, Kafka -> `indicators` | `jobs/indicators_stream.py` (service `spark-indicators`) |
| Replay of `trades_history` | `jobs/replay.py` |

Both modes call `mongo_sink.process_windows`, which reads up to 20 earlier windows of the same run from `indicators` and applies the same functions, so live and replay follow identical rules.

Worked example (one minute): trades 100 × 1, 102 × 2, 98 × 1 give `trade_count 3`, `base_volume 4`, `quote_volume 402`, min 98, max 102, `avg_price 100`, open 100, close 98. If the previous close was 100 the next minute closing at 101 has `change_pct = 100 × (101 − 100) / 100 = 1.0`. If the previous 20 minutes averaged 1,000 USDT and this minute traded 3,000 USDT, the ratio is 3.0 and a `VOLUME_SPIKE` is raised (threshold 2.0).

Thresholds are environment variables with demo defaults: `ALERT_VOLUME_SPIKE_FACTOR=2.0`, `ALERT_VOLUME_LOOKBACK_MINUTES=20`, `ALERT_WARMUP_MINUTES=20`, `ALERT_PRICE_MOVE_PCT=0.5`, `ALERT_LARGE_TRADE_QUOTE=100000`, `ALERT_MAX_GAP_MINUTES=5`, `GOLD_WATERMARK=1 minute`. They are starting points to tune after looking at real data.

### Run live

```sh
docker compose --profile spark up -d --build spark-trades
docker compose --profile spark up -d spark-indicators     # start after spark-trades has fetched the Kafka jar
docker compose logs -f spark-indicators
```

Windows appear about two minutes after their minute, and a trade later than the Gold watermark is not counted in its indicator (it is still in `trades`). With the 1 GB worker, run at most these two jobs next to each other.

### Replay a period

```sh
docker compose --profile spark run --rm --no-deps spark-trades /opt/spark/bin/spark-submit \
  --master 'local[2]' --conf spark.sql.shuffle.partitions=4 \
  /opt/cryptopulse/cryptopulse_spark/jobs/replay.py \
  --run-id replay-btc-demo --symbols BTCUSDT --start 2026-07-01T00:00:00Z --end 2026-07-01T06:00:00Z
```

The run id must start with `replay-`. Output goes to `indicators` and `alerts` with `mode: "replay"` and that `run_id`; the job first deletes that run's documents, so repeating the command gives the same result. Live documents are never touched. Trades are loaded in chunks (`--chunk-minutes`, default 30) aligned to minutes, and context for the 20-window baseline is carried between chunks through MongoDB. It needs data in `trades_history` (see the ingestion runbook); a replay of 701 synthetic trades ran in about 12 s.

Inspect:

```sh
docker compose exec mongo mongosh --quiet crypto_pulse --eval 'db.alerts.find({run_id:"replay-btc-demo"}).sort({event_time:1}).limit(5)'
```

Run `docker compose up mongo-init` once after pulling this change to create the new indexes.

## News, social posts and sentiment

`jobs/editorial_stream.py` (service `spark-editorial`) reads `crypto-news`, `crypto-social` and `crypto-sentiment` and upserts `news`, `social_posts` and `sentiment` (`_id` = `event_id`). Messages are validated on `event_id` and `event_time`, deduplicated by `event_id` (watermark 1 day, since RSS republishes), and typed per topic. News and posts need a non-empty title; sentiment needs a label in `positive/neutral/negative`, a score in [-1, 1] and a `source_event_id`. Rejected messages go to `editorial_rejected` with the reason and raw text. Every document has `stored_at` (Spark write time).

`sentiment` also gets `trade_symbols`: each asset in `symbols` plus `USDT` (`BTC` becomes `BTCUSDT`), so the API can join sentiment to `indicators`. This is a convention (all tracked pairs are quoted in USDT) for the team to confirm.

```sh
docker compose --profile spark up -d --build spark-editorial
docker compose exec mongo mongosh --quiet crypto_pulse --eval 'db.sentiment.find({"symbols.0":{$exists:true}}).sort({event_time:-1}).limit(3)'
```

Checked on a live run: 55 RSS articles and 55 sentiment events became 55 `news` and 55 `sentiment` documents with none rejected. No Reddit data was available (no credentials), so `social_posts` is covered by unit tests only.

## History in HDFS and HBase

Plan and schemas: [hadoop-hbase.md](hadoop-hbase.md). These jobs need the `hadoop` Compose profile (HDFS and HBase, Hajar) and run in the Spark image like the replay, with `--master 'local[2]'`. Settings: `HDFS_ROOT` (default `hdfs://namenode:8020/cryptopulse`), `HBASE_THRIFT_HOST` (`hbase-thrift`), `HBASE_THRIFT_PORT` (9090), `HBASE_BATCH_SIZE` (1000).

| Piece | Where |
|---|---|
| Row keys, decimal text, Thrift writes and scans | `hbase.py` |
| Binance CSV parsing, Parquet layout | `history.py` |
| HDFS CSV -> Parquet -> HBase `trades_history` | `jobs/history_load.py` |
| Replay from HBase | `jobs/replay.py --source hbase` |
| Kafka -> HDFS raw Parquet | `raw.py`, `jobs/raw_stream.py` (service `spark-raw`) |
| HDFS trades -> HBase `candles` (1h, 1d) with live alert counts | `candles.py`, `jobs/candles.py` |

### Raw events to HDFS

```sh
docker compose --profile spark build spark-trades   # builds cryptopulse-spark:dev; spark-raw has no build of its own
docker compose --profile spark-hadoop up -d spark-raw  # after the hadoop profile is up
docker compose exec namenode hdfs dfs -ls -R /cryptopulse/raw/trades | head
```

Every message of `crypto-trades`, `crypto-news`, `crypto-social` and `crypto-sentiment` is written as it arrived (`raw` = the JSON text, plus `event_id`, `topic`, `partition`, `offset`, `kafka_time`) under `raw/<topic>/date=YYYY-MM-DD/` and, for trades, `symbol=SYM/`. Nothing is validated or dropped: an invalid message goes to `symbol=UNKNOWN` (or its Kafka day when it has no readable `event_time`), so it can be inspected later. `date` is the day of `event_time`, so a trade at 23:59:59 lands in that day even if Kafka got it after midnight.

HDFS checks permissions by user name: the driver (from `.env`) and the executors (`spark.executorEnv`) both act as `HADOOP_USER_NAME` (default `hadoop`), which must be allowed to write `/cryptopulse`. The batch jobs below use the same variable. Agree on that user with whoever runs `hadoop-init`.

The job runs one query per topic with the Spark file sink and its own checkpoint (`raw-trades`, `raw-news`, …): a restart neither loses nor repeats a batch, because a batch's files only count once they are in the folder's `_spark_metadata` log. Read the folders with `spark.read.parquet(".../raw/trades")` (the whole folder, so that log is used), not single files. The trigger is 2 minutes (`RAW_TRIGGER`) so HDFS gets fewer, bigger files; `--once` copies what is in Kafka and stops.

### Load a month of history

`scripts/historical_loader.py` puts `SYM-trades-YYYY-MM.csv.gz` under `history/csv/symbol=SYM/`. Then:

```sh
docker compose --profile spark run --rm --no-deps spark-trades /opt/spark/bin/spark-submit \
  --master 'local[2]' --driver-memory 2g --conf spark.sql.shuffle.partitions=4 \
  /opt/cryptopulse/cryptopulse_spark/jobs/history_load.py --symbols BTCUSDT --months 2026-07
```

The job logs how many CSV rows were valid or rejected and why (`invalid_price`, `non_positive_quantity`, `invalid_boolean`, ...). A trade id over 12 digits (`invalid_trade_id`) or a time over 13 digits of milliseconds (`bad_timestamp`) is rejected too, since it would not fit the row key. Rejected rows are not stored: the original line stays in the CSV. Valid rows are written to `history/trades/symbol=SYM/month=YYYY-MM/` (that partition is replaced, the others are kept), then put into HBase. Re-running a month writes the same row keys, so HBase does not grow. `--skip-hbase` stops after Parquet; `--skip-parquet` reloads HBase from the Parquet already in HDFS.

Row key `SYM#<epoch ms, 13 digits>#<trade_id, 12 digits>`; family `t`: `price`, `quantity`, `quote_volume`, `is_buyer_maker`, `is_best_match`, `event_id`. Decimals are stored as text without trailing zeros (`67000.10000000` becomes `67000.1`). Binance times after 2025 are microseconds; the key keeps milliseconds, and the trade id orders trades of the same millisecond.

HBase is written from the Spark driver (`toLocalIterator`, batches of `HBASE_BATCH_SIZE`), like the MongoDB writes, so the Spark worker needs no HBase library. Each batch opens its own Thrift connection, because the server drops one after 60 s without a request. Before writing, a month is split into partitions of `HBASE_ROWS_PER_PARTITION` rows (100,000) in row-key order, because `toLocalIterator` brings one partition to the driver at a time and a month read from one `.csv.gz` is a single partition (a full month used to run out of memory). Checked locally on 1.5 million trades with a 1 GB driver: the old code failed with `OutOfMemoryError`, this one took 73 s without HBase. It is a single writer, so a full BTCUSDT month (tens of millions of trades) is long (at that rate, around an hour before the HBase time is added): run it in the background, and try a smaller symbol first.

Check in `hbase shell` (`docker compose exec hbase-master hbase shell`):

```text
count 'trades_history', INTERVAL => 1000000
scan 'trades_history', {STARTROW => 'BTCUSDT#1782864000000', LIMIT => 3}
```

### Candles

```sh
docker compose --profile spark run --rm --no-deps spark-trades /opt/spark/bin/spark-submit \
  --master 'local[2]' --conf spark.sql.shuffle.partitions=4 \
  /opt/cryptopulse/cryptopulse_spark/jobs/candles.py --symbols BTCUSDT,ETHUSDT --intervals 1h,1d \
  --start 2026-07-01T00:00:00Z --end 2026-08-01T00:00:00Z
```

Trades come from HDFS: `history/trades` (archives) and `raw/trades` (live messages, parsed with the Silver rules), counted once per `event_id` (`--source history|raw|both`, default both). The period is widened to whole hours or days, so every row written is complete, and re-running a period overwrites the same cells.

Worked example (hour 13:00, from `test_candles.py`): trades 100 × 1, 104 × 2, 98 × 1, 101 × 1 and, at the same second as the last one, trade 6 at 102 × 0.5. Open 100, high 104, low 98, close 102 (same time: the higher trade id is later), `v:base` 5.5, `v:quote` 558, `v:trades` 5.

| Column | Value |
|---|---|
| `p:open`, `p:close` | first and last trade by `(event_time, trade_id)` |
| `p:high`, `p:low` | max and min price |
| `v:base` | sum of quantities |
| `v:quote`, `v:trades` | sum of `price × quantity`, number of trades. **1h rows only**: on 1d rows they belong to the MapReduce job (plan section 5) |
| `a:volume_spike`, `a:price_move`, `a:large_trade` | live alerts (`run_id: live`) about a minute of that period; 0 is written too |

An alert is counted in the period of the minute it is about (`window_start`): a `VOLUME_SPIKE` for 13:59 has `event_time` 14:00 but counts for hour 13. `--no-alerts` skips MongoDB and leaves the `a:*` cells as they are (counts from an earlier run are kept). With MongoDB read, a period without live alerts gets 0: that is the current count, and the job logs how many alerts it read. A missing `history/trades` or `raw/trades` folder means that source has no data yet; any other read error stops the job.

Known gap: the MapReduce job reads the history CSV, so a day that exists only in `raw/trades` (live data, no archive yet) has no daily `v:quote`/`v:trades` until its archive is loaded. Its hourly rows are complete.

### Replay from HBase

```sh
docker compose --profile spark run --rm --no-deps spark-trades /opt/spark/bin/spark-submit \
  --master 'local[2]' --conf spark.sql.shuffle.partitions=4 \
  /opt/cryptopulse/cryptopulse_spark/jobs/replay.py --source hbase \
  --run-id replay-btc-demo-hbase --symbols BTCUSDT --start 2026-07-01T00:00:00Z --end 2026-07-01T06:00:00Z
```

Each chunk is one scan per symbol from `SYM#<start ms>` to `SYM#<end ms>` (stop key excluded). To check the move away from MongoDB (plan section 7), replay the same period from both sources under two run ids and compare:

```sh
docker compose exec mongo mongosh --quiet crypto_pulse --eval '
["replay-btc-demo", "replay-btc-demo-hbase"].forEach(r => printjson({run: r,
  indicators: db.indicators.countDocuments({run_id: r}),
  alerts: db.alerts.countDocuments({run_id: r}),
  trades: db.indicators.aggregate([{$match: {run_id: r}}, {$group: {_id: null, n: {$sum: "$trade_count"}}}]).toArray()[0]}))'
```

Both runs must have the same counts. The unit test `test_hbase_source_gives_the_same_minutes_as_mongo` checks the same thing on a small example.

## Tests

```sh
docker compose --profile test run --rm --build spark-test
```

Runs the Silver and Gold tests in the Spark image with a local Spark session: hand-computed aggregates, change and spike rules, a streaming dedup/window test and, with Mongo up, idempotent upserts. Stop the live jobs first; the test JVM can run out of memory next to them.

Without Docker, the same tests run on a laptop with Java 17 and Python 3.11 (PySpark 3.5 does not support newer Pythons). HDFS is replaced by a temporary folder and HBase by an in-memory table (`tests/spark/fake_hbase.py`); the two MongoDB tests are skipped:

```sh
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python "pyspark==3.5.*" "pymongo>=4.8,<5" "happybase>=1.2,<2"
export TZ=UTC JAVA_HOME=$(/usr/libexec/java_home -v 17) PYTHONPATH=spark PYSPARK_PYTHON=$PWD/.venv/bin/python
.venv/bin/python -m unittest discover -s tests/spark -t . -v
```

`TZ=UTC` matters: PySpark converts naive datetimes with the machine's time zone, and the containers run in UTC. These tests do not reach a real HDFS, HBase Thrift server or Kafka; check those on the cluster.

## Local port clashes

If `9092` or `8080` is taken on your machine, create an untracked `docker-compose.override.yml`:

```yaml
services:
  kafka:
    ports: !override []
  spark-master:
    ports: !override
      - "18080:8080"
      - "7077:7077"
```

## Limits

- Micro-batches are collected on the driver and bulk-written with pymongo. `SPARK_MAX_OFFSETS_PER_TRIGGER` (default 50000) bounds batch size; this is enough for the live Binance feed of two symbols but is not a distributed sink.
- The worker has 4 cores and 3 GB: each of the four streaming jobs (trades, indicators, editorial, raw) asks for 1 core and 512 MB, so all four run at once. With fewer cores the last job submitted waits forever with "Initial job has not accepted any resources".
- The master and worker restart automatically (`restart: unless-stopped`); a job started while the master is down retries through its own restart policy.
- The job runs as root in its container so it can write the checkpoint volume. The worker mounts the same volume (also as root): executors write the streaming state store there, and without it a recreated worker loses that state and the job fails with `Error reading delta file .../state/...`. If that already happened, stop the job, remove its checkpoint directory and start it again; Mongo upserts make the reprocessing idempotent.
- Dedup state is bounded by the watermark: a duplicate arriving later than that may be processed again, but the upsert on `_id = event_id` still leaves one document.
