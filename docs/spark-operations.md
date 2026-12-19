# CryptoPulse — Spark pipeline (Ali)

Every Spark job writes HBase; MongoDB is no longer used. Tables, row keys and the reasons behind them are in [hbase-only.md](hbase-only.md); the columns as written are in [`contracts.md`](contracts.md#spark-output-contracts-v2-hbase-ali).

The jobs need HBase (Thrift on `hbase-thrift:9090`) with the 8 tables of `hbase/init/tables.rb`. Settings: `HBASE_THRIFT_HOST` (`hbase-thrift`), `HBASE_THRIFT_PORT` (9090), `HBASE_BATCH_SIZE` (1000), `HDFS_ROOT` (default `hdfs://namenode:8020/cryptopulse`).

| Piece | Where |
|---|---|
| Row keys, value format, Thrift writes, scans and deletes | `hbase.py` |
| Writes of the live jobs and the replay, in reference order | `hbase_sink.py` |

All writes go through the driver: micro-batches are collected (bounded by `SPARK_MAX_OFFSETS_PER_TRIGGER`) and put in batches of `HBASE_BATCH_SIZE`, each on a fresh Thrift connection, because the server drops one after 60 s without a request. Keys are built only from the data, so a retried batch writes the same rows again.

HBase checks no reference between tables, so the target is written first: `trades` before large-trade `alerts`, `indicators` before window `alerts`, `articles` before `news_by_symbol`.

## Silver trades job

`jobs/trades_stream.py` (service `spark-trades`) reads `crypto-trades` from Kafka and writes HBase `trades` (valid, deduplicated, enriched), `rejected` (with reason and raw message), then the `LARGE_TRADE` alerts in `alerts`. At start it writes the thresholds in the `live` row of `runs`.

| Step | Where |
|---|---|
| Explicit schema, decimal and UTC conversion, validation reasons | `silver.parse_trades` |
| Deduplication by `event_id` within a watermark (default 10 minutes) | `silver.deduplicate` |
| `quote_volume = price × quantity`, `window_start`, `processed_at` | `silver.silver_trades` |
| Rejected rows | `silver.rejected_trades` |
| `trades` and `rejected` rows | `hbase_sink.write_silver_batch` |

Worked example: price `65000.50` × quantity `0.02` gives `quote_volume = 1300.01` USDT (exact, stored as the text `1300.01`), under the key `BTCUSDT#1792141230250#000000000001`.

Prices and quantities are cast to `DECIMAL(18,8)`. A value with more than 8 decimals is rounded and one above 10 digits before the point is rejected as `invalid_price` / `invalid_quantity`. A trade id over 12 digits is rejected as `invalid_trade_id`, and a time before 1970 as `bad_timestamp`, since neither fits the row key (old demo-burst messages with 16-digit ids are still in Kafka).

### Run

```sh
docker compose --profile hadoop up -d                 # HDFS, ZooKeeper, HBase and the tables
docker compose up -d --build kafka-init spark-worker binance-collector
docker compose --profile spark up -d --build spark-trades
docker compose logs -f spark-trades
```

The first start downloads the Kafka connector jar into the `spark-ivy` volume. Spark UI: `http://localhost:8080` (port can be overridden locally, see below). To drain the topic and stop, append `--once` to the command.

Checkpoints live in the `spark-checkpoints` volume under `silver-trades`. Restarting resumes from the checkpoint; to reprocess from the beginning, stop the job and remove **only** that checkpoint directory (never the `raw-*` ones, see [hbase-only.md](hbase-only.md) section 9).

Inspect in `hbase shell` (`docker compose exec hbase-master hbase shell`). `$` is the character just after `#`, so a reversed scan from `BTCUSDT$` starts at the newest row of the symbol:

```text
scan 'trades', {STARTROW => 'BTCUSDT$', STOPROW => 'BTCUSDT#', REVERSED => true, LIMIT => 3}
scan 'rejected', {LIMIT => 3}
```

## Gold: indicators, alerts and replay

| Piece | Where |
|---|---|
| One-minute aggregates per symbol (count, base/quote volume, min/max/avg, open/close) | `gold.minute_aggregates` |
| `change_pct`, previous window, 20-window volume baseline and ratio | `gold.add_context` |
| `VOLUME_SPIKE`, `PRICE_MOVE` alerts | `gold.window_alerts` |
| `LARGE_TRADE` alerts (written by the Silver job on every valid trade) | `gold.large_trade_alerts` |
| Live job, Kafka -> `indicators` | `jobs/indicators_stream.py` (service `spark-indicators`) |
| Replay of HBase `trades` | `jobs/replay.py` |

Both modes call `hbase_sink.process_windows`. It reads the 20 rows before the first new minute of each symbol from `indicators` of the same run, with a reversed scan that skips the new minute itself (a retried batch must not read its own result), then applies the same functions, so live and replay follow identical rules.

Worked example (one minute): trades 100 × 1, 102 × 2, 98 × 1 give `trade_count 3`, `base_volume 4`, `quote_volume 402`, min 98, max 102, `avg_price 100`, open 100, close 98. If the previous close was 100 the next minute closing at 101 has `change_pct = 100 × (101 − 100) / 100 = 1` (stored as `1`). If the previous 20 minutes averaged 1,000 USDT and this minute traded 3,000 USDT, the ratio is 3 and a `VOLUME_SPIKE` is raised (threshold 2.0). Its `a:ref_indicator` is the row key of that minute in `indicators`.

Thresholds are environment variables with demo defaults: `ALERT_VOLUME_SPIKE_FACTOR=2.0`, `ALERT_VOLUME_LOOKBACK_MINUTES=20`, `ALERT_WARMUP_MINUTES=20`, `ALERT_PRICE_MOVE_PCT=0.5`, `ALERT_LARGE_TRADE_QUOTE=100000`, `ALERT_MAX_GAP_MINUTES=5`, `GOLD_WATERMARK=1 minute`. They are starting points to tune after looking at real data. The live jobs and every replay save the values they used in `runs`.

### Run live

```sh
docker compose --profile spark up -d --build spark-trades
docker compose --profile spark up -d spark-indicators     # start after spark-trades has fetched the Kafka jar
docker compose logs -f spark-indicators
```

Windows appear about two minutes after their minute, and a trade later than the Gold watermark is not counted in its indicator (it is still in `trades`).

```text
scan 'indicators', {STARTROW => 'live#BTCUSDT$', STOPROW => 'live#BTCUSDT#', REVERSED => true, LIMIT => 3}
scan 'alerts', {STARTROW => 'live#BTCUSDT$', STOPROW => 'live#BTCUSDT#', REVERSED => true, LIMIT => 3}
get 'trades', '<a:ref_trade of a LARGE_TRADE alert>'
```

### Replay a period

```sh
docker compose --profile spark run --rm --no-deps spark-trades /opt/spark/bin/spark-submit \
  --master 'local[2]' --conf spark.sql.shuffle.partitions=4 \
  /opt/cryptopulse/cryptopulse_spark/jobs/replay.py \
  --run-id replay-btc-demo --symbols BTCUSDT --start 2026-07-01T00:00:00Z --end 2026-07-01T06:00:00Z
```

The run id is `replay-` plus lower-case letters, digits, `-` or `_`, since it starts the row keys. The job:

1. writes its row in `runs` with `status = running`, the requested period and the thresholds;
2. deletes the old `indicators` and `alerts` rows of that run (prefix `replay-btc-demo#`, so `replay-btc-demo-2` is not touched);
3. reads `trades` in chunks (`--chunk-minutes`, default 30), one scan per symbol from `SYM#<start ms>` to `SYM#<end ms>`, leaving out synthetic trades; the 20-window context is carried between chunks through `indicators`;
4. after each chunk, updates `data_start`, `data_end`, `indicator_count` and `alert_count`; at the end sets `status` to `complete`, or `failed` if the job stops on an error.

Repeating the command gives the same rows. Live rows are never touched. It needs trades in HBase: live ones, or a month loaded with `history_load` below.

```text
get 'runs', 'replay-btc-demo'
scan 'alerts', {STARTROW => 'replay-btc-demo#', STOPROW => 'replay-btc-demo$', LIMIT => 5}
```

## News, social posts and sentiment

`jobs/editorial_stream.py` (service `spark-editorial`) reads `crypto-news`, `crypto-social` and `crypto-sentiment`. Messages are validated on `event_id` and `event_time`, deduplicated by `event_id` (watermark 1 day, since RSS republishes), and typed per topic. News and posts need a non-empty title; sentiment needs a label in `positive/neutral/negative`, a score in [-1, 1] and a `source_event_id`. Rejected messages go to `rejected`.

Each batch (`hbase_sink.write_editorial_batch`):

1. reads the stored `c:event_time` and `s:trade_symbols` of its articles (one multi-Get on `articles`);
2. writes `articles`: news and posts in family `c`, sentiment in family `s` of its article's row. The first `c:event_time` saved is kept, so an RSS article republished with a new time keeps its first one. A sentiment that arrives before its article also writes `c:event_time`, `c:topic` and `c:source`;
3. writes `news_by_symbol`: `SYM#ms#event_id` for each pair in `trade_symbols`, plus `ALL#ms#event_id`, with `n:label` and `n:score`;
4. deletes the index rows of pairs a new sentiment no longer names.

`trade_symbols` is each asset in `symbols` plus `USDT` (`BTC` becomes `BTCUSDT`), so the API can link sentiment to `indicators`. This is a convention (all tracked pairs are quoted in USDT) for the team to confirm.

```sh
docker compose --profile spark up -d --build spark-editorial
```

```text
scan 'news_by_symbol', {STARTROW => 'BTCUSDT$', STOPROW => 'BTCUSDT#', REVERSED => true, LIMIT => 3}
get 'articles', '<event_id at the end of that key>'
```

## History in HDFS and HBase

These jobs need the `hadoop` Compose profile (HDFS and HBase, Hajar) and run in the Spark image like the replay, with `--master 'local[2]'`.

| Piece | Where |
|---|---|
| Binance CSV parsing, Parquet layout | `history.py` |
| HDFS CSV -> Parquet -> HBase `trades` | `jobs/history_load.py` |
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

The job logs how many CSV rows were valid or rejected and why (`invalid_price`, `non_positive_quantity`, `invalid_boolean`, ...). A trade id over 12 digits (`invalid_trade_id`) or a time over 13 digits of milliseconds (`bad_timestamp`) is rejected too, since it would not fit the row key. Rejected rows are not stored: the original line stays in the CSV. Valid rows are written to `history/trades/symbol=SYM/month=YYYY-MM/` (that partition is replaced, the others are kept), then put into HBase `trades` with `t:source = binance`. Re-running a month writes the same row keys, so HBase does not grow. A trade already received live lands on the same row; the archive load leaves its `ingested_at` and `processed_at` as they are. `--skip-hbase` stops after Parquet; `--skip-parquet` reloads HBase from the Parquet already in HDFS.

Binance times after 2025 are microseconds; the key keeps milliseconds, and the trade id orders trades of the same millisecond.

Before writing, a month is split into partitions of `HBASE_ROWS_PER_PARTITION` rows (100,000) in row-key order, because `toLocalIterator` brings one partition to the driver at a time and a month read from one `.csv.gz` is a single partition (a full month used to run out of memory). Checked locally on 1.5 million trades with a 1 GB driver: the old code failed with `OutOfMemoryError`, this one took 73 s without HBase. It is a single writer, so a full BTCUSDT month (tens of millions of trades) is long (at that rate, around an hour before the HBase time is added): run it in the background, and try a smaller symbol first.

```text
count 'trades', INTERVAL => 1000000
scan 'trades', {STARTROW => 'BTCUSDT#1782864000000', LIMIT => 3}
```

### Candles

```sh
docker compose --profile spark run --rm --no-deps spark-trades /opt/spark/bin/spark-submit \
  --master 'local[2]' --conf spark.sql.shuffle.partitions=4 \
  /opt/cryptopulse/cryptopulse_spark/jobs/candles.py --symbols BTCUSDT,ETHUSDT --intervals 1h,1d \
  --start 2026-07-01T00:00:00Z --end 2026-08-01T00:00:00Z
```

Trades come from HDFS: `history/trades` (archives) and `raw/trades` (live messages, parsed with the Silver rules, synthetic `demo-burst` trades left out), counted once per `event_id` (`--source history|raw|both`, default both). The period is widened to whole hours or days, so every row written is complete, and re-running a period overwrites the same cells.

Worked example (hour 13:00, from `test_candles.py`): trades 100 × 1, 104 × 2, 98 × 1, 101 × 1 and, at the same second as the last one, trade 6 at 102 × 0.5. Open 100, high 104, low 98, close 102 (same time: the higher trade id is later), `v:base` 5.5, `v:quote` 558, `v:trades` 5.

| Column | Value |
|---|---|
| `p:open`, `p:close` | first and last trade by `(event_time, trade_id)` |
| `p:high`, `p:low` | max and min price |
| `v:base` | sum of quantities |
| `v:quote`, `v:trades` | sum of `price × quantity`, number of trades. **1h rows only**: on 1d rows they belong to the MapReduce job |
| `a:volume_spike`, `a:price_move`, `a:large_trade` | `live` rows of `alerts` about a minute of that period; 0 is written too |

Alert counts come from HBase `alerts`: one scan per symbol from `live#SYM#<start ms>` to one minute past the end, then a filter on `a:window_start`, because a window alert is dated at the end of its minute. A `VOLUME_SPIKE` for 13:59 has `event_time` 14:00 but counts for hour 13. `--no-alerts` leaves the `a:*` cells as they are: use it for live periods older than what Kafka still keeps, so the counts are not replaced by 0. Otherwise a period without live alerts gets 0, and the job logs how many alerts it read. A missing `history/trades` or `raw/trades` folder means that source has no data yet; any other read error stops the job.

Known gap: the MapReduce job reads the history CSV, so a day that exists only in `raw/trades` (live data, no archive yet) has no daily `v:quote`/`v:trades` until its archive is loaded. Its hourly rows are complete.

## Check on the cluster

`jobs/check_hbase.py` reads what the jobs wrote and writes nothing. It counts the rows of the 8 tables (`trades`, `indicators` and `runs` must not be empty), checks the newest rows of each against [hbase-only.md](hbase-only.md) (row keys, empty instead of `None`, ISO UTC times with milliseconds, decimals without exponent or trailing zero), follows `ref_trade`, `ref_indicator` and the article of each `news_by_symbol` row, and checks the thresholds in the `live` row of `runs`. It runs in the Spark image, without Spark, and exits 1 on any failure:

```sh
docker compose --profile spark run --rm --no-deps spark-trades python3 -m cryptopulse_spark.jobs.check_hbase
```

To check that a replay is reproducible, run the same replay twice (section above, with `--run-id replay-check`) and the check after each:

```sh
docker compose --profile spark run --rm --no-deps -v /tmp:/tmp spark-trades \
  python3 -m cryptopulse_spark.jobs.check_hbase --run replay-check --save /tmp/replay-check.json
# second replay, then:
docker compose --profile spark run --rm --no-deps -v /tmp:/tmp spark-trades \
  python3 -m cryptopulse_spark.jobs.check_hbase --run replay-check --compare /tmp/replay-check.json
```

The run must be `complete`, and its `indicators` and `alerts` row counts must be the same both times. For the live jobs, note the row counts, restart `spark-indicators` and look again after the next minute: the minutes already written are rewritten on the same keys, so only new minutes add rows.

## Tests

```sh
docker compose --profile test run --rm --build spark-test
```

Runs every Spark test in the Spark image with a local Spark session and an in-memory HBase (`tests/spark/fake_hbase.py`): hand-computed aggregates, change and spike rules, a streaming dedup/window test, row keys and value format, write order, idempotent rewrites, replay runs and the article index. Stop the live jobs first; the test JVM can run out of memory next to them.

Without Docker, the same tests run on a laptop with Java 17 and Python 3.11 (PySpark 3.5 does not support newer Pythons). HDFS is replaced by a temporary folder:

```sh
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python "pyspark==3.5.*" "happybase>=1.2,<2"
export TZ=UTC JAVA_HOME=$(/usr/libexec/java_home -v 17) PYTHONPATH=spark PYSPARK_PYTHON=$PWD/.venv/bin/python
.venv/bin/python -m unittest discover -s tests/spark -t . -v
```

`tests/spark/test_hbase.py` needs neither Spark nor Java. `TZ=UTC` matters: PySpark converts naive datetimes with the machine's time zone, and the containers run in UTC. These tests do not reach a real HDFS, HBase Thrift server or Kafka; check those on the cluster.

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

- Micro-batches are collected on the driver and written through one Thrift server. `SPARK_MAX_OFFSETS_PER_TRIGGER` (default 50000) bounds batch size; this is enough for the live Binance feed of two symbols but is not a distributed sink.
- HBase has no transaction over several rows. If a job stops between two writes (for example after `trades`, before the large-trade `alerts`), the retried batch writes the same keys and completes them.
- Live writes go to one region (`live#…` keys). That is fine for two symbols and one RegionServer.
- The worker has 4 cores and 3 GB: each of the four streaming jobs (trades, indicators, editorial, raw) asks for 1 core and 512 MB, so all four run at once. With fewer cores the last job submitted waits forever with "Initial job has not accepted any resources".
- The master and worker restart automatically (`restart: unless-stopped`); a job started while the master is down retries through its own restart policy.
- The job runs as root in its container so it can write the checkpoint volume. The worker mounts the same volume (also as root): executors write the streaming state store there, and without it a recreated worker loses that state and the job fails with `Error reading delta file .../state/...`. If that already happened, stop the job, remove its checkpoint directory and start it again; rewrites on the same keys make the reprocessing idempotent.
- Dedup state is bounded by the watermark: a duplicate arriving later than that may be processed again, but it lands on the same row key.
- A replay stopped by force stays `running` in `runs`; `updated_at` shows it is no longer moving.
