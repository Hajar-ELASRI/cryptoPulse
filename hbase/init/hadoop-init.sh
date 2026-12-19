#!/usr/bin/env bash
# One-shot setup of HDFS and HBase, started by every `docker compose up`.
# Creates the HDFS folders (docs/hadoop-hbase.md section 4) and the HBase tables (tables.rb). Idempotent: a second run changes nothing.
set -euo pipefail

ROOT=/cryptopulse
TABLES='trades|indicators|candles|alerts|articles|news_by_symbol|runs|rejected'
FOLDERS=(
  "$ROOT/raw/trades" "$ROOT/raw/news" "$ROOT/raw/social" "$ROOT/raw/sentiment"
  "$ROOT/history/archives" "$ROOT/history/csv" "$ROOT/history/trades"
  "$ROOT/mapreduce/daily_volume"
)

echo "Waiting for HDFS to leave safe mode"
for attempt in $(seq 1 60); do
  if hdfs dfsadmin -safemode wait >/dev/null 2>&1; then break; fi
  if [ "$attempt" -eq 60 ]; then echo "HDFS did not answer" >&2; exit 1; fi
  sleep 5
done

# This container runs as `hadoop`, the user that started the NameNode, hence the HDFS superuser.
# Spark jobs, the loader and MapReduce act as the same user (HADOOP_USER_NAME=hadoop).
hdfs dfs -mkdir -p "${FOLDERS[@]}" /tmp /user/hadoop
# YARN staging and aggregated logs live under /tmp: every user must be able to write there.
hdfs dfs -chmod 1777 /tmp
# Only the folders themselves, never the data inside (a recursive pass grows with HDFS).
PARENTS=("$ROOT" "$ROOT/raw" "$ROOT/history" "$ROOT/mapreduce")
hdfs dfs -chown hadoop:users "${PARENTS[@]}" "${FOLDERS[@]}" /user/hadoop
hdfs dfs -chmod 775 "${PARENTS[@]}" "${FOLDERS[@]}"
echo "HDFS folders ready:"
hdfs dfs -ls -d "${FOLDERS[@]}" | awk '{print "  " $1, $3, $NF}'

echo "Creating HBase tables (waits for the HBase master)"
for attempt in $(seq 1 30); do
  # The HBase shell echoes the script it runs: print only its result lines, or everything on error.
  if hbase shell -n /opt/cryptopulse/init/tables.rb >/tmp/tables.log 2>&1; then
    grep -E "^($TABLES): " /tmp/tables.log | sed 's/^/  /'
    echo "hadoop-init finished"
    exit 0
  fi
  grep -vE 'WARN|SLF4J' /tmp/tables.log | tail -20
  echo "HBase not ready (attempt $attempt/30), retrying in 10 s"
  sleep 10
done
echo "HBase tables could not be created" >&2
exit 1
