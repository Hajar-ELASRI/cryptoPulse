#!/usr/bin/env bash
set -euo pipefail

# Run from a host with Hadoop/YARN and HBase client configuration. YARN workers
# need python3. Import only complete days because HBase replaces daily totals.
if [[ $# -lt 1 || $# -gt 2 || ! $1 =~ ^[0-9]{12}$ ]]; then
  echo "Usage: bash batch/run_daily_volume.sh YYYYMMDDHHMM [--import-only]" >&2
  exit 2
fi

mapper_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/mapreduce" && pwd)"
output_path="/cryptopulse/mapreduce/daily_volume/run=$1"

case "${2:-}" in
  '')
    mapred streaming \
      -D mapreduce.framework.name=yarn \
      -D mapreduce.job.name=cryptopulse-daily-volume \
      -D mapreduce.fileoutputcommitter.marksuccessfuljobs=true \
      -files "$mapper_dir/mapper.py,$mapper_dir/reducer.py" \
      -input '/cryptopulse/history/csv/symbol=*/*.csv.gz' \
      -output "$output_path" \
      -mapper 'python3 mapper.py' \
      -combiner 'python3 reducer.py' \
      -reducer 'python3 reducer.py'
    ;;
  --import-only) ;;
  *) echo "Unknown option: $2" >&2; exit 2 ;;
esac

if ! hdfs dfs -test -f "$output_path/_SUCCESS"; then
  echo "MapReduce output is incomplete or missing: $output_path" >&2
  exit 1
fi

hbase org.apache.hadoop.hbase.mapreduce.ImportTsv \
  -Dmapreduce.framework.name=yarn \
  -Dimporttsv.columns=HBASE_ROW_KEY,v:quote,v:trades \
  -Dimporttsv.skip.bad.lines=false \
  -Dcreate.table=no \
  candles "$output_path"
