#!/bin/sh
set -eu
cd /workspace
hdfs dfs -mkdir -p /taxi/raw
for file in data/raw/yellow_tripdata_*.parquet; do
  echo "HDFS upload: $file"
  hdfs dfs -put -f "$file" /taxi/raw/
done
hdfs dfs -put -f data/raw/taxi_zone_lookup.csv /taxi/raw/
hdfs dfs -ls /taxi/raw/
