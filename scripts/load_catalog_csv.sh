#!/usr/bin/env bash
# Kursun catalog_feed.csv'sini HDFS'e koyar (UC3 bağımsız Hive kontrolü için: infra/hive/uc3_acceptance.hql).
set -e
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1  # Git Bash (Windows): docker exec yolları çevrilmesin; ROOT zaten C:/... biçimindedir
docker cp "$ROOT/course-assets-v1/course-assets-v1/data/catalog_feed.csv" seismic-namenode-1:/tmp/catalog_feed.csv
docker exec seismic-namenode-1 bash -c 'hdfs dfs -mkdir -p /seismic/static/catalog_feed && hdfs dfs -put -f /tmp/catalog_feed.csv /seismic/static/catalog_feed/ && hdfs dfs -chmod -R 777 /seismic/static'
