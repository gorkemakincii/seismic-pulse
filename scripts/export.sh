#!/usr/bin/env bash
# HDFS'teki /seismic/<mode>/<tablo> dizinlerini yerel export/seismic/ altına indirir (konteynerde silme yok:
# her indirme benzersiz bir geçici dizine).  scripts/export.sh live:region_profiles_pq bounded:predictions_avro ...
#   argümansız: bütün /seismic
set -e
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1  # Git Bash (Windows): docker exec yolları çevrilmesin; ROOT zaten C:/... biçimindedir
OUT="$ROOT/export/seismic"
mkdir -p "$OUT"
if [[ $# -eq 0 ]]; then set -- ""; fi
for spec in "$@"; do
  src="/seismic"; dst="$OUT"
  if [[ -n "$spec" ]]; then src="/seismic/${spec%%:*}/${spec#*:}"; dst="$OUT/${spec%%:*}/${spec#*:}"; fi
  docker exec seismic-namenode-1 hdfs dfs -test -d "$src" || { echo "yok: $src"; continue; }
  tmp="/tmp/export-$(date +%s%N)"
  docker exec seismic-namenode-1 hdfs dfs -get "$src" "$tmp"
  rm -rf "$dst" && mkdir -p "$(dirname "$dst")"
  docker cp "seismic-namenode-1:$tmp" "$dst" >/dev/null
done
