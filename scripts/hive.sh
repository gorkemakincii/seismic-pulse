#!/usr/bin/env bash
# HiveServer2'ye beeline: scripts/hive.sh -e "SELECT ..."  |  scripts/hive.sh -f infra/hive/contract.hql
# --force=true: -f dosyasında bir ifade hata verse de sonrakiler çalışır (hatalar çıktıda görünür).
set -e
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1  # Git Bash (Windows): docker exec yolları çevrilmesin; ROOT zaten C:/... biçimindedir
C=seismic-hiveserver2-1
args=()
while [[ $# -gt 0 ]]; do
  if [[ "$1" == "-f" ]]; then
    docker cp "$ROOT/$2" "$C:/tmp/$(basename "$2")" >/dev/null
    args+=(-f "/tmp/$(basename "$2")"); shift 2
  else args+=("$1"); shift; fi
done
docker exec "$C" beeline -u jdbc:hive2://localhost:10000 --silent=true --force=true --outputformat=table "${args[@]}" 2>&1 \
  | { grep -vE '^SLF4J|Failed to create directory|No such file or directory|^\s*$' || true; }
