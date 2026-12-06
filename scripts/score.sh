#!/usr/bin/env bash
# HDFS'teki /seismic'i indirir, kursun scorer'ını bir run_id için çalıştırır, JSON'u results/<run_id>/'e koyar.
#   scripts/score.sh RUN_ID [--uc 1,2,3,4] [--start ISO] [--end ISO]
set -e
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1  # Git Bash (Windows): docker exec yolları çevrilmesin; ROOT zaten C:/... biçimindedir
RUN=$1; shift || { echo "kullanım: $0 RUN_ID [scorer argümanları]"; exit 2; }
A="$ROOT/course-assets-v1/course-assets-v1"
EXPORT="$ROOT/export/seismic"
# SKIP_EXPORT=1: export/seismic zaten güncel (ör. scripts/export.sh ile yalnız gerekli tablolar indirildi)
[[ -n "$SKIP_EXPORT" ]] || "$ROOT/scripts/export.sh"
mkdir -p "$ROOT/results/$RUN"
PY="$ROOT/.venv/bin/python"; [[ -x "$PY" ]] || PY="$ROOT/.venv/Scripts/python.exe"; [[ -x "$PY" ]] || PY=python3
"$PY" "$A/scorer/scorer.py" --export "$EXPORT" --assets "$A/data" --run-id "$RUN" "$@" > "$ROOT/results/$RUN/scorer.json"
echo "results/$RUN/scorer.json"
