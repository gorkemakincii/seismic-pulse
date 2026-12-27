#!/usr/bin/env bash
# --speed 1 gecikme penceresi, katalog dalga formuyla ADIMLI (spec §3.2: iki producer aynı --wall-zero).
# Faz 6'nın f6-lat-* koşuları önceden yazılmış kanonik katalogu okuyordu; bu script katalogu da kendi topic'ine, pencerenin
# başından itibaren olay zamanıyla adımlı basar (2019-06-04 → START hızlı: UC3 warm-up / UC2 geçmişi; START → END adımlı,
# olay dakikası başına bir heartbeat). Live job UC1+UC2+UC4, parallelism 1, checkpoint 30 s (f6-lat-* ile aynı).
#   scripts/latency_instep.sh RUN_ID START END TOPIC_PREFIX [job argümanları]
#   örn. scripts/latency_instep.sh f6-instep-m71-L1000 2019-07-06T02:45:00Z 2019-07-06T03:45:00Z seis.instep.m71 \
#        --lateness-ms 1000 --model-versions eew_magnitude=v1
# Bitiş: producer'lar bitince son checkpoint beklenir, checkpoint istatistikleri (durum boyutu) kaydedilir,
# job scripts/stop-live.sh ile savepoint'le durdurulur. Çıktı: results/latency-instep-2026-12-06/RUN_ID/.
set -e
export MSYS_NO_PATHCONV=1
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
RUN=$1; START=$2; END=$3; PFX=$4; shift 4 || { echo "usage: $0 RUN_ID START END TOPIC_PREFIX [job args]"; exit 2; }
WT="$PFX.chunks"; CT="$PFX.catalog"; LOG="$ROOT/replay_log.jsonl"
PY="$ROOT/.venv/Scripts/python.exe"; [[ -x "$PY" ]] || PY="$ROOT/.venv/bin/python"; [[ -x "$PY" ]] || PY=python3
OUT="$ROOT/results/latency-instep-2026-12-06/$RUN"; mkdir -p "$OUT"
K() { docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 "$@" 2>&1 | grep -v '^WARNING' || true; }
if K --list | grep -qxE "$WT|$CT"; then echo "topic exists ($WT / $CT): choose a new TOPIC_PREFIX"; exit 1; fi
K --create --topic "$WT" --partitions 12 --replication-factor 1 --config retention.ms=-1 --config max.message.bytes=2097152
K --create --topic "$CT" --partitions 1 --replication-factor 1 --config retention.ms=-1
W=$(( $(date +%s%3N) + ${LEAD_S:-120} * 1000 ))   # katalog geçmişi ve job başlangıcı bu süreye sığmalı
"$PY" "$ROOT/py/produce_to.py" catalog "$CT" --start 2019-06-04T00:00:00Z --end "$END" --align-at "$START" \
  --pace-until "$END" --speed 1 --wall-zero "$W" --log "$LOG" > "$OUT/catalog_producer.log" 2>&1 &
CP=$!
"$PY" "$ROOT/py/produce_to.py" waveform "$WT" --stations all --start "$START" --end "$END" --speed 1 \
  --wall-zero "$W" --cache "$ROOT/cache/waveforms" --log "$LOG" > "$OUT/waveform_producer.log" 2>&1 &
WP=$!
for i in $(seq 1 120); do grep -q "\"topic\": \"$WT\"" "$LOG" 2>/dev/null && break; sleep 1; done
grep -q "\"topic\": \"$WT\"" "$LOG" || { echo "waveform producer did not start"; kill $CP $WP; exit 1; }
for i in $(seq 1 90); do   # live job katalog başlangıç offset'ini zaman damgasından çözer: ilk kayıtlar topic'te olmalı
  N=$(docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic "$CT" 2>/dev/null \
      | awk -F: '{s+=$3} END {print s+0}')
  [[ "$N" -gt 1000 ]] && break; sleep 1
done
PARALLELISM=1 "$ROOT/infra/run-job.sh" live "$RUN" --uc 1,2,4 --chunks-topic "$WT" --catalog-topic "$CT" \
  --checkpoint-ms 30000 "$@" 2>&1 | grep -E "JobID|replay line|Caused|Exception" | tee "$OUT/job.txt"
JOB=$(grep -oE '[0-9a-f]{32}' "$OUT/job.txt" | head -1)
[[ -n "$JOB" ]] || { echo "job not submitted"; kill $CP $WP; exit 1; }
echo "$RUN: wall_zero=$W job=$JOB; waiting for producers (real time)"
wait $WP; wait $CP || true
T0=$(date +%s%3N)
for i in $(seq 1 60); do  # son veriden sonra bir checkpoint daha
  L=$(docker exec seismic-jobmanager-1 curl -s "localhost:8081/jobs/$JOB/checkpoints" \
      | "$PY" -c "import sys,json;l=json.load(sys.stdin)['latest']['completed'];print(l['latest_ack_timestamp'] if l else 0)")
  [[ "$L" -gt $(( T0 + 5000 )) ]] && break; sleep 5
done
docker exec seismic-jobmanager-1 curl -s "localhost:8081/jobs/$JOB/checkpoints" > "$OUT/checkpoints.json"
docker exec seismic-jobmanager-1 curl -s "localhost:8081/jobs/$JOB" > "$OUT/job_vertices.json"
bash "$ROOT/scripts/stop-live.sh" "$RUN" | tee "$OUT/stop.txt"
echo "done: $RUN (topics $WT, $CT)"
