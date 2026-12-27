#!/usr/bin/env bash
# Deney 3, geç başlayan v2 (catch-up): v1 live job'ı log yazılırken çalışır; log tamamlandıktan sonra v2 (rules v2,
# forecast_m3_7d v2) EN ESKİ offset'ten, yeni consumer group'la başlatılır ve geçmişi yakalaması ölçülür.
# Ölçek: tek gün (2019-07-06, M7.1 günü), tam tier (40 istasyon), koşuya özel topic (kanonik 14 günlük topic yerine).
#   scripts/exp3_catchup.sh V1_RUN V2_RUN [TOPIC]
# Ölçülen: v2 gönderimi → v2'nin UC4 girdisinin watermark'ı günün sonuna ulaşana kadar geçen süre (dalga formu yolunun
# tamamı: kaynak → UC1 → UC2 association → UC4), v1'in log yazılırken ilerlemesiyle karşılaştırmalı. Sonra iki job
# savepoint'le durdurulur; karşılaştırma: scripts/exp3_v2.sh compare V1_RUN V2_RUN (Hive) ve kursun scorer'ı.
set -e -o pipefail
export MSYS_NO_PATHCONV=1
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
V1=${1:?v1 run}; V2=${2:?v2 run}; TOPIC=${3:-seis.exp3cu.chunks}
START=2019-07-06T00:00:00Z; END=2019-07-07T00:00:00Z
PY="$ROOT/.venv/bin/python"; [[ -x "$PY" ]] || PY="$ROOT/.venv/Scripts/python.exe"; [[ -x "$PY" ]] || PY=python3
OUT="$ROOT/results/exp3-catchup-$V2"; mkdir -p "$OUT"
LOG="$ROOT/replay_log.jsonl"
K() { docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 "$@" 2>&1 | grep -v '^WARNING' || true; }
REST() { docker exec seismic-jobmanager-1 curl -s "localhost:8081$1"; }
now() { docker exec seismic-jobmanager-1 date +%s%3N; }   # tek saat: JobManager konteyneri
jid() { REST /jobs/overview | "$PY" -c "import sys,json;print(next(j['jid'] for j in json.load(sys.stdin)['jobs'] if j['name']=='seismic-pulse live '+sys.argv[1] and j['state']=='RUNNING'))" "$1"; }
# UC4 operatörünün girdi watermark'ı (dalga formu yolunun sonu): günün sonuna yaklaşınca catch-up bitti sayılır
wm() { local j=$1; local v; v=$(REST /jobs/$j | "$PY" -c "import sys,json;print(next(v['id'] for v in json.load(sys.stdin)['vertices'] if v['name'].startswith('uc4-magnitude')))")
       REST /jobs/$j/vertices/$v/watermarks | "$PY" -c "import sys,json;d=json.load(sys.stdin);print(min(int(x['value']) for x in d) if d else -1)"; }
END_MS=$("$PY" -c "import datetime as d;print(int(d.datetime.fromisoformat('$END'.replace('Z','+00:00')).timestamp()*1000))")
TARGET=$(( END_MS - 10000 ))   # son heartbeat − (L + 2 s) − heartbeat taneciği

if K --list | grep -qx "$TOPIC"; then echo "topic exists: $TOPIC"; exit 1; fi
K --create --topic "$TOPIC" --partitions 12 --replication-factor 1 --config retention.ms=-1 --config max.message.bytes=2097152
"$PY" "$ROOT/py/produce_to.py" waveform "$TOPIC" --stations all --start $START --end $END --speed max \
  --cache "$ROOT/cache/waveforms" --log "$LOG" > "$OUT/producer.log" 2>&1 &
PP=$!
for i in $(seq 1 120); do grep -q "\"topic\": \"$TOPIC\"" "$LOG" 2>/dev/null && break; sleep 1; done
"$ROOT/infra/run-job.sh" live "$V1" --uc 1,2,3,4 --model-versions forecast_m3_7d=v1,eew_magnitude=v1 \
  --chunks-topic "$TOPIC" 2>&1 | grep -E "JobID|replay line" | tee "$OUT/submit_v1.log"
T1=$(now)
wait $PP
TP=$(now)
J1=$(jid "$V1")
until [[ $(wm "$J1") -ge $TARGET ]]; do sleep 2; done
T1D=$(now)
echo "v1: submit $T1, producer done $TP (+$(( (TP - T1) / 1000 )) s), v1 at end of day $T1D (+$(( (T1D - T1) / 1000 )) s after submit)" | tee "$OUT/catchup.log"
N=$(docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic "$TOPIC" 2>/dev/null | awk -F: '{s+=$3} END {print s}')
T2=$(now)
"$ROOT/infra/run-job.sh" live "$V2" --uc 1,2,3,4 --rule-version v2 --model-versions forecast_m3_7d=v2,eew_magnitude=v1 \
  --chunks-topic "$TOPIC" 2>&1 | grep -E "JobID|replay line" | tee "$OUT/submit_v2.log"
J2=""; until [[ -n "$J2" ]]; do J2=$(jid "$V2" 2>/dev/null || true); sleep 0.5; done
until [[ $(REST /jobs/$J2 | "$PY" -c "import sys,json;print(json.load(sys.stdin)['state'])") == RUNNING ]]; do sleep 0.5; done
T2R=$(now)
until [[ $(wm "$J2") -ge $TARGET ]]; do sleep 1; done
T2D=$(now)
echo "v2: submit $T2, RUNNING $T2R (+$(( T2R - T2 )) ms), caught up to end of day $T2D (+$(( T2D - T2 )) ms after submit, $(( T2D - T2R )) ms after RUNNING); log $N messages" | tee -a "$OUT/catchup.log"
"$PY" - "$OUT/catchup.json" "$N" "$T1" "$TP" "$T1D" "$T2" "$T2R" "$T2D" <<'PY'
import json, sys
out, n, t1, tp, t1d, t2, t2r, t2d = sys.argv[1], *map(int, sys.argv[2:])
json.dump({"topic_messages": n, "v1_submit": t1, "producer_done": tp, "v1_at_end": t1d, "v2_submit": t2,
           "v2_running": t2r, "v2_at_end": t2d, "v1_submit_to_end_s": (t1d - t1) / 1000,
           "v2_submit_to_end_s": (t2d - t2) / 1000, "v2_running_to_end_s": (t2d - t2r) / 1000,
           "v2_catchup_msgs_per_s_after_running": round(n / max(1e-3, (t2d - t2r) / 1000))}, open(out, "w"), indent=1)
PY
# son checkpoint'ler (dosyalar commit edilsin), sonra iki job savepoint'le durur
sleep 70
bash "$ROOT/scripts/stop-live.sh" "$V1" | tee -a "$OUT/catchup.log"
bash "$ROOT/scripts/stop-live.sh" "$V2" | tee -a "$OUT/catchup.log"
echo "done: $V1, $V2"
