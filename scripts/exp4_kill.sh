#!/usr/bin/env bash
# Deney 4 (fault tolerance, spec §5): live job M7.1 saatinde öldürülür ve yeniden başlar.
#   scripts/exp4_kill.sh RUN_ID [KILL_EVENT_ISO] [DOWN_S]
# 1) 2019-07-06 02:45–04:15 tam tier (40 istasyon) koşuya özel topic'e (silinip yeniden kurulur) --speed 10 (9 dk).
# 2) Live job (UC1–UC4, forecast_m3_7d v1 + eew_magnitude v1; checkpoint 10 s) topic'i ve kanonik katalogu okur.
# 3) Olay zamanı KILL_EVENT_ISO'ya (varsayılan 03:25, M7.1 03:19:53'ten sonra) gelince TaskManager konteyneri SIGKILL
#    ile öldürülür, DOWN_S (varsayılan 15) s sonra yeniden başlatılır. Flink job'ı son tamamlanmış checkpoint'ten
#    otomatik kurtarır (aynı job, aynı run_id; restart stratejisi: checkpointing açıkken varsayılan exponential-delay).
# 4) Kurtarma süresi: kill → bu run_id'nin seis.triggers'taki ilk kaydı / ilk yeni anahtarı. Kill anı ve Kafka
#    CreateTime aynı saatten (Docker VM: jobmanager konteynerinin `date`'i) alınır. Flink REST'in durum zamanları
#    (RUNNING → RESTARTING → RUNNING) de kaydedilir.
# 5) Durdurma (savepoint), bounded referans ve Hive karşılaştırması (ufuk = aralık sonu − 10 dk; infra/hive/exp4_faults.hql).
set -e -o pipefail
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1
RUN=${1:?run_id}; KILL_ISO=${2:-2019-07-06T03:25:00Z}; DOWN=${3:-15}
# UC1–UC4 (spec: trigger, aday, alarm ve forecast kaybolmamalı); UC=1,2,4 ile UC3'süz koşulabilir
UC=${UC:-1,2,3,4}; MV=forecast_m3_7d=v1,eew_magnitude=v1
TOPIC=seis.exp4.$RUN.chunks; START=2019-07-06T02:45:00Z; END=2019-07-06T04:15:00Z; SPEED=10
PY="$ROOT/.venv/bin/python"; [[ -x "$PY" ]] || PY="$ROOT/.venv/Scripts/python.exe"; [[ -x "$PY" ]] || PY=python3
OUT="$ROOT/results/exp4-$RUN"; mkdir -p "$OUT"
K="docker exec seismic-kafka-1 /opt/kafka/bin"
vmnow() { docker exec seismic-jobmanager-1 date +%s%3N; }
ev() { "$PY" -c "import sys,datetime as d; print(int(d.datetime.fromisoformat(sys.argv[1].replace('Z','+00:00')).timestamp()*1000))" "$1"; }

# tek producer koşusu: topic silinir ve yeniden kurulur (A1 varsayımı: gönderim sırası = bitiş sırası)
$K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --if-exists --topic "$TOPIC" >/dev/null 2>&1 || true
sleep 3
$K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$TOPIC" --partitions 12 --replication-factor 1 \
  --config retention.ms=-1 --config max.message.bytes=2097152 2>&1 | grep -v WARN || true
WZ=$(( ($(date +%s) + 90) * 1000 ))
"$PY" "$ROOT/py/produce_to.py" waveform "$TOPIC" --stations all --start $START --end $END --speed $SPEED \
  --wall-zero $WZ --cache "$ROOT/cache/waveforms" > "$OUT/producer.log" 2>&1 &
# producer'ın replay_log satırı (bu wall_zero ile) yazılmadan job gönderilmez: run-job doğru replay_offset'i seçsin
until grep -q "\"wall_zero_ms\": $WZ" "$ROOT/replay_log.jsonl" 2>/dev/null; do sleep 1; done
"$ROOT/infra/run-job.sh" live "$RUN" --uc $UC --model-versions $MV --chunks-topic "$TOPIC" --start $START \
  --checkpoint-ms 10000 2>&1 | tee "$OUT/submit.log" | { grep -E "run-job|JobID" || true; }
JOB=$(grep -o "JobID [0-9a-f]*" "$OUT/submit.log" | awk '{print $2}')
# kill anı: olay zamanı KILL_ISO'nun duvar saati karşılığı (wall_zero + (olay − başlangıç) / hız; host saatiyle bekler)
KILL_WALL=$(( WZ + ( $(ev $KILL_ISO) - $(ev $START) ) / SPEED ))
while (( $(date +%s%3N) < KILL_WALL )); do sleep 0.2; done
KILLED=$(vmnow)
docker kill --signal KILL seismic-taskmanager-1 >/dev/null
echo "kill (VM saati): $KILLED ms, olay zamanı ≈ $KILL_ISO; host−VM saat farkı: $(( $(date +%s%3N) - $(vmnow) )) ms" | tee "$OUT/kill.log"
sleep "$DOWN"
docker start seismic-taskmanager-1 >/dev/null
echo "taskmanager yeniden başladı (VM saati): $(vmnow) ms" | tee -a "$OUT/kill.log"
wait  # producer biter
echo "producer bitti" | tee -a "$OUT/kill.log"
sleep 30  # son checkpoint'ler
docker exec seismic-jobmanager-1 curl -s "localhost:8081/jobs/$JOB" > "$OUT/job_rest.json" || true
docker exec seismic-jobmanager-1 curl -s "localhost:8081/jobs/$JOB/exceptions" > "$OUT/job_exceptions.json" || true
docker exec seismic-jobmanager-1 curl -s "localhost:8081/jobs/$JOB/checkpoints" > "$OUT/job_checkpoints.json" || true
"$PY" - "$OUT/job_rest.json" <<'PY' | tee -a "$OUT/kill.log"
import json, sys
j = json.load(open(sys.argv[1]))
print("REST durum zamanları:", {k: v for k, v in j.get("timestamps", {}).items() if v})
PY
# bu run'ın seis.triggers kayıtları (CreateTime = TaskManager'ın yayın anı, VM saati)
$K/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic seis.triggers --from-beginning \
  --timeout-ms 30000 --property print.timestamp=true 2>/dev/null | grep "\"$RUN\"" > "$OUT/triggers_kafka.txt" || true
"$PY" - "$OUT/triggers_kafka.txt" "$KILLED" <<'PY' | tee -a "$OUT/kill.log"
import json, re, sys
killed = int(sys.argv[2]); before, after = set(), []
for line in open(sys.argv[1], encoding="utf-8"):
    m = re.match(r"CreateTime:(\d+)\s+(.*)", line.strip())
    if not m:
        continue
    ts, r = int(m.group(1)), json.loads(m.group(2))
    key = (r["seed_id"], r["kind"], r["trigger_event_ms"])
    (before.add(key) if ts <= killed else after.append((ts, key)))
after.sort()
first = after[0][0] if after else None
new = next((ts for ts, k in after if k not in before), None)
dups = sum(1 for _, k in after if k in before)
print(f"kafka seis.triggers: kill öncesi {len(before)} anahtar, sonrası {len(after)} kayıt, {dups} tekrar (AT_LEAST_ONCE)")
print(f"kurtarma: kill → ilk çıktı {first - killed if first else None} ms, kill → ilk yeni anahtar {new - killed if new else None} ms")
PY
echo "HZ=$(( $(ev $END) - 600000 ))" > "$OUT/horizon.env"
echo "sonraki: scripts/stop-live.sh $RUN; infra/run-job.sh bounded ${RUN}-ref --uc $UC --model-versions $MV \\"
echo "  --chunks-topic $TOPIC --start $START --end $END; scripts/hive.sh -f infra/hive/repair.hql; scripts/hive.sh \\"
echo "  --hivevar run=$RUN --hivevar ref=${RUN}-ref --hivevar hz=\$HZ -f infra/hive/exp4_faults.hql"
