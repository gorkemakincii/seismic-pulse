#!/usr/bin/env bash
# Deney 4 (fault tolerance, spec §5): live job M7.1 saatinde öldürülür ve yeniden başlar.
#   scripts/exp4_kill.sh RUN_ID [KILL_EVENT_ISO] [DOWN_S]
# 1) 2019-07-06 02:45–04:15 tam tier (40 istasyon) ayrı topic'e --speed 10 (9 dk) basılır.
# 2) Live job (UC1, UC2, UC4 + eew_magnitude v1; checkpoint 10 s) topic'i okur.
# 3) Olay zamanı KILL_EVENT_ISO'ya (varsayılan 03:25, M7.1 03:19:53'ten sonra) geldiğinde TaskManager konteyneri
#    SIGKILL ile öldürülür, DOWN_S (varsayılan 15) saniye sonra yeniden başlatılır. Flink job'ı son tamamlanmış
#    checkpoint'ten otomatik kurtarır (aynı job, aynı run_id).
# 4) Kurtarma süresi: kill → Kafka'da (seis.triggers) bu run_id'nin kill'den sonraki ilk kaydı.
# Sonra: scripts/stop-live.sh RUN_ID; bounded referans; scripts/hive.sh ... -f infra/hive/exp4_faults.hql
set -e
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1
RUN=${1:?run_id}; KILL_ISO=${2:-2019-07-06T03:25:00Z}; DOWN=${3:-15}
TOPIC=seis.exp4.chunks; START=2019-07-06T02:45:00Z; END=2019-07-06T04:15:00Z; SPEED=10
PY="$ROOT/.venv/Scripts/python.exe"; [[ -x "$PY" ]] || PY=python3
OUT="$ROOT/results/exp4-$RUN"; mkdir -p "$OUT"
K="docker exec seismic-kafka-1 /opt/kafka/bin"
$K/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $TOPIC --partitions 12 \
  --replication-factor 1 --config retention.ms=-1 --config max.message.bytes=2097152 2>&1 | grep -v WARN || true
WZ=$(( ($(date +%s) + 90) * 1000 ))
"$PY" "$ROOT/py/produce_to.py" waveform $TOPIC --stations all --start $START --end $END --speed $SPEED \
  --wall-zero $WZ --cache "$ROOT/cache/waveforms" > "$OUT/producer.log" 2>&1 &
sleep 5
"$ROOT/infra/run-job.sh" live "$RUN" --uc 1,2,4 --model-versions eew_magnitude=v1 --chunks-topic $TOPIC --start $START \
  --checkpoint-ms 10000 2>&1 | grep -E "run-job|JobID" | tee "$OUT/submit.log"
# kill anı: olay zamanı KILL_ISO'nun duvar saati karşılığı (wall_zero + (olay − başlangıç) / hız)
ev() { "$PY" -c "import sys,datetime as d; print(int(d.datetime.fromisoformat(sys.argv[1].replace('Z','+00:00')).timestamp()*1000))" "$1"; }
KILL_WALL=$(( WZ + ( $(ev $KILL_ISO) - $(ev $START) ) / SPEED ))
while (( $(date +%s%3N) < KILL_WALL )); do sleep 0.2; done
KILLED=$(date +%s%3N)
docker kill --signal KILL seismic-taskmanager-1 >/dev/null
echo "kill: $(date -u -d @$((KILLED/1000)) +%FT%TZ) ($KILLED ms), olay zamanı ≈ $KILL_ISO" | tee "$OUT/kill.log"
sleep "$DOWN"
docker start seismic-taskmanager-1 >/dev/null
STARTED=$(date +%s%3N)
echo "taskmanager yeniden başladı: $STARTED ms (kapalı $(( (STARTED - KILLED) / 1000 )) s)" | tee -a "$OUT/kill.log"
wait  # producer biter
echo "producer bitti" | tee -a "$OUT/kill.log"
# bu run'ın seis.triggers kayıtları (Kafka zaman damgası = üretim anı): kill'den sonraki ilk kayıt ve ilk YENİ anahtar
$K/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic seis.triggers --from-beginning   --timeout-ms 30000 --property print.timestamp=true 2>/dev/null | grep "\"$RUN\"" > "$OUT/triggers_kafka.txt" || true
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
