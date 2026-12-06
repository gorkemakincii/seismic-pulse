#!/usr/bin/env bash
# Live demo (spec §8.2 "replay a short window, show triggers and candidates arriving, and query them in Hive").
#   scripts/demo.sh [RUN_ID] [START_ISO] [MINUTES] [SPEED]
# Default: 6 minutes from 2019-07-06 03:17:00Z (M7.1 at 03:19:53), full tier, --speed 4 (~1.5 min of wall clock).
# 1) A demo topic (deleted and recreated) and the course producer (py/produce_to.py; the canonical topic is untouched).
# 2) Live job: UC1 + UC2 + UC4 (eew_magnitude v1); output to HDFS Avro + Kafka seis.triggers / seis.candidates / seis.predictions.
# 3) The terminal shows this run's triggers, candidates and alerts as they arrive on Kafka (short form).
# 4) When the producer ends, the job stops with a savepoint, Hive partitions are repaired and three queries run
#    (this run's triggers, candidate states, UC4 predictions).
# Pre-demo checklist:
#   - docker ps: Kafka, namenode/datanode, Flink jobmanager/taskmanager, hiveserver2 are up
#   - no other job running in Flink (http://localhost:8081)
#   - the jar under flink-job/target/ is current (cd flink-job && mvn -q -o package)
#   - cache/waveforms holds the 2019-07-06 files (otherwise python scripts/prefetch_waveforms.py)
#   - RUN_ID not used before (the launcher rejects a used id)
set -e -o pipefail
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1
RUN=${1:-demo-$(date +%Y%m%d-%H%M%S)}; START=${2:-2019-07-06T03:17:00Z}; MIN=${3:-6}; SPEED=${4:-4}
PY="$ROOT/.venv/bin/python"; [[ -x "$PY" ]] || PY="$ROOT/.venv/Scripts/python.exe"; [[ -x "$PY" ]] || PY=python3
END=$("$PY" -c "import sys,datetime as d; t=d.datetime.fromisoformat(sys.argv[1].replace('Z','+00:00'))+d.timedelta(minutes=int(sys.argv[2])); print(t.strftime('%Y-%m-%dT%H:%M:%SZ'))" "$START" "$MIN")
TOPIC=seis.demo.chunks
K="docker exec seismic-kafka-1 /opt/kafka/bin"
OUT="$ROOT/results/demo-$RUN"; mkdir -p "$OUT"
echo "== demo $RUN: $START → $END, speed $SPEED, topic $TOPIC"

$K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --if-exists --topic $TOPIC >/dev/null 2>&1 || true
sleep 3
$K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $TOPIC --partitions 12 --replication-factor 1 \
  --config max.message.bytes=2097152 2>&1 | grep -v WARN || true

WZ=$(( ($(date +%s) + 45) * 1000 ))   # producer ve job'un hazırlanması için 45 s
"$PY" "$ROOT/py/produce_to.py" waveform $TOPIC --stations all --start $START --end $END --speed $SPEED \
  --wall-zero $WZ --cache "$ROOT/cache/waveforms" > "$OUT/producer.log" 2>&1 &
PROD=$!
until grep -q "\"wall_zero_ms\": $WZ" "$ROOT/replay_log.jsonl" 2>/dev/null; do sleep 1; done
"$ROOT/infra/run-job.sh" live "$RUN" --uc 1,2,4 --model-versions eew_magnitude=v1 --chunks-topic $TOPIC --start $START \
  2>&1 | tee "$OUT/submit.log" | grep -E "run-job|JobID"

echo "== live stream from Kafka (no Ctrl-C needed: stops by itself when the producer ends)"
for t in seis.triggers seis.candidates seis.predictions; do
  $K/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $t 2>/dev/null \
    | grep --line-buffered "\"$RUN\"" | "$PY" -u -c "
import json, sys, datetime as d
f = lambda ms: d.datetime.fromtimestamp(ms / 1000, d.timezone.utc).strftime('%H:%M:%S')
for line in sys.stdin:
    r = json.loads(line)
    if '$t' == 'seis.triggers' and r.get('kind') == 'TRIGGER_ON':
        print(f\"  trigger   {f(r['trigger_event_ms'])}  {r['seed_id']:<15} peak {r['peak_ratio']:.1f}\", flush=True)
    elif '$t' == 'seis.candidates':
        print(f\"  candidate {f(r['first_trigger_event_ms'])}  {r['candidate_id']}  {r['state']:<18} {len(r['stations'])} sta. {r.get('catalog_event_id') or ''}\", flush=True)
    elif '$t' == 'seis.predictions':
        print(f\"  UC4       {f(r['event_ms'])}  {r['entity_id']}  M̂ {r['prediction']:.2f}  {'ALARM' if r['alerted'] else ''}\", flush=True)
" | tee -a "$OUT/stream.txt" &
done
wait $PROD
sleep 20   # son chunk'lar sıralama tamponundan ve ajandadan çıksın
pkill -f "kafka-console-consumer" 2>/dev/null || true
docker exec seismic-kafka-1 pkill -f ConsoleConsumer 2>/dev/null || true

echo "== stop (savepoint) + Hive"
"$ROOT/scripts/stop-live.sh" "$RUN"
# yalnız demo tabloları (bütün tabloların onarımı dakikalar sürer)
"$ROOT/scripts/hive.sh" -e "MSCK REPAIR TABLE triggers_avro; MSCK REPAIR TABLE candidates_avro;
MSCK REPAIR TABLE predictions_avro;" >/dev/null 2>&1
"$ROOT/scripts/hive.sh" -e "
SELECT seed_id, kind, from_unixtime(CAST(trigger_event_ms/1000 AS BIGINT)) AS t, round(peak_ratio,1) AS peak_ratio
FROM triggers_avro WHERE run_id='$RUN' AND kind='TRIGGER_ON' ORDER BY t LIMIT 15;
SELECT candidate_id, state, size(stations) AS n_sta, catalog_event_id FROM candidates_avro WHERE run_id='$RUN' ORDER BY candidate_id, state;
SELECT entity_id, round(prediction,2) AS m_hat, alerted, emitted_wall_ms - third_chunk_arrival_wall_ms AS e2e_ms
FROM predictions_avro WHERE run_id='$RUN' AND model_name='eew_magnitude' ORDER BY m_hat DESC LIMIT 5;" 2>/dev/null | tee "$OUT/hive.txt"
echo "== saved: $OUT"
