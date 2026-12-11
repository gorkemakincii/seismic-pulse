#!/usr/bin/env bash
# Uçtan uca duman testi (Docker kümesi gerekir; ~5 dk): script'lerin ve job'ın birlikte çalıştığını doğrular.
#   scripts/smoke_test.sh [TAG]
# 10 dakikalık Dev tier penceresi (2019-07-06 03:15–03:25, M7.1 dahil) koşuya özel bir topic'e kursun producer'ıyla
# basılır; aynı topic live (run-job.sh live → stop-live.sh) ve bounded (run-job.sh bounded) koşulur; Hive'da sayılır,
# dışarı alınır, py/reconcile.py live = bounded'ı (kuyruk dışında) ve kursun scorer'ı bounded koşuyu doğrular.
# Kullanılan: py/produce_to.py, infra/run-job.sh, infra/flink-run.sh, scripts/stop-live.sh (+ set_end_time.py),
# scripts/hive.sh, scripts/export.sh, py/reconcile.py, kursun scorer'ı. Çıktı: results/smoke-TAG/; topic sonda silinir.
# Uyarı: export.sh yerel export/seismic altındaki ilgili tablo dizinlerini yeniler.
set -e -o pipefail
export MSYS_NO_PATHCONV=1
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
TAG=${1:-$(date +%Y%m%d%H%M%S)}
START=2019-07-06T03:15:00Z; END=2019-07-06T03:25:00Z
TOPIC=seis.smoke.$TAG.chunks; LIVE=smoke-$TAG-live; BND=smoke-$TAG-bounded
PY="$ROOT/.venv/bin/python"; [[ -x "$PY" ]] || PY="$ROOT/.venv/Scripts/python.exe"; [[ -x "$PY" ]] || PY=python3
OUT="$ROOT/results/smoke-$TAG"; mkdir -p "$OUT"
K() { docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 "$@" 2>&1 | grep -v '^WARNING' || true; }
REST() { docker exec seismic-jobmanager-1 curl -s "localhost:8081$1"; }
jid() { REST /jobs/overview | "$PY" -c "import sys,json;print(next(j['jid'] for j in json.load(sys.stdin)['jobs'] if j['name']=='seismic-pulse live '+sys.argv[1] and j['state']=='RUNNING'))" "$1"; }
wm() { local v; v=$(REST "/jobs/$1" | "$PY" -c "import sys,json;print(next(v['id'] for v in json.load(sys.stdin)['vertices'] if v['name'].startswith('uc4-magnitude')))")
       REST "/jobs/$1/vertices/$v/watermarks" | "$PY" -c "import sys,json;d=json.load(sys.stdin);print(min(int(x['value']) for x in d) if d else -1)"; }
fail() { echo "SMOKE FAIL: $*" | tee -a "$OUT/result.txt"; exit 1; }
cleanup() { K --delete --if-exists --topic "$TOPIC" >/dev/null; }
trap cleanup EXIT
: > "$OUT/result.txt"

docker ps --format '{{.Names}}' | grep -q seismic-jobmanager-1 || fail "küme çalışmıyor (bash infra/compose.sh up -d)"
K --create --topic "$TOPIC" --partitions 12 --replication-factor 1 --config max.message.bytes=2097152 >/dev/null
"$PY" "$ROOT/py/produce_to.py" waveform "$TOPIC" --stations dev --start $START --end $END --speed max \
  --cache "$ROOT/cache/waveforms" > "$OUT/producer.log" 2>&1 || fail "producer"
echo "1/6 producer: $(tail -1 "$OUT/producer.log" | cut -c1-120)"

ARGS=(--uc "1,2,4" --model-versions "eew_magnitude=v1" --chunks-topic "$TOPIC" --start "$START")
"$ROOT/infra/run-job.sh" live "$LIVE" "${ARGS[@]}" > "$OUT/live_submit.log" 2>&1 || fail "live gönderimi"
J=""; for _ in $(seq 1 60); do J=$(jid "$LIVE" 2>/dev/null || true); [[ -n "$J" ]] && break; sleep 2; done
[[ -n "$J" ]] || fail "live job RUNNING olmadı"
END_MS=$("$PY" -c "import datetime as d;print(int(d.datetime.fromisoformat('$END'.replace('Z','+00:00')).timestamp()*1000))")
for _ in $(seq 1 150); do [[ $(wm "$J" 2>/dev/null || echo -1) -ge $(( END_MS - 10000 )) ]] && break; sleep 2; done
[[ $(wm "$J") -ge $(( END_MS - 10000 )) ]] || fail "live watermark pencerenin sonuna ulaşmadı"
sleep 15   # son checkpoint'e kadar
bash "$ROOT/scripts/stop-live.sh" "$LIVE" > "$OUT/live_stop.log" 2>&1 || fail "stop-live"
echo "2/6 live: $J, savepoint'le durdu"

"$ROOT/infra/run-job.sh" bounded "$BND" "${ARGS[@]}" --end $END > "$OUT/bounded.log" 2>&1 || fail "bounded koşu"
grep -q "bitti" "$OUT/bounded.log" || fail "bounded koşu bitmedi"
echo "3/6 bounded: $(grep -o 'sonuç: .*' "$OUT/bounded.log")"

"$ROOT/scripts/hive.sh" -e "MSCK REPAIR TABLE triggers_avro; MSCK REPAIR TABLE triggers_bounded;" >/dev/null 2>&1
"$ROOT/scripts/hive.sh" --outputformat=tsv2 -e "SELECT 'live', count(*) FROM triggers_avro WHERE run_id = '$LIVE'
UNION ALL SELECT 'bounded', count(*) FROM triggers_bounded WHERE run_id = '$BND';" 2>/dev/null | tail -2 | tee "$OUT/hive.txt"
[[ $(awk '{print $2}' "$OUT/hive.txt" | sort -u | wc -l) -eq 1 && $(head -1 "$OUT/hive.txt" | awk '{print $2}') -gt 0 ]] \
  || fail "Hive'da live ve bounded trigger sayısı farklı ya da 0"
echo "4/6 Hive: $(tr '\n' ' ' < "$OUT/hive.txt")"

bash "$ROOT/scripts/export.sh" live:triggers_avro live:station_health_avro live:candidates_avro bounded:triggers_avro \
  bounded:station_health_avro bounded:candidates_avro bounded:predictions_avro bounded:uc4_features_avro \
  bounded:experiment_runs > "$OUT/export.log" 2>&1 || fail "export"
"$PY" "$ROOT/py/reconcile.py" "$ROOT/export/seismic" --live "$LIVE" --bounded "$BND" \
  --tables triggers_avro,station_health_avro,candidates_avro --json "$OUT/reconcile.json" > "$OUT/reconcile.txt" 2>&1 \
  || fail "reconcile"
"$PY" - "$OUT/reconcile.json" <<'PY' || fail "live ≠ bounded (reconcile.json)"
import json, sys
r = json.load(open(sys.argv[1]))
v = {t: x["verdict"] for t, x in r["tables"].items()}
print("5/6 reconcile:", v)   # candidates_final: adayların son durumları (live ufkuna kadar)
sys.exit(0 if set(v.values()) == {"IDENTICAL"} and "candidates_final" in v else 1)
PY

"$PY" "$ROOT/course-assets-v1/course-assets-v1/scorer/scorer.py" --export "$ROOT/export/seismic" --run-id "$BND" \
  --uc 1,2,4 --start $START --end $END > "$OUT/scorer.json" 2> "$OUT/scorer.err" || fail "scorer"
"$PY" - "$OUT/scorer.json" <<'PY' || fail "scorer çıktısı eksik"
import json, sys
s = json.load(open(sys.argv[1]))
u1, u2, u4 = s["uc1"], s["uc2"], s["uc4"]["v1"]
print(f"6/6 scorer: UC1 trigger {u1['triggers']} P/R {u1['precision']:.3f}/{u1['recall']:.3f}, UC2 aday "
      f"{u2['candidates']}, UC4 tahmin {u4['predictions']} (hit {u4['hits']}, FA {u4['false_alarms']})")
sys.exit(0 if u1["triggers"] and u2["candidates"] and u4["predictions"] else 1)
PY
echo "SMOKE PASS: $LIVE / $BND" | tee -a "$OUT/result.txt"
