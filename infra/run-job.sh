#!/usr/bin/env bash
# Seismic Pulse job'ını provenance bilgisiyle gönderir (Launcher, spec §5 deney 6).
#   infra/run-job.sh live    RUN_ID [--uc 1,2 --lateness-ms 1000 ...]   (detached; experiment_runs hemen yazılır)
#   infra/run-job.sh bounded RUN_ID [--start ISO --end ISO ...]        (attached; satır başta, end_time bitişte)
#   SAVEPOINT=<chk yolu> infra/run-job.sh live RUN_ID ... --resume       (aynı run_id ile checkpoint'ten devam)
#   PARALLELISM=4 infra/run-job.sh bounded RUN_ID ...                    (job paralelliği; varsayılan küme ayarı 2)
# Ekler: --code-commit (git HEAD, değişiklik varsa -dirty; teslim zip'inde COMMIT dosyası), --replay-speed/--replay-offset-ms (replay_log.jsonl'deki
# son waveform satırı; REPLAY_LOG ile değiştirilebilir).
set -e
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1  # Git Bash (Windows): docker exec yolları çevrilmesin; ROOT zaten C:/... biçimindedir
MODE=$1; RUN_ID=$2; shift 2 || { echo "usage: $0 live|bounded RUN_ID [arguments]"; exit 2; }
if [[ -e "$ROOT/.git" ]]; then
  COMMIT=$(git -C "$ROOT" rev-parse --short=12 HEAD)
  # jar'a giren her şey: kod, kurallar, modeller, statik özellik dosyaları (takip edilmeyen dosyalar dahil)
  [[ -z "$(git -C "$ROOT" status --porcelain -- flink-job/src flink-job/pom.xml rules models features)" ]] || COMMIT="$COMMIT-dirty"
elif [[ -f "$ROOT/COMMIT" ]]; then   # teslim zip'i: scripts/package.sh paketlenen commit'i bu dosyaya yazar
  COMMIT=$(tr -d '[:space:]' < "$ROOT/COMMIT")
else
  COMMIT=unknown
fi
REPLAY_LOG=${REPLAY_LOG:-$ROOT/replay_log.jsonl}
# Windows'ta python3 yok (ya da Store yönlendiricisi): önce projenin venv'i
PY=""; for c in "$ROOT/.venv/Scripts/python.exe" "$ROOT/.venv/bin/python" python3 python; do
  if "$c" -c 'import sys; sys.exit(0 if sys.version_info >= (3, 8) else 1)' >/dev/null 2>&1; then PY=$c; break; fi
done
extra=()
if [[ -f "$REPLAY_LOG" ]]; then
  [[ -n "$PY" ]] || { echo "run-job: python not found, cannot read replay_offset_ms" >&2; exit 2; }
  # Job'ın okuduğu chunk topic'ine yazan son waveform başlangıç satırı (producer job'dan önce başlatılır;
  # kursun producer'ı topic yazmaz → seis.waveform.chunks; py/produce_to.py topic'i ekler). Seçilen satır yazdırılır.
  TOPIC=seis.waveform.chunks; prev=""; UCS=""; LAT=1000; SLACK=""
  for x in "$@"; do
    case "$prev" in --chunks-topic) TOPIC=$x ;; --uc) UCS=$x ;; --lateness-ms) LAT=$x ;; --agenda-slack-ms) SLACK=$x ;; esac
    prev=$x
  done
  # --uc 3 tek başına waveform topic'ini okumaz: replay satırı (waveform producer'ının) eklenmez
  [[ "$UCS" == 3 ]] && TOPIC=""
  read -r SPEED OFFSET JITTER < <("$PY" - "$REPLAY_LOG" "$TOPIC" <<'PY' | tr -d '\r'
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1]) if l.strip()]
w = [r for r in rows if r.get("producer") == "waveform" and "replay_offset_ms" in r
     and r.get("topic", "seis.waveform.chunks") == sys.argv[2]]
if w:
    print(f"run-job: replay line {w[-1].get('start')}..{w[-1].get('end')} speed={w[-1]['speed']} "
          f"jitter={w[-1].get('jitter_s')} wall_zero={w[-1].get('wall_zero_ms')}", file=sys.stderr)
    print(w[-1]["speed"], w[-1]["replay_offset_ms"], int(float(w[-1].get("jitter_s") or 0) * 1000))
else:
    print("-", "-", 0)  # boş alan read ile kayardı
PY
)
  [[ "$SPEED" == "-" ]] && SPEED=""
  [[ -n "$SPEED" ]] && extra+=(--replay-speed "$SPEED" --replay-offset-ms "$OFFSET")
  # Jitter > L iken UC1 geç bir chunk'ın trigger'ını UC2 watermark'ının gerisinde yayabilir (docs/report_notes.md
  # "Ajanda payı"): pay verilmemişse jitter + max_chunk (2 s) kadar pay eklenir ve yazdırılır.
  if [[ -n "$JITTER" && "$JITTER" -gt "$LAT" && -z "$SLACK" ]]; then
    extra+=(--agenda-slack-ms $(( JITTER + 2000 )))
    echo "run-job: jitter ${JITTER} ms > L ${LAT} ms → --agenda-slack-ms $(( JITTER + 2000 ))" >&2
  fi
fi
detach=(); [[ "$MODE" == live ]] && detach=(-d)
# Checkpoint/savepoint'ten devam (deney 4): SAVEPOINT=hdfs://namenode:8020/flink/checkpoints/<job>/chk-N ... --resume
[[ -n "$SAVEPOINT" ]] && detach+=(-s "$SAVEPOINT")
# Paralellik (deney 5: PARALLELISM=1|2|4; varsayılan küme ayarı 2). Etkin değeri Launcher experiment_runs.args'a yazar.
[[ -n "$PARALLELISM" ]] && detach+=(-p "$PARALLELISM")
exec "$ROOT/infra/flink-run.sh" "${detach[@]}" -c edu.hpdp.seismicpulse.Launcher \
  --mode "$MODE" --run-id "$RUN_ID" --code-commit "$COMMIT" "${extra[@]}" "$@"
