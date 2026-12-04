#!/usr/bin/env bash
# Seismic Pulse job'ını provenance bilgisiyle gönderir (Launcher, spec §5 deney 6).
#   infra/run-job.sh live    RUN_ID [--uc 1,2 --lateness-ms 1000 ...]   (detached; experiment_runs hemen yazılır)
#   infra/run-job.sh bounded RUN_ID [--start ISO --end ISO ...]        (attached; satır başta, end_time bitişte)
#   SAVEPOINT=<chk yolu> infra/run-job.sh live RUN_ID ... --resume       (aynı run_id ile checkpoint'ten devam)
# Ekler: --code-commit (git HEAD, değişiklik varsa -dirty), --replay-speed/--replay-offset-ms (replay_log.jsonl'deki
# son waveform satırı; REPLAY_LOG ile değiştirilebilir).
set -e
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MODE=$1; RUN_ID=$2; shift 2 || { echo "kullanım: $0 live|bounded RUN_ID [argümanlar]"; exit 2; }
COMMIT=$(git -C "$ROOT" rev-parse --short=12 HEAD)
# jar'a giren her şey: kod, kurallar, modeller, statik özellik dosyaları (takip edilmeyen dosyalar dahil)
[[ -z "$(git -C "$ROOT" status --porcelain -- flink-job/src flink-job/pom.xml rules models features)" ]] || COMMIT="$COMMIT-dirty"
REPLAY_LOG=${REPLAY_LOG:-$ROOT/replay_log.jsonl}
extra=()
if [[ -f "$REPLAY_LOG" ]]; then
  read -r SPEED OFFSET < <(python3 - "$REPLAY_LOG" <<'PY'
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1]) if l.strip()]
w = [r for r in rows if r.get("producer") == "waveform" and "replay_offset_ms" in r]
print(w[-1]["speed"], w[-1]["replay_offset_ms"]) if w else print("", "")
PY
)
  [[ -n "$SPEED" ]] && extra+=(--replay-speed "$SPEED" --replay-offset-ms "$OFFSET")
fi
detach=(); [[ "$MODE" == live ]] && detach=(-d)
# Checkpoint/savepoint'ten devam (deney 4): SAVEPOINT=hdfs://namenode:8020/flink/checkpoints/<job>/chk-N ... --resume
[[ -n "$SAVEPOINT" ]] && detach+=(-s "$SAVEPOINT")
exec "$ROOT/infra/flink-run.sh" "${detach[@]}" -c edu.hpdp.seismicpulse.Launcher \
  --mode "$MODE" --run-id "$RUN_ID" --code-commit "$COMMIT" "${extra[@]}" "$@"
