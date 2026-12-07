#!/usr/bin/env bash
# Deney 2 (geç veri duyarlılığı, spec §5): bir gün × jitter 0 / 5 s × L 1 / 5 s.
#   scripts/exp2_late.sh produce     # iki topic: seis.exp2.j0.chunks, seis.exp2.j5.chunks (aynı gün, --speed max)
#   scripts/exp2_late.sh run         # dört bounded koşu (+ jitter 5 / L 1 ajanda payı 0 kontrolü) → sayımlar
# Gün: 2019-07-06 (M7.1), tam tier (40 istasyon). Bounded okuma topic'in ürettiği sırayı birebir tekrar eder
# (jitter producer'da sıralamayı değiştirir), böylece koşular tekrarlanabilir. Jitter'li koşular ajanda payını
# açıkça verir (--agenda-slack-ms 10000; docs/report_notes.md "Ajanda payı"); karşılaştırma için j0 koşuları da aynı
# payla. Ek koşu exp2-j5-L1000-s0: aynı girdi pay 0 → UC2'de watermark'tan sonra gelen trigger sayısı (log).
set -e -o pipefail
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1
PY="$ROOT/.venv/bin/python"; [[ -x "$PY" ]] || PY="$ROOT/.venv/Scripts/python.exe"; [[ -x "$PY" ]] || PY=python3
DAY0=2019-07-06T00:00:00Z; DAY1=2019-07-07T00:00:00Z
K="docker exec seismic-kafka-1 /opt/kafka/bin"
case "$1" in
  produce)
    for j in 0 5; do
      $K/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic seis.exp2.j$j.chunks \
        --partitions 12 --replication-factor 1 --config retention.ms=-1 --config max.message.bytes=2097152 2>&1 | grep -v WARN || true
      "$PY" "$ROOT/py/produce_to.py" waveform seis.exp2.j$j.chunks --stations all --start $DAY0 --end $DAY1 \
        --speed max --jitter $j --seed 0 --cache "$ROOT/cache/waveforms" &
    done
    wait ;;
  run)
    for j in 0 5; do for L in 1000 5000; do
      "$ROOT/infra/run-job.sh" bounded exp2-j$j-L$L --uc 1,2 --chunks-topic seis.exp2.j$j.chunks --start $DAY0 --end $DAY1 \
        --lateness-ms $L --agenda-slack-ms 10000 2>&1 | tee -a "$ROOT/results/exp2_runs.log" | { grep -E "JobID|xception|sonuç" || true; }
    done; done
    "$ROOT/infra/run-job.sh" bounded exp2-j5-L1000-s0 --uc 1,2 --chunks-topic seis.exp2.j5.chunks --start $DAY0 --end $DAY1 \
      --lateness-ms 1000 --agenda-slack-ms 0 2>&1 | tee -a "$ROOT/results/exp2_runs.log" | { grep -E "JobID|xception|sonuç" || true; } ;;
  *) echo "kullanım: $0 produce|run"; exit 2 ;;
esac
