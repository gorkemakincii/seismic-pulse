#!/usr/bin/env bash
# Job jar'ını derler ve Java testlerini koşar (Linux konteyneri: JDK/Maven gerekmez; Windows'ta doğrudan
# koşan testlerden biri Hadoop winutils ister, biri Türkçe yerelde Kafka'nın "earlıest" hatasına düşer).
#   infra/build-job.sh [MAVEN ARGÜMANLARI]     varsayılan: -q package
# Küme çalışıyorsa konteyner onun ağına girer ve gerçek Kafka isteyen 3 test de koşar; yoksa o testler atlanır.
# Kendi JDK 21 + Maven'ıyla (Linux/macOS): cd flink-job && mvn -q package
set -e -o pipefail
export MSYS_NO_PATHCONV=1   # Git Bash konteyner yollarını (/w) Windows yoluna çevirmesin
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
M2="$(mkdir -p ~/.m2 && cd ~/.m2 && { pwd -W 2>/dev/null || pwd; })"
NET=()
if docker network inspect seismic_default >/dev/null 2>&1; then
  NET=(--network seismic_default -e KAFKA_BOOTSTRAP=kafka:19092)
fi
[[ $# -gt 0 ]] || set -- -q package
docker run --rm "${NET[@]}" -v "$ROOT:/w" -v "$M2:/root/.m2" -w /w/flink-job maven:3.9.12-eclipse-temurin-21 mvn "$@"
ls -l "$ROOT"/flink-job/target/seismic-pulse-flink-*.jar
