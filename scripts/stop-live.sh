#!/usr/bin/env bash
# Live koşuyu savepoint ile durdurur (flink stop): açık Avro dosyaları commit edilir, son satırlar HDFS'te görünür.
# Ardından experiment_runs satırının end_time'ı yazılmaz (live koşu sürekli bir akıştır; bitiş anı bu script'in çıktısında).
#   scripts/stop-live.sh RUN_ID
set -e
export MSYS_NO_PATHCONV=1
RUN=$1; [[ -n "$RUN" ]] || { echo "kullanım: $0 RUN_ID"; exit 2; }
J=$(docker exec seismic-jobmanager-1 bash -c "curl -s localhost:8081/jobs/overview" \
    | tr '{' '\n' | grep "\"name\":\"seismic-pulse live $RUN\"" | grep '"state":"RUNNING"' | grep -o '"jid":"[a-f0-9]*"' | cut -d'"' -f4)
[[ -n "$J" ]] || { echo "koşan live job yok: $RUN"; exit 1; }
docker exec seismic-jobmanager-1 flink stop --savepointPath hdfs://namenode:8020/flink/savepoints/$RUN "$J" | grep -E "Savepoint completed|savepoint" || true
echo "durduruldu: $RUN ($J) $(date -u +%Y-%m-%dT%H:%M:%SZ)"
