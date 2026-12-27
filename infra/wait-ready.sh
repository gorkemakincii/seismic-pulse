#!/usr/bin/env bash
# `infra/compose.sh up` konteynerler başlayınca döner; servisler sonra açılır. HDFS'e datanode kayıt olana, HiveServer2
# sorgu yanıtlayana kadar bekler ve Flink ile çıktı dizinlerini HDFS'te açar. infra/recover.sh de bunu kullanır.
#   infra/wait-ready.sh [SANİYE]     her servis için üst sınır, varsayılan 300; aşılırsa hata koduyla çıkar
set -e
export MSYS_NO_PATHCONV=1  # Git Bash (Windows): docker exec yolları çevrilmesin
LIMIT=${1:-300}
until_ok() {  # ad komut...
  local name=$1 end=$((SECONDS + LIMIT)); shift
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < end)) || { echo "$name $LIMIT s içinde hazır olmadı (docker ps, docker logs)" >&2; exit 1; }
    sleep 3
  done
  echo "hazır: $name"
}
live_datanode() { docker exec seismic-namenode-1 hdfs dfsadmin -report 2>/dev/null | grep 'Live datanodes (1)'; }
until_ok Kafka docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
until_ok HDFS live_datanode
until_ok "HDFS dizinleri" docker exec seismic-namenode-1 bash -c \
  'hdfs dfs -mkdir -p /flink/checkpoints /seismic && hdfs dfs -chmod 777 /flink /flink/checkpoints /seismic'
until_ok HiveServer2 docker exec seismic-hiveserver2-1 beeline -u jdbc:hive2://localhost:10000 -e 'select 1'
