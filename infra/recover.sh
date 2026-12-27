#!/usr/bin/env bash
# Docker daemon (ya da makine) yeniden başladıktan sonra kümeyi toparlar.
# Gözlenen (4 Ara): namenode metadata'sını kaybedip yeniden formatlanıyor → datanode "Incompatible clusterIDs"
# ile kayıt olamıyor ("0 datanode(s) running", checkpoint'ler düşer); HiveServer2 eski PID dosyası yüzünden açılmıyor.
# Kursun compose'unda HDFS ve metastore için volume yok: HDFS içeriği ve Hive tabloları SİLİNİR.
# Kafka verisi (kafka-data volume) korunur. Sonra: Hive DDL'i yeniden kur.
set -e
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1  # Git Bash (Windows): docker exec yolları çevrilmesin; ROOT zaten C:/... biçimindedir
"$ROOT/infra/compose.sh" up -d --force-recreate namenode datanode metastore hiveserver2 jobmanager taskmanager
"$ROOT/infra/wait-ready.sh"
"$ROOT/scripts/hive.sh" -f infra/hive/contract.hql >/dev/null
echo "küme hazır: HDFS boş, Hive sözleşme tabloları kuruldu, Kafka topic'leri korundu"
