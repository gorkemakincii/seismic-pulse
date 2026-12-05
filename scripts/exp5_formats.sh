#!/usr/bin/env bash
# Deney 5 (performans, spec §5): HDFS bayt ve bir sorgunun süresi, Avro (live) ↔ Parquet (bounded), aynı run çifti.
#   scripts/exp5_formats.sh LIVE_RUN BOUNDED_RUN [TEKRAR]
# Bayt: tablo dizinlerinin toplamı (hdfs dfs -du; dizinler birden çok koşu içerir → koşuya ait dosyalar ayrıca sayılır
# değil, tablo başına toplam; aynı koşu çifti için satır sayıları da verilir). Sorgu: UC1 station_health gün özetleri
# (tam tarama + gruplama), her biçimde TEKRAR (varsayılan 3) kez, beeline'ın ölçtüğü süre.
set -e
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1
LIVE=${1:?live run}; BND=${2:?bounded run}; N=${3:-3}
OUT="$ROOT/results/exp5-formats-$LIVE"; mkdir -p "$OUT"
{
  echo "# HDFS bayt (tablo dizini, bütün koşular): live = Avro, bounded = Parquet"
  for t in triggers_avro candidates_avro station_health_avro predictions_avro labels_avro evaluation_avro uc4_features_avro region_profiles_pq; do
    for m in live bounded; do
      docker exec seismic-namenode-1 hdfs dfs -du -s /seismic/$m/$t 2>/dev/null | awk -v m=$m -v t=$t '{print t, m, $1}'
    done
  done
} | tee "$OUT/hdfs_bytes_all.txt"
# Yalnız bu koşu çiftinin dosyaları: dosya adlarında run_id yok → satır sayısına göre bayt/satır tahmini yerine, koşuya
# ait dosyalar Hive'ın INPUT__FILE__NAME'i ile bulunur ve boyutları toplanır.
for pair in "station_health_avro:station_health_bounded" "triggers_avro:triggers_bounded"; do
  a=${pair%%:*}; b=${pair#*:}
  for spec in "$a:$LIVE:live/$a" "$b:$BND:bounded/${a}"; do
    tbl=${spec%%:*}; rest=${spec#*:}; run=${rest%%:*}
    "$ROOT/scripts/hive.sh" --outputformat=tsv2 -e "SELECT DISTINCT INPUT__FILE__NAME FROM $tbl WHERE run_id = '$run'" \
      | grep hdfs | sed 's#hdfs://namenode:8020##' > "$OUT/files_$tbl.txt"
    docker cp "$OUT/files_$tbl.txt" seismic-namenode-1:/tmp/files_$tbl.txt >/dev/null
    bytes=$(docker exec seismic-namenode-1 bash -c "xargs -a /tmp/files_$tbl.txt hdfs dfs -du -s 2>/dev/null | awk '{s+=\$1} END{print s}'")
    rows=$("$ROOT/scripts/hive.sh" --outputformat=tsv2 -e "SELECT count(*) FROM $tbl WHERE run_id = '$run'" | tail -1)
    echo "$tbl run=$run files=$(wc -l < "$OUT/files_$tbl.txt") bytes=$bytes rows=$rows" | tee -a "$OUT/run_bytes.txt"
  done
done
Q="SELECT seed_id, count(*) AS minutes, sum(chunks) AS chunks, sum(chunks_too_late) AS late, round(sum(gap_seconds), 1) AS gap_s FROM %s WHERE run_id = '%s' GROUP BY seed_id ORDER BY chunks DESC LIMIT 5"
# Süreye beeline/docker exec başlangıcı da girer: aynı yoldan "SELECT 1" taban süresi ölçülür, raporda çıkarılır.
for i in $(seq 1 "$N"); do
  t0=$(date +%s%3N); "$ROOT/scripts/hive.sh" -e "SELECT 1" >/dev/null; t1=$(date +%s%3N)
  echo "taban deneme=$i süre_ms=$((t1 - t0))" | tee -a "$OUT/query_times.txt"
  for spec in "station_health_avro:$LIVE" "station_health_bounded:$BND"; do
    tbl=${spec%%:*}; run=${spec#*:}
    t0=$(date +%s%3N)
    "$ROOT/scripts/hive.sh" -e "$(printf "$Q" "$tbl" "$run")" > "$OUT/query_$tbl.txt"
    t1=$(date +%s%3N)
    echo "$tbl deneme=$i süre_ms=$((t1 - t0))" | tee -a "$OUT/query_times.txt"
  done
done
