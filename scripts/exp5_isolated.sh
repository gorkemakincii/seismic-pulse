#!/usr/bin/env bash
# Deney 5, sorgu süresi (Doğrulama 2 bulgusu): ilk ölçümde iki sorgu da tablonun bütün koşularını tarıyordu (run_id
# partition değil) → biçim farkı veri hacmi ve dosya sayısıyla karışıyordu. Burada yalnız bu koşu çiftinin dosyaları
# (exp5_formats.sh'in INPUT__FILE__NAME listeleri) geçici dizinlere kopyalanır, her biri için ayrı external tablo kurulur
# ve aynı sorgu TEKRAR kez ölçülür. Avro dosyaları ayrıca birleştirilmiş (dosya sayısı Parquet'inkine yakın) bir kopyada
# da ölçülür (97 reducer → Parquet'inkiyle aynı dosya sayısı): biçim etkisi ile küçük dosya etkisi ayrılır.
# Ölçüm sırasında HiveServer2'de başka sorgu çalışmamalı (Tez oturumu paylaşılır; ilk denemede eşzamanlı bir sorgu
# ölçümü bozdu).
#   scripts/exp5_isolated.sh LIVE_RUN BOUNDED_RUN [TEKRAR]
set -e
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1
LIVE=${1:?live run}; BND=${2:?bounded run}; N=${3:-3}
D="$ROOT/results/faz6-full-2026-12-05/exp5"; OUT="$D/isolated"; mkdir -p "$OUT"; : > "$OUT/query_times.txt"
NN=seismic-namenode-1; B=/tmp/exp5iso
docker exec $NN hdfs dfs -rm -r -f -skipTrash $B >/dev/null 2>&1 || true
docker cp "$D/files_station_health_avro.txt" $NN:/tmp/l_avro.txt >/dev/null
docker cp "$D/files_station_health_bounded.txt" $NN:/tmp/l_pq.txt >/dev/null
docker exec $NN bash -c "
for spec in l_avro:sh_avro l_pq:sh_pq; do l=\${spec%%:*}; t=\${spec#*:}
  for dt in \$(xargs -n1 dirname < /tmp/\$l.txt | sort -u); do
    hdfs dfs -mkdir -p $B/\$t/\$(basename \$dt)
    hdfs dfs -cp \$(grep \"^\$dt/\" /tmp/\$l.txt | tr '\n' ' ') $B/\$t/\$(basename \$dt)/
  done
done
hdfs dfs -count $B/sh_avro $B/sh_pq; hdfs dfs -du -s $B/sh_avro $B/sh_pq" | tee "$OUT/copy.txt"
COLS="run_id STRING, seed_id STRING, minute_event_ms BIGINT, chunks INT, duplicates INT, chunks_too_late INT, gap_seconds DOUBLE, mean_delay_ms BIGINT"
"$ROOT/scripts/hive.sh" -e "
DROP TABLE IF EXISTS exp5_sh_avro; DROP TABLE IF EXISTS exp5_sh_pq; DROP TABLE IF EXISTS exp5_sh_avro_merged;
CREATE EXTERNAL TABLE exp5_sh_avro ($COLS) PARTITIONED BY (dt STRING) STORED AS AVRO LOCATION '$B/sh_avro';
CREATE EXTERNAL TABLE exp5_sh_pq ($COLS, minute_event_ts TIMESTAMP) PARTITIONED BY (dt STRING) STORED AS PARQUET LOCATION '$B/sh_pq';
MSCK REPAIR TABLE exp5_sh_avro; MSCK REPAIR TABLE exp5_sh_pq;
CREATE EXTERNAL TABLE exp5_sh_avro_merged ($COLS) STORED AS AVRO LOCATION '$B/sh_avro_merged';
SET hive.tez.auto.reducer.parallelism=false; SET hive.exec.reducers.max=97; SET mapreduce.job.reduces=97;
INSERT OVERWRITE TABLE exp5_sh_avro_merged SELECT run_id, seed_id, minute_event_ms, chunks, duplicates, chunks_too_late, gap_seconds, mean_delay_ms FROM exp5_sh_avro DISTRIBUTE BY seed_id, minute_event_ms;
SELECT 'avro', count(*) FROM exp5_sh_avro; SELECT 'parquet', count(*) FROM exp5_sh_pq; SELECT 'avro_merged', count(*) FROM exp5_sh_avro_merged;" 2>&1 | grep -v "^WARN\|SLF4J" | grep "|\|Error" | tee "$OUT/tables.txt"
docker exec $NN bash -c "hdfs dfs -count $B/sh_avro_merged; hdfs dfs -du -s $B/sh_avro_merged" | tee -a "$OUT/copy.txt"
Q="SELECT seed_id, count(*) AS minutes, sum(chunks) AS chunks, sum(chunks_too_late) AS late, round(sum(gap_seconds), 1) AS gap_s FROM %s GROUP BY seed_id ORDER BY chunks DESC LIMIT 5"
for i in $(seq 1 "$N"); do
  t0=$(date +%s%3N); "$ROOT/scripts/hive.sh" -e "SELECT 1" >/dev/null; t1=$(date +%s%3N)
  echo "taban deneme=$i süre_ms=$((t1 - t0))" | tee -a "$OUT/query_times.txt"
  for tbl in exp5_sh_avro exp5_sh_avro_merged exp5_sh_pq; do
    t0=$(date +%s%3N); "$ROOT/scripts/hive.sh" -e "$(printf "$Q" "$tbl")" > "$OUT/query_$tbl.txt" 2>&1; t1=$(date +%s%3N)
    grep -q "Error" "$OUT/query_$tbl.txt" && { echo "HATA: $tbl"; exit 1; }
    echo "$tbl deneme=$i süre_ms=$((t1 - t0))" | tee -a "$OUT/query_times.txt"
  done
done
