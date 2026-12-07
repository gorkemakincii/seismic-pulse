#!/usr/bin/env bash
# Deney 3 (v2 yeniden işleme): v1 ve v2 live koşuları yan yana (ayrı consumer group = ayrı run_id), Hive'da karşılaştırma.
#   scripts/exp3_v2.sh start V1_RUN V2_RUN    # iki live job: v1 (rules v1, forecast v1) ve v2 (rules v2, forecast v2)
#   scripts/exp3_v2.sh compare V1_RUN V2_RUN  # v2 okuyucu şemasını HDFS'e koyar, tabloları evrimleştirir, sorgular
# Kaynak: kanonik seis.waveform.chunks + seis.catalog.feed, en baştan (earliest). Geçiş: tüketiciler model_version /
# rule_version partition'ını seçer; geri alma: v2 job'ı durdurulur, sorgular v1 partition'ına döner, okuyucu şeması
# v1'e alınabilir (UNSET avro.schema.url) — dosyalar yeniden yazılmaz.
set -e -o pipefail
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1
V1=${2:?v1 run}; V2=${3:?v2 run}
case "$1" in
  start)
    "$ROOT/infra/run-job.sh" live "$V1" --uc 1,2,3,4 --model-versions forecast_m3_7d=v1,eew_magnitude=v1
    "$ROOT/infra/run-job.sh" live "$V2" --uc 1,2,3,4 --rule-version v2 --model-versions forecast_m3_7d=v2,eew_magnitude=v1 ;;
  compare)
    OUT="$ROOT/results/exp3-$V2"; mkdir -p "$OUT"
    docker cp "$ROOT/schemas/predictions_avro.v2.avsc" seismic-namenode-1:/tmp/predictions_avro.v2.avsc >/dev/null
    docker exec seismic-namenode-1 bash -c 'hdfs dfs -mkdir -p /seismic/schemas && hdfs dfs -put -f /tmp/predictions_avro.v2.avsc /seismic/schemas/'
    # Parquet ikizi kolonları adla eşler: yeni kolon eklenir, eski dosyalarda NULL
    "$ROOT/scripts/hive.sh" -e "ALTER TABLE predictions_bounded ADD COLUMNS (lift DOUBLE)" || true
    "$ROOT/scripts/hive.sh" -f infra/hive/repair.hql >/dev/null
    "$ROOT/scripts/hive.sh" --hivevar v1="$V1" --hivevar v2="$V2" -f infra/hive/exp3_v2.hql | tee "$OUT/hive_exp3.txt" ;;
  *) echo "kullanım: $0 start|compare V1_RUN V2_RUN"; exit 2 ;;
esac
