-- Flink'in yeni yazdığı partition dizinlerini Hive'a kaydeder. Her koşudan sonra: scripts/hive.sh -f infra/hive/repair.hql
MSCK REPAIR TABLE triggers_avro;
MSCK REPAIR TABLE candidates_avro;
MSCK REPAIR TABLE station_health_avro;
MSCK REPAIR TABLE predictions_avro;
MSCK REPAIR TABLE triggers_bounded;
MSCK REPAIR TABLE candidates_bounded;
MSCK REPAIR TABLE station_health_bounded;
MSCK REPAIR TABLE predictions_bounded;
MSCK REPAIR TABLE region_profiles_pq;
MSCK REPAIR TABLE late_chunks_avro;
MSCK REPAIR TABLE late_chunks_bounded;
MSCK REPAIR TABLE region_profiles_live;
MSCK REPAIR TABLE labels_avro;
MSCK REPAIR TABLE labels_bounded;
MSCK REPAIR TABLE evaluation_avro;
MSCK REPAIR TABLE evaluation_bounded;
