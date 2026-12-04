-- Faz 0 spike: Flink'in yazdığı Avro'yu Hive 4 okuyor mu?
-- Live ve bounded koşular aynı dizine yazar; run_id kolonu ayırır (contract tablolarıyla aynı kalıp).
CREATE EXTERNAL TABLE IF NOT EXISTS spike_station_minute_avro (
  run_id STRING,
  seed_id STRING,
  minute_event_ms BIGINT,
  chunks INT,
  samples BIGINT)
PARTITIONED BY (dt STRING)
STORED AS AVRO
LOCATION '/seismic/spike/station_minute/';

MSCK REPAIR TABLE spike_station_minute_avro;
