-- Faz 0 spike: Flink'in yazdığı dosyaları Hive 4 okuyor mu?
-- Live → Avro (zaman BIGINT epoch ms), bounded → Parquet (zaman TIMESTAMP), spec §7.
-- Koşular aynı dizine yazar; run_id kolonu ayırır (contract tablolarıyla aynı kalıp).
CREATE EXTERNAL TABLE IF NOT EXISTS spike_station_minute_avro (
  run_id STRING,
  seed_id STRING,
  minute_event_ms BIGINT,
  chunks INT,
  samples BIGINT)
PARTITIONED BY (dt STRING)
STORED AS AVRO
LOCATION '/seismic/spike/station_minute/';

CREATE EXTERNAL TABLE IF NOT EXISTS spike_station_minute_pq (
  run_id STRING,
  seed_id STRING,
  minute_ts TIMESTAMP,
  chunks INT,
  samples BIGINT)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/seismic/spike/station_minute_pq/';

MSCK REPAIR TABLE spike_station_minute_avro;
MSCK REPAIR TABLE spike_station_minute_pq;
