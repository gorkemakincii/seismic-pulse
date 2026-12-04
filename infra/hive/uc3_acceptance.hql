-- UC3 kabul kontrolü (spec §4 UC3): ilk live slotunda üç hücrenin n_30d'si = bağımsız Hive sorgusu.
-- Bağımsız kaynak: kursun catalog_feed.csv'si (HDFS'e yüklenir: scripts/load_catalog_csv.sh), Flink'ten geçmez.
-- Kullanım: scripts/hive.sh --hivevar run=<live run_id> --hivevar slot='2019-07-04 00:00:00' -f infra/hive/uc3_acceptance.hql

CREATE EXTERNAL TABLE IF NOT EXISTS catalog_feed_csv (
  available_at STRING, event_id STRING, version INT, origin_time STRING, lat DOUBLE, lon DOUBLE, depth_km DOUBLE,
  magnitude DOUBLE, mag_type STRING, is_slot_tick STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE LOCATION '/seismic/static/catalog_feed/'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- slot anında yayınlanmış son sürümler (available_at ≤ slot), origin ∈ (slot − 30 g, slot], M ≥ 1,5; hücre = scorer ızgarası
WITH latest AS (
  SELECT event_id, origin_time, lat, lon, magnitude FROM (
    SELECT c.*, row_number() OVER (PARTITION BY event_id ORDER BY version DESC) AS n
    FROM catalog_feed_csv c
    WHERE is_slot_tick = 'false'
      AND to_utc_timestamp(regexp_replace(regexp_replace(available_at, 'T', ' '), 'Z', ''), 'UTC') <= timestamp('${hivevar:slot}')) t
  WHERE n = 1),
counted AS (
  SELECT printf('%.1f_%.1f', 32.0 + floor((lat - 32.0) / 0.5) * 0.5, -121.0 + floor((lon + 121.0) / 0.5) * 0.5) AS cell,
         count(*) AS n_30d_hive
  FROM latest
  WHERE magnitude >= 1.5 AND lat >= 32.0 AND lat < 37.0 AND lon >= -121.0 AND lon < -114.0
    AND to_utc_timestamp(regexp_replace(regexp_replace(origin_time, 'T', ' '), 'Z', ''), 'UTC') >  timestamp('${hivevar:slot}') - INTERVAL '30' DAY
    AND to_utc_timestamp(regexp_replace(regexp_replace(origin_time, 'T', ' '), 'Z', ''), 'UTC') <= timestamp('${hivevar:slot}')
  GROUP BY printf('%.1f_%.1f', 32.0 + floor((lat - 32.0) / 0.5) * 0.5, -121.0 + floor((lon + 121.0) / 0.5) * 0.5))
SELECT p.region_cell, p.slot_start, p.is_warmup, p.n_30d AS n_30d_flink, coalesce(c.n_30d_hive, 0) AS n_30d_hive,
       p.n_30d = coalesce(c.n_30d_hive, 0) AS equal
FROM region_profiles_live p LEFT JOIN counted c ON p.region_cell = c.cell
WHERE p.run_id = '${hivevar:run}' AND p.slot_start = unix_timestamp('${hivevar:slot}', 'yyyy-MM-dd HH:mm:ss') * 1000
  AND p.region_cell IN ('35.5_-118.0', '35.5_-117.5', '34.0_-117.0')
ORDER BY p.region_cell;
