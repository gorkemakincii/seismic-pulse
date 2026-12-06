-- Deney 1 (spec §5): live ↔ bounded mantıksal son durum, deterministik anahtarlarla (duvar saati alanları ve dosya
-- sırası yok sayılır). Python reconcile.py'nin bellek dostu Hive karşılığı (14 gün tam tier).
--   scripts/hive.sh --hivevar live=f6-live14b-v1 --hivevar bounded=f6-bounded14-p2 -f infra/hive/exp1_reconcile.hql
-- Her tablo için: live / bounded satır, aynı (anahtar + değer), değer farkı (aynı anahtar, farklı değer),
-- yalnız live, yalnız bounded ve bunların live'ın ufkundan (live'ın o tabloda ulaştığı en büyük olay zamanı) sonra
-- olanları. Ufuk sonrası "yalnız bounded" = kesinleşmemiş kuyruk: live savepoint'le durdurulduğunda henüz
-- kapanmamış dakika / 24 h kararı / etiket; bounded girdinin sonunda (watermark = +∞) hepsini yazar.
-- Değerler 1e-9'a yuvarlanır (Java double → Avro/Parquet aynı bit; yuvarlama yalnız güvenlik için).

-- HiveServer2'nin yerel Tez görevleri tek JVM'de: sıralama tamponu küçük tutulur (aksi hâlde OutOfMemoryError)
SET tez.runtime.io.sort.mb=64;

-- 1) triggers: (seed_id, kind, trigger_event_ms) → peak_ratio
WITH l AS (SELECT DISTINCT seed_id, kind, trigger_event_ms AS t, round(peak_ratio, 9) AS v FROM triggers_avro WHERE run_id = '${hivevar:live}'),
b AS (SELECT DISTINCT seed_id, kind, trigger_event_ms AS t, round(peak_ratio, 9) AS v FROM triggers_bounded WHERE run_id = '${hivevar:bounded}'),
hz AS (SELECT max(t) AS h FROM l)
SELECT 'triggers' AS tbl,
  sum(CASE WHEN l.t IS NOT NULL THEN 1 ELSE 0 END) AS live_n, sum(CASE WHEN b.t IS NOT NULL THEN 1 ELSE 0 END) AS bounded_n,
  sum(CASE WHEN l.t IS NOT NULL AND b.t IS NOT NULL AND l.v = b.v THEN 1 ELSE 0 END) AS same_n,
  sum(CASE WHEN l.t IS NOT NULL AND b.t IS NOT NULL AND l.v <> b.v THEN 1 ELSE 0 END) AS value_diff,
  sum(CASE WHEN b.t IS NULL THEN 1 ELSE 0 END) AS only_live,
  sum(CASE WHEN l.t IS NULL THEN 1 ELSE 0 END) AS only_bounded,
  sum(CASE WHEN l.t IS NULL AND b.t > hz.h THEN 1 ELSE 0 END) AS only_bounded_after_live_horizon
FROM l FULL OUTER JOIN b ON l.seed_id = b.seed_id AND l.kind = b.kind AND l.t = b.t CROSS JOIN hz;

-- 2) station_health: satırlar toplanabilir artışlardır — bir dakikanın satırı yazıldıktan sonra öğrenilen boşluk
--    (uzun kesintinin sonu) aynı (seed_id, dakika) için ek bir satır olarak gelir (HealthGapTest). Bu yüzden
--    karşılaştırma satır düzeyindedir: (seed_id, dakika, chunks, duplicates, too-late, gap, mean delay) çoklu kümesi.
WITH l AS (SELECT DISTINCT seed_id, minute_event_ms AS t, concat_ws('|', cast(chunks AS STRING), cast(duplicates AS STRING),
    cast(chunks_too_late AS STRING), cast(round(gap_seconds, 9) AS STRING), cast(mean_delay_ms AS STRING)) AS v
  FROM station_health_avro WHERE run_id = '${hivevar:live}'),
b AS (SELECT DISTINCT seed_id, minute_event_ms AS t, concat_ws('|', cast(chunks AS STRING), cast(duplicates AS STRING),
    cast(chunks_too_late AS STRING), cast(round(gap_seconds, 9) AS STRING), cast(mean_delay_ms AS STRING)) AS v
  FROM station_health_bounded WHERE run_id = '${hivevar:bounded}'),
hz AS (SELECT max(t) AS h FROM l)
SELECT 'station_health (rows)' AS tbl,
  sum(CASE WHEN l.t IS NOT NULL THEN 1 ELSE 0 END), sum(CASE WHEN b.t IS NOT NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NOT NULL AND b.t IS NOT NULL THEN 1 ELSE 0 END), 0,
  sum(CASE WHEN b.t IS NULL THEN 1 ELSE 0 END), sum(CASE WHEN l.t IS NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NULL AND b.t > hz.h THEN 1 ELSE 0 END)
FROM l FULL OUTER JOIN b ON l.seed_id = b.seed_id AND l.t = b.t AND l.v = b.v CROSS JOIN hz;

-- 2b) iki satırlı (seed_id, dakika) anahtarları: satır − farklı anahtar, iki koşuda
SELECT 'live' AS side, count(*) AS rows_n, count(DISTINCT concat_ws('|', seed_id, cast(minute_event_ms AS STRING))) AS keys_n
FROM station_health_avro WHERE run_id = '${hivevar:live}';
SELECT 'bounded' AS side, count(*) AS rows_n, count(DISTINCT concat_ws('|', seed_id, cast(minute_event_ms AS STRING))) AS keys_n
FROM station_health_bounded WHERE run_id = '${hivevar:bounded}';

-- 3) candidates, durum satırları: (candidate_id, state, state_event_ms) → katalog eşi, sürümü, istasyonlar
WITH l AS (SELECT DISTINCT candidate_id, state, state_event_ms AS t,
    concat_ws('|', coalesce(catalog_event_id, '-'), cast(coalesce(catalog_version, -1) AS STRING), concat_ws(',', stations)) AS v
  FROM candidates_avro WHERE run_id = '${hivevar:live}'),
b AS (SELECT DISTINCT candidate_id, state, state_event_ms AS t,
    concat_ws('|', coalesce(catalog_event_id, '-'), cast(coalesce(catalog_version, -1) AS STRING), concat_ws(',', stations)) AS v
  FROM candidates_bounded WHERE run_id = '${hivevar:bounded}'),
hz AS (SELECT max(t) AS h FROM l)
SELECT 'candidate_states' AS tbl,
  sum(CASE WHEN l.t IS NOT NULL THEN 1 ELSE 0 END), sum(CASE WHEN b.t IS NOT NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NOT NULL AND b.t IS NOT NULL AND l.v = b.v THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NOT NULL AND b.t IS NOT NULL AND l.v <> b.v THEN 1 ELSE 0 END),
  sum(CASE WHEN b.t IS NULL THEN 1 ELSE 0 END), sum(CASE WHEN l.t IS NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NULL AND b.t > hz.h THEN 1 ELSE 0 END)
FROM l FULL OUTER JOIN b ON l.candidate_id = b.candidate_id AND l.state = b.state AND l.t = b.t CROSS JOIN hz;

-- 3b) yalnız bounded aday satırlarının dökümü (durum × ufuktan önce/sonra)
WITH l AS (SELECT DISTINCT candidate_id, state, state_event_ms AS t FROM candidates_avro WHERE run_id = '${hivevar:live}'),
b AS (SELECT DISTINCT candidate_id, state, state_event_ms AS t FROM candidates_bounded WHERE run_id = '${hivevar:bounded}'),
hz AS (SELECT max(t) AS h FROM l)
SELECT b.state, CASE WHEN b.t > hz.h THEN 'after_live_horizon' ELSE 'before' END AS when_, count(*) AS n
FROM b LEFT JOIN l ON l.candidate_id = b.candidate_id AND l.state = b.state AND l.t = b.t CROSS JOIN hz
WHERE l.t IS NULL GROUP BY b.state, CASE WHEN b.t > hz.h THEN 'after_live_horizon' ELSE 'before' END ORDER BY b.state;

-- 4) son aday durumları ve eşleşmeler (eşitlik bozuculu), live ufkuna kadar yazılmış satırlardan
--    → candidate_id: son durum + catalog_event_id
DROP VIEW IF EXISTS exp1_final_tmp;
CREATE VIEW exp1_final_tmp AS
SELECT run_id, candidate_id, state, coalesce(catalog_event_id, '-') AS ev FROM (
  SELECT c.*, row_number() OVER (PARTITION BY run_id, candidate_id ORDER BY state_event_ms DESC,
    CASE state WHEN 'PRELIMINARY' THEN 1 WHEN 'CONFIRMED' THEN 2 WHEN 'PENDING_VALIDATION' THEN 3 WHEN 'DISCARDED' THEN 4
               WHEN 'UNMATCHED' THEN 5 WHEN 'MATCHED' THEN 6 WHEN 'REVISED' THEN 7 END DESC) AS k
  FROM (SELECT run_id, candidate_id, state, state_event_ms, catalog_event_id FROM candidates_avro WHERE run_id = '${hivevar:live}'
        UNION ALL
        SELECT cb.run_id, cb.candidate_id, cb.state, cb.state_event_ms, cb.catalog_event_id FROM candidates_bounded cb
        CROSS JOIN (SELECT max(state_event_ms) AS h FROM candidates_avro WHERE run_id = '${hivevar:live}') hz
        WHERE cb.run_id = '${hivevar:bounded}' AND cb.state_event_ms <= hz.h) c) x
WHERE k = 1;

SELECT 'final_candidates_to_live_horizon' AS tbl, count(*) AS candidates,
  sum(CASE WHEN l.candidate_id IS NOT NULL AND b.candidate_id IS NOT NULL AND l.state = b.state AND l.ev = b.ev THEN 1 ELSE 0 END) AS same_n,
  sum(CASE WHEN l.candidate_id IS NULL OR b.candidate_id IS NULL OR l.state <> b.state OR l.ev <> b.ev THEN 1 ELSE 0 END) AS differences,
  sum(CASE WHEN b.state IN ('MATCHED', 'REVISED') AND b.ev <> '-' THEN 1 ELSE 0 END) AS bounded_matches,
  sum(CASE WHEN l.state IN ('MATCHED', 'REVISED') AND l.ev <> '-' THEN 1 ELSE 0 END) AS live_matches
FROM (SELECT * FROM exp1_final_tmp WHERE run_id = '${hivevar:live}') l
FULL OUTER JOIN (SELECT * FROM exp1_final_tmp WHERE run_id = '${hivevar:bounded}') b ON l.candidate_id = b.candidate_id;
DROP VIEW IF EXISTS exp1_final_tmp;

-- 5) UC4 özellikleri: candidate_id → durum, mean_log_pd, mean_tauc, mean_log_dist
WITH l AS (SELECT DISTINCT candidate_id, event_ms AS t, concat_ws('|', status, cast(round(mean_log_pd, 9) AS STRING),
    cast(round(mean_tauc, 9) AS STRING), cast(round(mean_log_dist, 9) AS STRING)) AS v FROM uc4_features_avro WHERE run_id = '${hivevar:live}'),
b AS (SELECT DISTINCT candidate_id, event_ms AS t, concat_ws('|', status, cast(round(mean_log_pd, 9) AS STRING),
    cast(round(mean_tauc, 9) AS STRING), cast(round(mean_log_dist, 9) AS STRING)) AS v FROM uc4_features_bounded WHERE run_id = '${hivevar:bounded}'),
hz AS (SELECT max(t) AS h FROM l)
SELECT 'uc4_features' AS tbl,
  sum(CASE WHEN l.t IS NOT NULL THEN 1 ELSE 0 END), sum(CASE WHEN b.t IS NOT NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NOT NULL AND b.t IS NOT NULL AND l.v = b.v THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NOT NULL AND b.t IS NOT NULL AND l.v <> b.v THEN 1 ELSE 0 END),
  sum(CASE WHEN b.t IS NULL THEN 1 ELSE 0 END), sum(CASE WHEN l.t IS NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NULL AND b.t > hz.h THEN 1 ELSE 0 END)
FROM l FULL OUTER JOIN b ON l.candidate_id = b.candidate_id CROSS JOIN hz;

-- 6) bölge profilleri (slot özellikleri): (region_cell, slot) → 8 özellik + is_warmup
--    live slot_start epoch ms (Avro), bounded TIMESTAMP (Parquet, UTC) → ms
WITH l AS (SELECT DISTINCT region_cell, slot_start AS t, concat_ws('|', cast(n_1d AS STRING), cast(n_7d AS STRING), cast(n_30d AS STRING),
    cast(n_m3_30d AS STRING), cast(round(max_mag_7d, 9) AS STRING), cast(round(hours_since_m3, 9) AS STRING),
    cast(round(rate_ratio_7d, 9) AS STRING), cast(round(fault_km, 9) AS STRING), cast(is_warmup AS STRING)) AS v
  FROM region_profiles_live WHERE run_id = '${hivevar:live}'),
b AS (SELECT DISTINCT region_cell, unix_timestamp(slot_start) * 1000 AS t, concat_ws('|', cast(n_1d AS STRING), cast(n_7d AS STRING), cast(n_30d AS STRING),
    cast(n_m3_30d AS STRING), cast(round(max_mag_7d, 9) AS STRING), cast(round(hours_since_m3, 9) AS STRING),
    cast(round(rate_ratio_7d, 9) AS STRING), cast(round(fault_km, 9) AS STRING), cast(is_warmup AS STRING)) AS v
  FROM region_profiles_pq WHERE run_id = '${hivevar:bounded}'),
hz AS (SELECT max(t) AS h FROM l)
SELECT 'region_profiles' AS tbl,
  sum(CASE WHEN l.t IS NOT NULL THEN 1 ELSE 0 END), sum(CASE WHEN b.t IS NOT NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NOT NULL AND b.t IS NOT NULL AND l.v = b.v THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NOT NULL AND b.t IS NOT NULL AND l.v <> b.v THEN 1 ELSE 0 END),
  sum(CASE WHEN b.t IS NULL THEN 1 ELSE 0 END), sum(CASE WHEN l.t IS NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NULL AND b.t > hz.h THEN 1 ELSE 0 END)
FROM l FULL OUTER JOIN b ON l.region_cell = b.region_cell AND l.t = b.t CROSS JOIN hz;

-- 7) tahminler (forecast'lar ve UC4 M̂): (model_name, model_version, entity_id, event_ms) → prediction, baseline, alerted
WITH l AS (SELECT DISTINCT model_name, model_version, entity_id, event_ms AS t, concat_ws('|', cast(round(prediction, 9) AS STRING),
    cast(round(coalesce(baseline, -1), 9) AS STRING), cast(alerted AS STRING), cast(is_warmup AS STRING)) AS v
  FROM predictions_avro WHERE run_id = '${hivevar:live}'),
b AS (SELECT DISTINCT model_name, model_version, entity_id, event_ms AS t, concat_ws('|', cast(round(prediction, 9) AS STRING),
    cast(round(coalesce(baseline, -1), 9) AS STRING), cast(alerted AS STRING), cast(is_warmup AS STRING)) AS v
  FROM predictions_bounded WHERE run_id = '${hivevar:bounded}'),
hz AS (SELECT model_name, max(t) AS h FROM l GROUP BY model_name)
SELECT concat('predictions_', coalesce(l.model_name, b.model_name)) AS tbl,
  sum(CASE WHEN l.t IS NOT NULL THEN 1 ELSE 0 END), sum(CASE WHEN b.t IS NOT NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NOT NULL AND b.t IS NOT NULL AND l.v = b.v THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NOT NULL AND b.t IS NOT NULL AND l.v <> b.v THEN 1 ELSE 0 END),
  sum(CASE WHEN b.t IS NULL THEN 1 ELSE 0 END), sum(CASE WHEN l.t IS NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN l.t IS NULL AND b.t > hz.h THEN 1 ELSE 0 END)
FROM l FULL OUTER JOIN b ON l.model_name = b.model_name AND l.model_version = b.model_version AND l.entity_id = b.entity_id AND l.t = b.t
LEFT JOIN hz ON hz.model_name = coalesce(l.model_name, b.model_name)
GROUP BY coalesce(l.model_name, b.model_name);

-- 8) etiketler: (model_name, entity_id, event_ms, label_version) → label, durum; ufuk = karar zamanı
WITH l AS (SELECT DISTINCT model_name, entity_id, event_ms, label_version, decided_event_ms AS t,
    concat_ws('|', cast(label AS STRING), label_status) AS v FROM labels_avro WHERE run_id = '${hivevar:live}'),
b AS (SELECT DISTINCT model_name, entity_id, event_ms, label_version, decided_event_ms AS t,
    concat_ws('|', cast(label AS STRING), label_status) AS v FROM labels_bounded WHERE run_id = '${hivevar:bounded}'),
hz AS (SELECT model_name, max(t) AS h FROM l GROUP BY model_name)
SELECT concat('labels_', coalesce(l.model_name, b.model_name)) AS tbl,
  sum(CASE WHEN l.entity_id IS NOT NULL THEN 1 ELSE 0 END), sum(CASE WHEN b.entity_id IS NOT NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN l.entity_id IS NOT NULL AND b.entity_id IS NOT NULL AND l.v = b.v THEN 1 ELSE 0 END),
  sum(CASE WHEN l.entity_id IS NOT NULL AND b.entity_id IS NOT NULL AND l.v <> b.v THEN 1 ELSE 0 END),
  sum(CASE WHEN b.entity_id IS NULL THEN 1 ELSE 0 END), sum(CASE WHEN l.entity_id IS NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN l.entity_id IS NULL AND b.t > hz.h THEN 1 ELSE 0 END)
FROM l FULL OUTER JOIN b ON l.model_name = b.model_name AND l.entity_id = b.entity_id AND l.event_ms = b.event_ms
  AND l.label_version = b.label_version
LEFT JOIN hz ON hz.model_name = coalesce(l.model_name, b.model_name)
GROUP BY coalesce(l.model_name, b.model_name);
