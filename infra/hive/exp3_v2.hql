-- Deney 3 (v2 yeniden işleme, Kappa): v1 ve v2 koşuları yan yana, aynı Hive tablolarında.
-- Önce: hdfs dfs -put schemas/predictions_avro.v2.avsc /seismic/schemas/ (scripts/exp3_v2.sh yapar)
-- Kullanım: scripts/hive.sh --hivevar v1=<v1 live run_id> --hivevar v2=<v2 live run_id> -f infra/hive/exp3_v2.hql

-- 1) Şema evrimi: predictions_avro tablosu v2 okuyucu şemasına geçer (varsayılanı null olan "lift" eklenir).
--    v1 dosyaları alanı içermez; Avro şema çözümlemesi okuyucunun varsayılanını (null) verir. Dosyalar yeniden yazılmaz.
ALTER TABLE predictions_avro SET TBLPROPERTIES ('avro.schema.url' = 'hdfs://namenode:8020/seismic/schemas/predictions_avro.v2.avsc');
DESCRIBE predictions_avro;

-- 2) Aynı tablodan iki sürüm: v1 satırlarında lift NULL (varsayılan), v2'de dolu
SELECT model_name, model_version, run_id, count(*) AS n, count(lift) AS lift_dolu, round(avg(lift), 3) AS ort_lift
FROM predictions_avro WHERE run_id IN ('${hivevar:v1}', '${hivevar:v2}')
GROUP BY model_name, model_version, run_id ORDER BY model_name, model_version;

-- 3) Kural v2 (UC1 on 4.0 → 3.5): trigger ve aday sayıları, rule_version partition'larına göre
SELECT rule_version, run_id, count(*) AS triggers, sum(CASE WHEN kind = 'TRIGGER_ON' THEN 1 ELSE 0 END) AS on_n
FROM triggers_avro WHERE run_id IN ('${hivevar:v1}', '${hivevar:v2}') GROUP BY rule_version, run_id;

WITH last AS (
  SELECT * FROM (SELECT c.*, row_number() OVER (PARTITION BY run_id, candidate_id ORDER BY state_event_ms DESC,
                   CASE state WHEN 'PRELIMINARY' THEN 1 WHEN 'CONFIRMED' THEN 2 WHEN 'PENDING_VALIDATION' THEN 3 WHEN 'DISCARDED' THEN 4 WHEN 'UNMATCHED' THEN 5 WHEN 'MATCHED' THEN 6 WHEN 'REVISED' THEN 7 END DESC) AS k
                 FROM candidates_avro c WHERE run_id IN ('${hivevar:v1}', '${hivevar:v2}')) x WHERE k = 1)
SELECT rule_version, run_id, state, count(*) AS n FROM last GROUP BY rule_version, run_id, state
ORDER BY rule_version, state;

-- 4) Model v2 (forecast_m3_7d: log1p özellikler, 7 g purge): Brier ve skill, aynı slotlar (warm-up dışı)
SELECT model_version, run_id, count(*) AS n, round(avg(sq_err), 5) AS brier,
       round(avg(sq_err_baseline), 5) AS brier_base, round(1 - avg(sq_err) / avg(sq_err_baseline), 4) AS skill
FROM evaluation_avro
WHERE model_name = 'forecast_m3_7d' AND NOT is_warmup AND run_id IN ('${hivevar:v1}', '${hivevar:v2}')
GROUP BY model_version, run_id;

-- 5) En yoğun artçı günlerinde (M7.1 sonrası) en yüksek tahmin: v1 ekstrapolasyonu ↔ v2
SELECT model_version, from_unixtime(cast(event_ms / 1000 AS BIGINT), 'yyyy-MM-dd') AS gun,
       round(max(prediction), 3) AS max_p, round(max(baseline), 4) AS max_base, round(max(lift), 1) AS max_lift
FROM predictions_avro
WHERE model_name = 'forecast_m3_7d' AND run_id IN ('${hivevar:v1}', '${hivevar:v2}')
  AND event_ms BETWEEN 1562371200000 AND 1562716800000   -- 2019-07-06 .. 2019-07-10
GROUP BY model_version, from_unixtime(cast(event_ms / 1000 AS BIGINT), 'yyyy-MM-dd') ORDER BY gun, model_version;

-- 6) Geri alma (rollback): okuyucu şemasını v1'e döndürmek yalnız lift kolonunu gizler; v2 dosyaları v1 şemasıyla da
--    okunur (fazla alan yok sayılır). Sürüm seçimi sorguda model_version / rule_version partition'larıyla yapılır.
