-- UC4 kabul (spec §4 UC4): büyüklük hatası (son etiket sürümüyle; son sürümü geri çekilmiş adaylar hariç),
-- büyük depremlerde küçümseme, M ≥ 4 alarmları.
-- Kullanım: scripts/hive.sh --hivevar run=<run_id> --hivevar t=bounded|avro -f infra/hive/uc4_acceptance.hql
--   t=avro → live tabloları (evaluation_avro, predictions_avro, uc4_features_avro), t=bounded → Parquet ikizleri.

-- 1) Son etiket sürümüyle hata, katalog büyüklüğü aralıklarına göre (negatif bias = küçümseme)
WITH last AS (
  SELECT * FROM (SELECT e.*, row_number() OVER (PARTITION BY entity_id ORDER BY label_version DESC) AS n
                 FROM evaluation_${hivevar:t} e
                 WHERE run_id = '${hivevar:run}' AND model_name = 'eew_magnitude') x
  WHERE n = 1 AND coalesce(label_status, 'DECIDED') = 'DECIDED')   -- geri çekilmiş son etiket: değerlendirme dışı
SELECT CASE WHEN label < 3 THEN 'M<3' WHEN label < 4 THEN '3<=M<4' WHEN label < 5 THEN '4<=M<5' ELSE 'M>=5' END AS band,
       count(*) AS n, round(avg(abs_err), 3) AS mae, round(avg(error), 3) AS bias,
       round(min(prediction), 2) AS min_pred, round(max(prediction), 2) AS max_pred, round(max(label), 2) AS max_label
FROM last GROUP BY CASE WHEN label < 3 THEN 'M<3' WHEN label < 4 THEN '3<=M<4' WHEN label < 5 THEN '4<=M<5' ELSE 'M>=5' END
ORDER BY band;

-- 2) En büyük 5 olay: tahmin, alarm, etiket
WITH last AS (
  SELECT * FROM (SELECT e.*, row_number() OVER (PARTITION BY entity_id ORDER BY label_version DESC) AS n
                 FROM evaluation_${hivevar:t} e
                 WHERE run_id = '${hivevar:run}' AND model_name = 'eew_magnitude') x
  WHERE n = 1 AND coalesce(label_status, 'DECIDED') = 'DECIDED')   -- geri çekilmiş son etiket: değerlendirme dışı
SELECT l.entity_id, from_unixtime(cast(l.event_ms / 1000 AS BIGINT)) AS first_trigger_utc, round(l.label, 2) AS catalog_m,
       round(l.prediction, 2) AS m_hat, p.alerted, round(p.features['mean_log_pd'], 2) AS log_pd,
       round(p.features['mean_tauc'], 2) AS tauc
FROM last l JOIN predictions_${hivevar:t} p
  ON p.run_id = l.run_id AND p.entity_id = l.entity_id AND p.model_name = 'eew_magnitude'
ORDER BY l.label DESC LIMIT 5;

-- 3) Alarmlar
SELECT count(*) AS predictions, sum(CASE WHEN alerted THEN 1 ELSE 0 END) AS alerts
FROM predictions_${hivevar:t} WHERE run_id = '${hivevar:run}' AND model_name = 'eew_magnitude';
