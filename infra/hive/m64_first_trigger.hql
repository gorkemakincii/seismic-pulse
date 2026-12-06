-- M6.4 (38443183, origin 2019-07-04 17:33:49.000) bütçesindeki "origin → ilk trigger 6,70 s" nereden geliyor?
-- Kullanım: scripts/hive.sh -f infra/hive/m64_first_trigger.hql   (run f6-lat-m64-L1000)
-- 1) 17:33:20–17:34:00 trigger'ları (CI.CLC P pick'i 17:33:52.128, picks_2019-07-04_17.csv)
SELECT seed_id, kind, from_unixtime(floor(trigger_event_ms/1000),'HH:mm:ss') AS t, trigger_event_ms % 1000 AS ms,
       round(peak_ratio, 2) AS peak
FROM triggers_avro WHERE run_id = 'f6-lat-m64-L1000' AND trigger_event_ms BETWEEN 1562261600000 AND 1562261640000
ORDER BY t, ms;
-- 2) Bu aralıkta başlayan adaylar ve istasyonları
SELECT candidate_id, state, from_unixtime(floor(first_trigger_event_ms/1000),'HH:mm:ss') AS first_t,
       first_trigger_event_ms % 1000 AS ms, from_unixtime(floor(state_event_ms/1000),'HH:mm:ss') AS state_t,
       size(stations) AS n, stations, catalog_event_id
FROM candidates_avro WHERE run_id = 'f6-lat-m64-L1000' AND first_trigger_event_ms BETWEEN 1562261600000 AND 1562261640000
ORDER BY first_t, state_t;
-- 3) Bu adayların UC4 tahminleri
SELECT p.entity_id, round(p.prediction, 2) AS m_hat, p.alerted,
       from_unixtime(floor(p.event_ms/1000),'HH:mm:ss') AS first_t
FROM predictions_avro p WHERE p.run_id = 'f6-lat-m64-L1000' AND p.model_name = 'eew_magnitude'
  AND p.event_ms BETWEEN 1562261600000 AND 1562261640000 ORDER BY first_t;
