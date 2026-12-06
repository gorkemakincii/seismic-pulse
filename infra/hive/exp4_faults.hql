-- Deney 4 (fault tolerance): kill → restart sonrası live koşuda kayıp ya da tekrar var mı?
-- Kullanım: scripts/hive.sh --hivevar run=<live run_id> --hivevar ref=<bounded referans run_id> --hivevar hz=<ufuk ms>
--           -f infra/hive/exp4_faults.hql
-- Tekrar: satır sayısı = farklı deterministik anahtar sayısı. Kayıp/fazlalık: ufka (hz, olay zamanı ms) kadar live ve
-- bounded referansın anahtar kümeleri aynı olmalı. Ufuk gerekir: live savepoint'le durdurulur ve girdinin sonunu
-- (MAX watermark) hiç görmez; bounded referans sonda UC1 flush'ını, UC2'nin 24 h UNMATCHED kapanışlarını, aralık
-- sonrasındaki katalog eşleşmelerini ve UC4 INCOMPLETE'lerini yazar. hz = aralık sonu − 10 dk (script hesaplar).

-- (Tez sayaç sınırı 120: kayıp/fazlalık kontrolleri ayrı ifadeler)
-- 1) Tekrar: tablo başına satır / farklı anahtar (tahminler model başına: eew_magnitude = UC4, forecast_m3_7d = UC3)
SELECT 'triggers' AS t, count(*) AS rows_n, count(DISTINCT concat_ws('|', seed_id, kind, cast(trigger_event_ms AS STRING))) AS keys_n
FROM triggers_avro WHERE run_id = '${hivevar:run}'
UNION ALL
SELECT 'candidates', count(*), count(DISTINCT concat_ws('|', candidate_id, state, cast(state_event_ms AS STRING)))
FROM candidates_avro WHERE run_id = '${hivevar:run}'
UNION ALL
SELECT concat('predictions_', model_name), count(*), count(DISTINCT concat_ws('|', model_name, entity_id, cast(event_ms AS STRING)))
FROM predictions_avro WHERE run_id = '${hivevar:run}' GROUP BY model_name
UNION ALL
SELECT 'alerts', count(*), count(DISTINCT entity_id)
FROM predictions_avro WHERE run_id = '${hivevar:run}' AND alerted
UNION ALL
SELECT 'station_health', count(*), count(DISTINCT concat_ws('|', seed_id, cast(minute_event_ms AS STRING)))
FROM station_health_avro WHERE run_id = '${hivevar:run}';

-- 2) Kayıp: referansta olup live'da olmayan anahtarlar (0 beklenir)
SELECT 'triggers_missing' AS t, count(*) AS n FROM triggers_bounded b
LEFT JOIN (SELECT DISTINCT seed_id, kind, trigger_event_ms FROM triggers_avro WHERE run_id = '${hivevar:run}') l
  ON l.seed_id = b.seed_id AND l.kind = b.kind AND l.trigger_event_ms = b.trigger_event_ms
WHERE b.run_id = '${hivevar:ref}' AND b.trigger_event_ms < ${hivevar:hz} AND l.seed_id IS NULL;
SELECT 'candidates_missing', count(*) FROM candidates_bounded b
LEFT JOIN (SELECT DISTINCT candidate_id, state, state_event_ms FROM candidates_avro WHERE run_id = '${hivevar:run}') l
  ON l.candidate_id = b.candidate_id AND l.state = b.state AND l.state_event_ms = b.state_event_ms
WHERE b.run_id = '${hivevar:ref}' AND b.state_event_ms < ${hivevar:hz} AND l.candidate_id IS NULL;
SELECT 'predictions_missing', count(*) FROM predictions_bounded b
LEFT JOIN (SELECT DISTINCT model_name, entity_id, event_ms FROM predictions_avro WHERE run_id = '${hivevar:run}') l
  ON l.model_name = b.model_name AND l.entity_id = b.entity_id AND l.event_ms = b.event_ms
WHERE b.run_id = '${hivevar:ref}' AND b.model_name = 'eew_magnitude' AND b.event_ms < ${hivevar:hz} AND l.entity_id IS NULL;
-- UC3 forecast'ları yalnız katalogdan beslenir (live ve referans katalog topic'inin tamamını okur): ufuksuz
SELECT 'forecasts_missing', count(*) FROM predictions_bounded b
LEFT JOIN (SELECT DISTINCT model_name, entity_id, event_ms FROM predictions_avro WHERE run_id = '${hivevar:run}') l
  ON l.model_name = b.model_name AND l.entity_id = b.entity_id AND l.event_ms = b.event_ms
WHERE b.run_id = '${hivevar:ref}' AND b.model_name = 'forecast_m3_7d' AND l.entity_id IS NULL;

-- 3) Fazlalık: live'da olup referansta olmayan anahtarlar (0 beklenir)
SELECT 'triggers_extra' AS t, count(*) AS n FROM (SELECT DISTINCT seed_id, kind, trigger_event_ms FROM triggers_avro
  WHERE run_id = '${hivevar:run}' AND trigger_event_ms < ${hivevar:hz}) l
LEFT JOIN (SELECT seed_id, kind, trigger_event_ms FROM triggers_bounded WHERE run_id = '${hivevar:ref}') b
  ON l.seed_id = b.seed_id AND l.kind = b.kind AND l.trigger_event_ms = b.trigger_event_ms
WHERE b.seed_id IS NULL;
SELECT 'candidates_extra', count(*) FROM (SELECT DISTINCT candidate_id, state, state_event_ms FROM candidates_avro
  WHERE run_id = '${hivevar:run}' AND state_event_ms < ${hivevar:hz}) l
LEFT JOIN (SELECT candidate_id, state, state_event_ms FROM candidates_bounded WHERE run_id = '${hivevar:ref}') b
  ON l.candidate_id = b.candidate_id AND l.state = b.state AND l.state_event_ms = b.state_event_ms
WHERE b.candidate_id IS NULL;
SELECT 'predictions_extra', count(*) FROM (SELECT DISTINCT model_name, entity_id, event_ms FROM predictions_avro
  WHERE run_id = '${hivevar:run}' AND model_name = 'eew_magnitude' AND event_ms < ${hivevar:hz}) l
LEFT JOIN (SELECT model_name, entity_id, event_ms FROM predictions_bounded WHERE run_id = '${hivevar:ref}') b
  ON l.model_name = b.model_name AND l.entity_id = b.entity_id AND l.event_ms = b.event_ms
WHERE b.entity_id IS NULL;
SELECT 'forecasts_extra', count(*) FROM (SELECT DISTINCT model_name, entity_id, event_ms FROM predictions_avro
  WHERE run_id = '${hivevar:run}' AND model_name = 'forecast_m3_7d') l
LEFT JOIN (SELECT model_name, entity_id, event_ms FROM predictions_bounded WHERE run_id = '${hivevar:ref}') b
  ON l.model_name = b.model_name AND l.entity_id = b.entity_id AND l.event_ms = b.event_ms
WHERE b.entity_id IS NULL;

-- 4) Alarmlar (spec §5.4 "alert"): ufka kadar alerted=true olan UC4 tahminlerinin anahtar kümeleri ve alarm değerinin
--    kendisi aynı mı (aynı anahtarda alerted farkı = değer farkı)
SELECT 'alerts_missing' AS t, count(*) AS n FROM predictions_bounded b
LEFT JOIN (SELECT DISTINCT entity_id, event_ms FROM predictions_avro
           WHERE run_id = '${hivevar:run}' AND model_name = 'eew_magnitude' AND alerted) l
  ON l.entity_id = b.entity_id AND l.event_ms = b.event_ms
WHERE b.run_id = '${hivevar:ref}' AND b.model_name = 'eew_magnitude' AND b.alerted AND b.event_ms < ${hivevar:hz}
  AND l.entity_id IS NULL;
SELECT 'alerts_extra', count(*) FROM (SELECT DISTINCT entity_id, event_ms FROM predictions_avro
  WHERE run_id = '${hivevar:run}' AND model_name = 'eew_magnitude' AND alerted AND event_ms < ${hivevar:hz}) l
LEFT JOIN (SELECT entity_id, event_ms FROM predictions_bounded
           WHERE run_id = '${hivevar:ref}' AND model_name = 'eew_magnitude' AND alerted) b
  ON l.entity_id = b.entity_id AND l.event_ms = b.event_ms
WHERE b.entity_id IS NULL;
SELECT 'alerts_live_ref', sum(CASE WHEN l.run_id IS NOT NULL THEN 1 ELSE 0 END), count(*) FROM
  (SELECT entity_id, event_ms, alerted, run_id FROM predictions_avro WHERE run_id = '${hivevar:run}'
     AND model_name = 'eew_magnitude' AND alerted AND event_ms < ${hivevar:hz}) l
FULL OUTER JOIN (SELECT entity_id, event_ms FROM predictions_bounded WHERE run_id = '${hivevar:ref}'
     AND model_name = 'eew_magnitude' AND alerted AND event_ms < ${hivevar:hz}) b
  ON l.entity_id = b.entity_id AND l.event_ms = b.event_ms;
