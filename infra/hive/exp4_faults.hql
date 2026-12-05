-- Deney 4 (fault tolerance): kill → restart sonrası live koşuda kayıp ya da tekrar var mı?
-- Kullanım: scripts/hive.sh --hivevar run=<live run_id> --hivevar ref=<bounded referans run_id> -f infra/hive/exp4_faults.hql
-- Tekrar: satır sayısı = farklı deterministik anahtar sayısı. Kayıp: live anahtarları ⊇ bounded referansın anahtarları
-- (live sonunda savepoint'le durdurulur; referans aynı topic'in aynı aralığı).

-- 1) Tekrar: tablo başına satır / farklı anahtar
SELECT 'triggers' AS t, count(*) AS rows_n, count(DISTINCT concat_ws('|', seed_id, kind, cast(trigger_event_ms AS STRING))) AS keys_n
FROM triggers_avro WHERE run_id = '${hivevar:run}'
UNION ALL
SELECT 'candidates', count(*), count(DISTINCT concat_ws('|', candidate_id, state, cast(state_event_ms AS STRING)))
FROM candidates_avro WHERE run_id = '${hivevar:run}'
UNION ALL
SELECT 'predictions', count(*), count(DISTINCT concat_ws('|', model_name, entity_id, cast(event_ms AS STRING)))
FROM predictions_avro WHERE run_id = '${hivevar:run}'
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
WHERE b.run_id = '${hivevar:ref}' AND l.seed_id IS NULL
UNION ALL
SELECT 'candidates_missing', count(*) FROM candidates_bounded b
LEFT JOIN (SELECT DISTINCT candidate_id, state, state_event_ms FROM candidates_avro WHERE run_id = '${hivevar:run}') l
  ON l.candidate_id = b.candidate_id AND l.state = b.state AND l.state_event_ms = b.state_event_ms
WHERE b.run_id = '${hivevar:ref}' AND l.candidate_id IS NULL
UNION ALL
SELECT 'predictions_missing', count(*) FROM predictions_bounded b
LEFT JOIN (SELECT DISTINCT model_name, entity_id, event_ms FROM predictions_avro WHERE run_id = '${hivevar:run}') l
  ON l.model_name = b.model_name AND l.entity_id = b.entity_id AND l.event_ms = b.event_ms
WHERE b.run_id = '${hivevar:ref}' AND l.entity_id IS NULL;

-- 3) Fazlalık: live'da olup referansta olmayan anahtarlar (0 beklenir)
SELECT 'triggers_extra' AS t, count(*) AS n FROM (SELECT DISTINCT seed_id, kind, trigger_event_ms FROM triggers_avro
  WHERE run_id = '${hivevar:run}') l
LEFT JOIN (SELECT seed_id, kind, trigger_event_ms FROM triggers_bounded WHERE run_id = '${hivevar:ref}') b
  ON l.seed_id = b.seed_id AND l.kind = b.kind AND l.trigger_event_ms = b.trigger_event_ms
WHERE b.seed_id IS NULL
UNION ALL
SELECT 'candidates_extra', count(*) FROM (SELECT DISTINCT candidate_id, state, state_event_ms FROM candidates_avro
  WHERE run_id = '${hivevar:run}') l
LEFT JOIN (SELECT candidate_id, state, state_event_ms FROM candidates_bounded WHERE run_id = '${hivevar:ref}') b
  ON l.candidate_id = b.candidate_id AND l.state = b.state AND l.state_event_ms = b.state_event_ms
WHERE b.candidate_id IS NULL;
