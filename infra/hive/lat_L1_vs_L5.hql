-- M7.1 penceresi: L 1 s ↔ L 5 s koşularında yalnız birinde olan aday durum satırları ve UC4 tahminleri (zamanlarıyla).
-- Kullanım: scripts/hive.sh -f infra/hive/lat_L1_vs_L5.hql
SELECT coalesce(a.candidate_id, b.candidate_id) AS candidate_id, coalesce(a.state, b.state) AS state,
       from_unixtime(floor(coalesce(a.state_event_ms, b.state_event_ms)/1000), 'HH:mm:ss') AS t,
       CASE WHEN a.candidate_id IS NULL THEN 'only_L5' ELSE 'only_L1' END AS side
FROM (SELECT candidate_id, state, state_event_ms FROM candidates_avro WHERE run_id = 'f6-lat-m71-L1000') a
FULL OUTER JOIN (SELECT candidate_id, state, state_event_ms FROM candidates_avro WHERE run_id = 'f6-lat-m71-L5000') b
  ON a.candidate_id = b.candidate_id AND a.state = b.state AND a.state_event_ms = b.state_event_ms
WHERE a.candidate_id IS NULL OR b.candidate_id IS NULL ORDER BY t;
SELECT coalesce(a.entity_id, b.entity_id) AS entity_id,
       from_unixtime(floor(coalesce(a.event_ms, b.event_ms)/1000), 'HH:mm:ss') AS t,
       CASE WHEN a.entity_id IS NULL THEN 'only_L5' ELSE 'only_L1' END AS side, coalesce(a.alerted, b.alerted) AS alerted
FROM (SELECT entity_id, event_ms, alerted FROM predictions_avro WHERE run_id = 'f6-lat-m71-L1000' AND model_name = 'eew_magnitude') a
FULL OUTER JOIN (SELECT entity_id, event_ms, alerted FROM predictions_avro WHERE run_id = 'f6-lat-m71-L5000' AND model_name = 'eew_magnitude') b
  ON a.entity_id = b.entity_id AND a.event_ms = b.event_ms AND a.alerted = b.alerted
WHERE a.entity_id IS NULL OR b.entity_id IS NULL ORDER BY t;
