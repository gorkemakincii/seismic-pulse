-- Deney 1 ek kontroller (Doğrulama 2): (a) ufuksuz son durum farkı kaç adayda; (b) satır = farklı anahtar (tekrar yok).
-- Kullanım: scripts/hive.sh -f infra/hive/exp1_extra.hql
SET tez.runtime.io.sort.mb=64;
-- a) Aday başına gerçek son durum (yaşam döngüsü eşitlik bozuculu), ufuk yok: live ↔ bounded
WITH f AS (
  SELECT run_id, candidate_id, state FROM (
    SELECT run_id, candidate_id, state, row_number() OVER (PARTITION BY run_id, candidate_id ORDER BY state_event_ms DESC,
      CASE state WHEN 'PRELIMINARY' THEN 1 WHEN 'CONFIRMED' THEN 2 WHEN 'PENDING_VALIDATION' THEN 3 WHEN 'DISCARDED' THEN 4
                 WHEN 'UNMATCHED' THEN 5 WHEN 'MATCHED' THEN 6 WHEN 'REVISED' THEN 7 END DESC) AS k
    FROM (SELECT run_id, candidate_id, state, state_event_ms FROM candidates_avro WHERE run_id = 'f6-live14b-v1'
          UNION ALL
          SELECT run_id, candidate_id, state, state_event_ms FROM candidates_bounded WHERE run_id = 'f6-bounded14-p2') u) x
  WHERE k = 1)
SELECT concat(l.state, ' -> ', b.state) AS live_to_bounded, count(*) AS candidates
FROM (SELECT * FROM f WHERE run_id = 'f6-live14b-v1') l JOIN (SELECT * FROM f WHERE run_id = 'f6-bounded14-p2') b
  ON l.candidate_id = b.candidate_id
WHERE l.state <> b.state GROUP BY concat(l.state, ' -> ', b.state) ORDER BY candidates DESC;
-- b) Satır / farklı anahtar (eşit olmalı)
SELECT 'candidates_live' AS t, count(*) AS rows_n, count(DISTINCT concat_ws('|', candidate_id, state, cast(state_event_ms AS STRING))) AS keys_n
FROM candidates_avro WHERE run_id = 'f6-live14b-v1';
SELECT 'candidates_bounded', count(*), count(DISTINCT concat_ws('|', candidate_id, state, cast(state_event_ms AS STRING)))
FROM candidates_bounded WHERE run_id = 'f6-bounded14-p2';
SELECT concat('predictions_live_', model_name), count(*), count(DISTINCT concat_ws('|', entity_id, cast(event_ms AS STRING)))
FROM predictions_avro WHERE run_id = 'f6-live14b-v1' GROUP BY model_name;
SELECT concat('predictions_bounded_', model_name), count(*), count(DISTINCT concat_ws('|', entity_id, cast(event_ms AS STRING)))
FROM predictions_bounded WHERE run_id = 'f6-bounded14-p2' GROUP BY model_name;
SELECT 'triggers_live', count(*), count(DISTINCT concat_ws('|', seed_id, kind, cast(trigger_event_ms AS STRING)))
FROM triggers_avro WHERE run_id = 'f6-live14b-v1';
SELECT 'triggers_bounded', count(*), count(DISTINCT concat_ws('|', seed_id, kind, cast(trigger_event_ms AS STRING)))
FROM triggers_bounded WHERE run_id = 'f6-bounded14-p2';
