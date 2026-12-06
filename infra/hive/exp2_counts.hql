-- Deney 2 (geç veri, spec §5): jitter 0/5 s × L 1/5 s, 2019-07-06 tam tier; trigger, aday ve too-late sayıları.
-- Kullanım: scripts/hive.sh -f infra/hive/exp2_counts.hql   (önce infra/hive/repair.hql)
-- Koşular: scripts/exp2_late.sh run (exp2-j{0,5}-L{1000,5000}; ajanda payı 10 s) + exp2-j5-L1000-s0 (pay 0).

-- 1) UC1: trigger sayıları (ON/OFF)
SELECT run_id, sum(CASE WHEN kind = 'TRIGGER_ON' THEN 1 ELSE 0 END) AS trigger_on,
       sum(CASE WHEN kind = 'TRIGGER_OFF' THEN 1 ELSE 0 END) AS trigger_off
FROM triggers_bounded WHERE run_id LIKE 'exp2-%' GROUP BY run_id ORDER BY run_id;

-- 2) UC1: istasyon sağlığı — chunk, tekrar, too-late, boşluk saniyesi, ortalama gecikme
SELECT run_id, sum(chunks) AS chunks, sum(duplicates) AS duplicates, sum(chunks_too_late) AS too_late,
       round(sum(gap_seconds), 1) AS gap_s, round(avg(mean_delay_ms), 1) AS mean_delay_ms
FROM station_health_bounded WHERE run_id LIKE 'exp2-%' GROUP BY run_id ORDER BY run_id;

-- 3) Side output: too-late chunk satırları (late_chunks)
SELECT run_id, count(*) AS late_chunk_rows, count(DISTINCT seed_id) AS stations
FROM late_chunks_bounded WHERE run_id LIKE 'exp2-%' GROUP BY run_id ORDER BY run_id;

-- 4) UC2: adayların son durumları (aday başına en son durum; aynı ms'deki iki durumda yaşam döngüsünde ileri olan)
WITH last AS (
  SELECT * FROM (SELECT c.*, row_number() OVER (PARTITION BY run_id, candidate_id ORDER BY state_event_ms DESC,
                   CASE state WHEN 'PRELIMINARY' THEN 1 WHEN 'CONFIRMED' THEN 2 WHEN 'PENDING_VALIDATION' THEN 3 WHEN 'DISCARDED' THEN 4 WHEN 'UNMATCHED' THEN 5 WHEN 'MATCHED' THEN 6 WHEN 'REVISED' THEN 7 END DESC) AS k
                 FROM candidates_bounded c WHERE run_id LIKE 'exp2-%') x WHERE k = 1)
SELECT run_id, count(*) AS candidates,
       sum(CASE WHEN state = 'MATCHED' THEN 1 ELSE 0 END) AS matched,
       sum(CASE WHEN state = 'REVISED' THEN 1 ELSE 0 END) AS revised,
       sum(CASE WHEN state = 'UNMATCHED' THEN 1 ELSE 0 END) AS unmatched,
       sum(CASE WHEN state = 'DISCARDED' THEN 1 ELSE 0 END) AS discarded
FROM last GROUP BY run_id ORDER BY run_id;

-- 5) Ajanda payı kontrolü: j5-L1000 pay 10 s ↔ pay 0, aday durum satırları anahtar düzeyinde
SELECT 'yalniz_pay10' AS t, count(*) AS n FROM candidates_bounded a
LEFT JOIN (SELECT candidate_id, state, state_event_ms FROM candidates_bounded WHERE run_id = 'exp2-j5-L1000-s0') b
  ON a.candidate_id = b.candidate_id AND a.state = b.state AND a.state_event_ms = b.state_event_ms
WHERE a.run_id = 'exp2-j5-L1000' AND b.candidate_id IS NULL
UNION ALL
SELECT 'yalniz_pay0', count(*) FROM candidates_bounded a
LEFT JOIN (SELECT candidate_id, state, state_event_ms FROM candidates_bounded WHERE run_id = 'exp2-j5-L1000') b
  ON a.candidate_id = b.candidate_id AND a.state = b.state AND a.state_event_ms = b.state_event_ms
WHERE a.run_id = 'exp2-j5-L1000-s0' AND b.candidate_id IS NULL;

-- 6) Her koşunun parametreleri ve UC2'ye watermark'tan sonra gelen girdi sayısı (experiment_runs.args)
SELECT run_id, reorder_lateness_ms, args FROM experiment_runs WHERE run_id LIKE 'exp2-%' ORDER BY run_id;
