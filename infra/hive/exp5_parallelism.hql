-- Deney 5: parallelism 1 / 2 / 4 çıktıları aynı mı? (sayılar, tahmin toplamları, anahtar düzeyinde trigger ve aday satırları)
-- Kullanım: scripts/hive.sh -f infra/hive/exp5_parallelism.hql   → results/faz6-full-2026-12-05/exp1/hive_parallelism_equal.txt
SET tez.runtime.io.sort.mb=64;
SELECT run_id, count(*) AS n FROM triggers_bounded WHERE run_id LIKE 'f6-bounded14-p%' GROUP BY run_id ORDER BY run_id;
SELECT run_id, count(*) AS n FROM candidates_bounded WHERE run_id LIKE 'f6-bounded14-p%' GROUP BY run_id ORDER BY run_id;
SELECT run_id, model_name, count(*) AS n, round(sum(prediction), 6) AS s FROM predictions_bounded
WHERE run_id LIKE 'f6-bounded14-p%' GROUP BY run_id, model_name ORDER BY run_id, model_name;
-- aday durum satırları, anahtar düzeyinde (FULL OUTER JOIN, eşleşmeyen satır sayısı)
SELECT 'cand_p1_vs_p2' AS t, count(*) AS n FROM (SELECT candidate_id, state, state_event_ms FROM candidates_bounded WHERE run_id = 'f6-bounded14-p1') a
FULL OUTER JOIN (SELECT candidate_id, state, state_event_ms FROM candidates_bounded WHERE run_id = 'f6-bounded14-p2') b
  ON a.candidate_id = b.candidate_id AND a.state = b.state AND a.state_event_ms = b.state_event_ms
WHERE a.candidate_id IS NULL OR b.candidate_id IS NULL;
SELECT 'cand_p4_vs_p2', count(*) FROM (SELECT candidate_id, state, state_event_ms FROM candidates_bounded WHERE run_id = 'f6-bounded14-p4') a
FULL OUTER JOIN (SELECT candidate_id, state, state_event_ms FROM candidates_bounded WHERE run_id = 'f6-bounded14-p2') b
  ON a.candidate_id = b.candidate_id AND a.state = b.state AND a.state_event_ms = b.state_event_ms
WHERE a.candidate_id IS NULL OR b.candidate_id IS NULL;
-- trigger'lar, anahtar + değer düzeyinde (yalnız bir tarafta olanlar)
SELECT 'trig_only_p1' AS t, count(*) AS n FROM triggers_bounded a
LEFT JOIN (SELECT seed_id, kind, trigger_event_ms, peak_ratio FROM triggers_bounded WHERE run_id = 'f6-bounded14-p2') b
  ON a.seed_id = b.seed_id AND a.kind = b.kind AND a.trigger_event_ms = b.trigger_event_ms AND a.peak_ratio = b.peak_ratio
WHERE a.run_id = 'f6-bounded14-p1' AND b.seed_id IS NULL;
SELECT 'trig_only_p4', count(*) FROM triggers_bounded a
LEFT JOIN (SELECT seed_id, kind, trigger_event_ms, peak_ratio FROM triggers_bounded WHERE run_id = 'f6-bounded14-p2') b
  ON a.seed_id = b.seed_id AND a.kind = b.kind AND a.trigger_event_ms = b.trigger_event_ms AND a.peak_ratio = b.peak_ratio
WHERE a.run_id = 'f6-bounded14-p4' AND b.seed_id IS NULL;
SELECT 'trig_only_p2_vs_p1', count(*) FROM triggers_bounded a
LEFT JOIN (SELECT seed_id, kind, trigger_event_ms, peak_ratio FROM triggers_bounded WHERE run_id = 'f6-bounded14-p1') b
  ON a.seed_id = b.seed_id AND a.kind = b.kind AND a.trigger_event_ms = b.trigger_event_ms AND a.peak_ratio = b.peak_ratio
WHERE a.run_id = 'f6-bounded14-p2' AND b.seed_id IS NULL;
SELECT 'trig_only_p2_vs_p4', count(*) FROM triggers_bounded a
LEFT JOIN (SELECT seed_id, kind, trigger_event_ms, peak_ratio FROM triggers_bounded WHERE run_id = 'f6-bounded14-p4') b
  ON a.seed_id = b.seed_id AND a.kind = b.kind AND a.trigger_event_ms = b.trigger_event_ms AND a.peak_ratio = b.peak_ratio
WHERE a.run_id = 'f6-bounded14-p2' AND b.seed_id IS NULL;
