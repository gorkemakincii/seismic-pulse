-- Deney 2: j5-L5000 ↔ j0-L1000 anahtar düzeyinde (trigger anahtarı + değer; aday durum satırı). 0 / 0 beklenir.
-- Kullanım: scripts/hive.sh -f infra/hive/exp2_keys.hql
SELECT 'triggers_only_j0' AS t, count(*) AS n FROM triggers_bounded a
LEFT JOIN (SELECT seed_id, kind, trigger_event_ms, peak_ratio FROM triggers_bounded WHERE run_id = 'exp2-j5-L5000') b
  ON a.seed_id = b.seed_id AND a.kind = b.kind AND a.trigger_event_ms = b.trigger_event_ms AND a.peak_ratio = b.peak_ratio
WHERE a.run_id = 'exp2-j0-L1000' AND b.seed_id IS NULL;
SELECT 'triggers_only_j5L5', count(*) FROM triggers_bounded a
LEFT JOIN (SELECT seed_id, kind, trigger_event_ms, peak_ratio FROM triggers_bounded WHERE run_id = 'exp2-j0-L1000') b
  ON a.seed_id = b.seed_id AND a.kind = b.kind AND a.trigger_event_ms = b.trigger_event_ms AND a.peak_ratio = b.peak_ratio
WHERE a.run_id = 'exp2-j5-L5000' AND b.seed_id IS NULL;
SELECT 'candidate_rows_only_j0', count(*) FROM candidates_bounded a
LEFT JOIN (SELECT candidate_id, state, state_event_ms, catalog_event_id FROM candidates_bounded WHERE run_id = 'exp2-j5-L5000') b
  ON a.candidate_id = b.candidate_id AND a.state = b.state AND a.state_event_ms = b.state_event_ms
 AND coalesce(a.catalog_event_id, '') = coalesce(b.catalog_event_id, '')
WHERE a.run_id = 'exp2-j0-L1000' AND b.candidate_id IS NULL;
SELECT 'candidate_rows_only_j5L5', count(*) FROM candidates_bounded a
LEFT JOIN (SELECT candidate_id, state, state_event_ms, catalog_event_id FROM candidates_bounded WHERE run_id = 'exp2-j0-L1000') b
  ON a.candidate_id = b.candidate_id AND a.state = b.state AND a.state_event_ms = b.state_event_ms
 AND coalesce(a.catalog_event_id, '') = coalesce(b.catalog_event_id, '')
WHERE a.run_id = 'exp2-j5-L5000' AND b.candidate_id IS NULL;
