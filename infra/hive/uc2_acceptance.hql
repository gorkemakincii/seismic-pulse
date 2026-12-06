-- UC2 kabul kontrolleri (spec §4 UC2). Kullanım:
--   scripts/hive.sh --hivevar live=<live run_id> --hivevar bounded=<bounded run_id> --hivevar hour_ms=<saat başı ms> \
--                   -f infra/hive/uc2_acceptance.hql
-- hour_ms: 4. sorgunun bulduğu en yoğun saatin başı (5. sorgu bu saati karşılaştırır).
-- horizon_ms: live koşunun ulaştığı son olay zamanı (SELECT max(state_event_ms) FROM candidates_avro WHERE run_id=...).
--   Bounded girdinin sonunda live'ın henüz görmediği zamanı da işler (24 h UNMATCHED, sonraki revizyonlar); 5. sorgu
--   bounded'ı bu ufka kadar alır. Ufuk sonrası satırlar py/reconcile.py'de "kesinleşmemiş kuyruk" olarak sınıflanır.
-- Son durum = scorer'daki gibi en "ileri" durum (PRELIMINARY < CONFIRMED < PENDING_VALIDATION < UNMATCHED < MATCHED
-- < REVISED < DISCARDED), eşitlikte en yüksek catalog_version.

-- 1) Durum geçişleri (satır sayıları)
SELECT run_id, state, count(*) AS rows_ FROM (
  SELECT run_id, state FROM candidates_avro WHERE run_id = '${hivevar:live}'
  UNION ALL SELECT run_id, state FROM candidates_bounded WHERE run_id = '${hivevar:bounded}') x
GROUP BY run_id, state ORDER BY run_id, state;

-- 2) Bir REVISED örneği: adayın bütün geçmişi
SELECT candidate_id, state, state_event_ts, catalog_event_id, catalog_version, size(stations) AS n_sta
FROM candidates_bounded WHERE run_id = '${hivevar:bounded}' AND candidate_id IN (
  SELECT min(candidate_id) FROM candidates_bounded WHERE run_id = '${hivevar:bounded}' AND state = 'REVISED')
ORDER BY state_event_ms, state;

-- 3) Bir UNMATCHED → MATCHED örneği (geç katalog kaydı)
SELECT candidate_id, state, state_event_ts, catalog_event_id, catalog_version
FROM candidates_bounded WHERE run_id = '${hivevar:bounded}' AND candidate_id IN (
  SELECT min(u.candidate_id) FROM candidates_bounded u JOIN candidates_bounded m
    ON u.candidate_id = m.candidate_id AND u.run_id = m.run_id
  WHERE u.run_id = '${hivevar:bounded}' AND u.state = 'UNMATCHED' AND m.state = 'MATCHED' AND m.state_event_ms > u.state_event_ms)
ORDER BY state_event_ms, state;

-- 4) En yoğun artçı saati: live ve bounded'ın son durumları aynı mı, eşleşme 1-1 mi?
WITH rows_ AS (
  SELECT run_id, candidate_id, state, first_trigger_event_ms, catalog_event_id, coalesce(catalog_version, 0) AS v,
    CASE state WHEN 'PRELIMINARY' THEN 0 WHEN 'CONFIRMED' THEN 1 WHEN 'PENDING_VALIDATION' THEN 2 WHEN 'UNMATCHED' THEN 3
               WHEN 'MATCHED' THEN 4 WHEN 'REVISED' THEN 5 WHEN 'DISCARDED' THEN 6 END AS rk
  FROM candidates_avro WHERE run_id = '${hivevar:live}'
  UNION ALL
  SELECT run_id, candidate_id, state, first_trigger_event_ms, catalog_event_id, coalesce(catalog_version, 0),
    CASE state WHEN 'PRELIMINARY' THEN 0 WHEN 'CONFIRMED' THEN 1 WHEN 'PENDING_VALIDATION' THEN 2 WHEN 'UNMATCHED' THEN 3
               WHEN 'MATCHED' THEN 4 WHEN 'REVISED' THEN 5 WHEN 'DISCARDED' THEN 6 END
  FROM candidates_bounded WHERE run_id = '${hivevar:bounded}'),
final_ AS (
  SELECT * FROM (SELECT r.*, row_number() OVER (PARTITION BY run_id, candidate_id ORDER BY rk DESC, v DESC) AS n FROM rows_ r) t
  WHERE n = 1),
busy AS (
  SELECT floor(first_trigger_event_ms / 3600000) AS h FROM final_
  WHERE run_id = '${hivevar:bounded}' AND state <> 'DISCARDED'
  GROUP BY floor(first_trigger_event_ms / 3600000) ORDER BY count(*) DESC, h LIMIT 1),
hour_ AS (SELECT f.* FROM final_ f JOIN busy b ON floor(f.first_trigger_event_ms / 3600000) = b.h)
SELECT
  from_unixtime(cast(min(first_trigger_event_ms) / 1000 AS BIGINT)) AS busiest_hour_utc_from,
  sum(CASE WHEN run_id = '${hivevar:live}' THEN 1 ELSE 0 END) AS live_candidates,
  sum(CASE WHEN run_id = '${hivevar:bounded}' THEN 1 ELSE 0 END) AS bounded_candidates,
  sum(CASE WHEN run_id = '${hivevar:bounded}' AND state IN ('MATCHED', 'REVISED') AND catalog_event_id IS NOT NULL
      THEN 1 ELSE 0 END) AS bounded_matched
FROM hour_;

-- 5) Aynı saatte live ve bounded'ın son durumları birebir mi? (Tez sayaç sınırı yüzünden iki ayrı sorgu)
DROP VIEW IF EXISTS uc2_final_tmp;
CREATE VIEW uc2_final_tmp AS
SELECT run_id, candidate_id, state, catalog_event_id, first_trigger_event_ms FROM (
  SELECT c.*, row_number() OVER (PARTITION BY run_id, candidate_id ORDER BY
    CASE state WHEN 'PRELIMINARY' THEN 0 WHEN 'CONFIRMED' THEN 1 WHEN 'PENDING_VALIDATION' THEN 2 WHEN 'UNMATCHED' THEN 3
               WHEN 'MATCHED' THEN 4 WHEN 'REVISED' THEN 5 WHEN 'DISCARDED' THEN 6 END DESC,
    coalesce(catalog_version, 0) DESC) AS n
  FROM (SELECT run_id, candidate_id, state, catalog_event_id, catalog_version, first_trigger_event_ms FROM candidates_avro
        WHERE run_id = '${hivevar:live}'
        UNION ALL SELECT run_id, candidate_id, state, catalog_event_id, catalog_version, first_trigger_event_ms
        FROM candidates_bounded WHERE run_id = '${hivevar:bounded}' AND state_event_ms <= ${hivevar:horizon_ms}) c) t
WHERE n = 1 AND first_trigger_event_ms >= ${hivevar:hour_ms} AND first_trigger_event_ms < ${hivevar:hour_ms} + 3600000;

SELECT count(*) AS candidates_in_hour,
  sum(CASE WHEN l.candidate_id IS NULL OR b.candidate_id IS NULL OR l.state <> b.state
           OR coalesce(l.catalog_event_id, '') <> coalesce(b.catalog_event_id, '') THEN 1 ELSE 0 END) AS live_vs_bounded_differences
FROM (SELECT * FROM uc2_final_tmp WHERE run_id = '${hivevar:live}') l
FULL OUTER JOIN (SELECT * FROM uc2_final_tmp WHERE run_id = '${hivevar:bounded}') b ON l.candidate_id = b.candidate_id;

SELECT run_id, count(*) AS events_matched_more_than_once FROM (
  SELECT run_id, catalog_event_id FROM uc2_final_tmp
  WHERE catalog_event_id IS NOT NULL AND state IN ('MATCHED', 'REVISED')
  GROUP BY run_id, catalog_event_id HAVING count(*) > 1) d GROUP BY run_id;

DROP VIEW uc2_final_tmp;
