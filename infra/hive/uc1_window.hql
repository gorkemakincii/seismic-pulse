-- UC1 kabul görünümü (spec §4 UC1, §8.2 Hive ekran görüntüsü), tek bir live koşusu için (live Avro tabloları):
-- koşunun experiment_runs satırı, trigger türleri, istasyon sağlığının özeti, 5 dakikalık TRIGGER_ON sayıları.
-- Kullanım: scripts/hive.sh --hivevar run=<run_id> -f infra/hive/uc1_window.hql
SELECT run_id, run_kind, code_commit, replay_speed, reorder_lateness_ms, ucs, start_time, end_time
FROM experiment_runs WHERE run_id = '${hivevar:run}';

SELECT kind, count(*) AS n, round(avg(peak_ratio), 2) AS avg_peak, round(max(peak_ratio), 1) AS max_peak
FROM triggers_avro WHERE run_id = '${hivevar:run}' GROUP BY kind ORDER BY kind;

SELECT count(DISTINCT seed_id) AS stations, count(DISTINCT minute_event_ms) AS minutes, sum(chunks) AS chunks,
       sum(duplicates) AS dups, sum(chunks_too_late) AS too_late, round(sum(gap_seconds), 1) AS gap_s,
       round(avg(mean_delay_ms), 0) AS avg_delay_ms
FROM station_health_avro WHERE run_id = '${hivevar:run}';

SELECT from_unixtime(cast(floor(trigger_event_ms / 300000) * 300 AS BIGINT), 'HH:mm') AS utc_5min, count(*) AS triggers_on
FROM triggers_avro WHERE run_id = '${hivevar:run}' AND kind = 'TRIGGER_ON'
GROUP BY floor(trigger_event_ms / 300000) ORDER BY utc_5min;
