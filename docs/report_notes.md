# Report notes — honest limits and design rationale

Background for the report's "Hardest data problems" and "Honest limits" sections. Each item: what, why, effect, evidence.
(An earlier Turkish version is in the git history.)

## Data

- **The course chunker produces 199 + 1-sample chunks.** `seismohelpers.miniseed_to_chunks` emits alternating 199- and
  1-sample chunks instead of 2 s chunks because of an 8 ms grid shift (all 5 Dev-tier stations; about twice the message
  count: 432 000 chunks for 5 stations on the Dev day). On the full tier 35 of the 40 stations send 60 chunks per minute;
  AVM, DAW, FDR, POR and WBM keep whole 2 s chunks (30 per minute), and experiment 2 hurts them far less (report §6.2). Chunk ends are
  always computed as `start + n·dt`; no sample count is assumed.
- **UC4 training windows cover only part of the stations.** In `training_windows/index.csv` the windows of an event cover
  a median 62 % (at least 5 %) of the stations active that year according to `stations_by_year.csv` — most likely only
  the stations with a P pick. The spec says "all stations available that year"; we used all windows the course provides
  and did not create missing ones. Effect: in training, the first 3 stations of a PRELIMINARY candidate may miss stations
  that could trigger live. Evidence: 0 rows in index.csv for stations not available that year; statuses ok 7 962,
  no_file 115, unreadable 10, gap 5.
- **Excluded events.** The `uc4_train.py` report lists excluded events by magnitude × reason; at station level only P-pick
  mismatches are counted per station (INCOMPLETE and "no candidate formed" are event-level).

## UC2

- **Local re-matching (±60 s).** On every change, the ±60 s neighbourhood of the changed point and its current partners
  are re-matched; transitive chains of the global greedy matcher (a re-match changing a partner outside the 60 s window)
  are not followed. Consistent with the spec's ±60 s rule; in rare cases it can differ from the scorer's global greedy
  result. Final states agree with the scorer on the Dev tier; on the full tier 99.6 % of group matches agree with the
  official matching (f6-live14b-v1).
- **REVISED rows are debounced for 600 s.** The scorer does not look at time between rows of the same rank (two REVISED
  rows), so several REVISED rows can make it pick the wrong final state; `revision_debounce_s` reduced the effect to
  2 of 651 matches.
- **A REVISED candidate that loses its partner: label retracted (fixed 8 December, `2d75ac1`).** Before, its last UC4
  label stayed in evaluation. Now a new label version with `label_status = RETRACTED` is written. The runs in the report
  predate the change; on the full-tier 6 July day it adds 7 retracted labels and changes no contract table
  (`results/retraction-2026-12-08/`).
- **Agenda slack.** The UC2 agenda runs `agenda_slack` behind the watermark. On the canonical input (jitter 0) the slack is
  0: the source watermark is L + max_chunk_ms behind, so a trigger's time is later than the previous watermark of the
  partition that emits it. If a chunk is sent δ (0..jitter) after its end and δ > L (at most +1 s because of the
  heartbeat grid), UC1 accepts and releases it at once, but the trigger in its first sample may be behind UC2's
  watermark: the bound is **jitter > L**. `infra/run-job.sh` adds `--agenda-slack-ms = jitter + 2000` if the replay
  line's jitter exceeds L and no slack is given; the experiment 2 runs pass 10 000 ms explicitly (all five, jitter 0
  included). Other assumptions: `--idle-ms` off, one producer run per topic (send order = end order), catalog topic in
  available_at order. The number of late inputs is written to experiment_runs.args at the end of a bounded run
  (`result.uc2_late_items`). Evidence: Dev day bounded, slack 0 ↔ 10 s, 7 tables identical (`results/fixes-2026-12-05/`);
  experiment 2, slack 0 ↔ 10 s with jitter 5 s, 0 late inputs, identical candidate rows.
- **UC2 and the catalog watermark (fixed 6 December).** The single UC2 operator processed its agenda at the minimum of
  the trigger and catalog watermarks, so that live and bounded take every decision in the same order. With the catalog
  replayed in step with the waveforms (spec §3.2: same `--wall-zero`, one catalog heartbeat per event-minute), PRELIMINARY
  — and with it the UC4 alert — waited for the next catalog heartbeat: measured in the M7.1 hour (f6-instep-m71-L1000-old)
  scoring latency p50 2.4 s, p95 25 s, max 44 s, and the last ~30 s of the hour never decided. UC2 is now two operators on
  one engine (`Uc2Engine` roles ASSOCIATE and MATCH): association (PRELIMINARY, CONFIRMED, DISCARDED,
  PENDING_VALIDATION) advances on the trigger watermark alone; matching receives each closed candidate at its close time
  and advances on the minimum with the catalog. Matching needs only the first trigger time and first station, fixed when a
  candidate is created, and the matcher keeps the same agenda slack, so closed candidates never arrive behind its
  watermark. Same decisions as before (`Uc2SplitTest`; old ↔ new code on the Dev-tier day, eq-old-2 / eq-new-2; in-step
  ↔ pre-written catalog in both latency windows), alert latency independent of the catalog's pace
  (`results/latency-instep-2026-12-06/`). The 14-day runs keep reading the pre-written canonical catalog topic.

## UC3

- **Training rows start in 2001.** The slots of 2000 only build state, so v1 and v2 are fitted on 2001–2017 (report §5.3);
  the `train` field of the model files names the spec's 2000–2017 window.
- **Cell rates from 2000–2017.** `lambda_m3_per_day` (base rate) and `weekly_avg_m15` (denominator of rate_ratio_7d) are
  computed from the 2000–2017 training period and also used in the training years' features: a small look-ahead for
  training rows. Consistent with the spec's feature definition (long-term average); the test years (2018, 2019) are not
  used.
- **Warm-up start.** Spec (§2.3, "fixed"): the live run reads the catalog from 2019-06-04. Official runs use this value.
  With 30 days of state, `hours_since_m3` (capped at one year) can differ from training in the first live slots (27 of 104
  cells on the Dev tier); an extra run starting at 2018-07-04 measures the effect (+0.0025 Brier skill).
- **No 7-day purge between training and validation in v1.** Labels of the rows at the end of 2017 look into the first
  week of 2018; v2 adds the purge.
- **v1 extrapolation.** `rate_ratio_7d` is a raw count ratio, so on the busiest aftershock days the logistic model does not
  saturate but drops to ~0; v2 uses log-transformed features (experiment 3).
- **The choice of v2 saw the test year.** The log1p and purge decisions were taken after looking at v1's behaviour on the
  2019 aftershock days; v2's 2019 skill (0.334 over all of 2019 in the training report, 0.411 in the live window of
  f6-live14b-v2) is not a fully blind test. The selection criterion is the validation year 2018 (v1 0.287 → v2 0.293).
- **Final candidate state in experiment queries.** `exp2_counts.hql` and `exp3_v2.hql` pick the final state by the largest
  `state_event_ms`; since two states can be written in the same millisecond (e.g. PRELIMINARY and DISCARDED), ties are
  broken by life-cycle order (PRELIMINARY < CONFIRMED < PENDING_VALIDATION < DISCARDED < UNMATCHED < MATCHED < REVISED).
  The first version without a tie-break depended on file order (763 ↔ 764 DISCARDED in experiment 2). Official final
  states are those of the course scorer (state rank).

## Engine settings

- **withIdleness off.** The spec says "heartbeats plus your engine's setting (withIdleness)". Every partition gets a
  heartbeat each second, so it is not needed; when enabled it depends on wall-clock time, and if the job starts before the
  producer it marks all splits idle and advances the watermark with the first partition to wake up (phase 0 finding,
  live ≠ bounded). It can be enabled with `--idle-ms` (only as a safety valve for a partition whose heartbeat stops).
- **"Too late" against the partition clock.** The global watermark is the minimum over all partitions; in a bounded run
  partitions are read at different speeds, so the same chunk could count as late live and on time bounded. UC1's
  decisions depend only on the partition's offset order.
- **Kafka output guarantee: AT_LEAST_ONCE.** `seis.triggers`, `seis.candidates` and `seis.predictions` are not
  transactional, to keep alert latency low; consumers de-duplicate by the deterministic key: triggers (run_id, seed_id,
  kind, trigger_event_ms), candidates (run_id, candidate_id, state, state_event_ms, catalog_event_id, catalog_version),
  predictions (run_id, model_name, entity_id, event_ms). All live runs write to the same topics, separated by run_id in
  the JSON. The Kafka record timestamp is the publication time (wall clock). HDFS output is exactly-once (FileSink
  checkpoint commit).
- **Watermarks are not checkpointed.** After a restore Flink starts every source watermark at MIN until it reads a new
  record. In the live job the catalog topic is written to the end in advance, so the restored catalog source reads no new
  record, and UC2, which uses the minimum of both inputs, waited forever (first run of experiment 4, `f6-exp4`: 528
  candidate rows missing). Fix `RestoredWatermark` (`8173128`): stores the last forwarded catalog watermark in operator
  state behind the catalog source and re-emits it on restore. The same limit applies to the chunk source if its producer
  had finished before the restore (not the case in a real live stream, nor in experiment 4).
- **UC4 latency measurement.** `third_chunk_arrival_wall_ms` is set in the source deserializer (not in UC1), so the
  end-to-end latency includes queueing between source and UC1. Deserialization happens when the record is taken from the
  KafkaSource fetcher queue: time spent in Kafka and in the fetcher queue is not included, so end-to-end is a lower
  bound. Extra reference: `emitted − (replay_offset + chunk end)` (relative to the producer's send time).
