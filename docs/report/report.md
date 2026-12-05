# Seismic Pulse — Term Project Report (Track C: Flink)

**Group members:** `<NAME SURNAME — STUDENT NUMBER>` · `<NAME SURNAME — STUDENT NUMBER>` *(to be filled in)*
**Course:** High Performance Data Processing · **Submission:** 30 December 2026
**Code:** this archive (`flink-job/`, `py/`, `infra/`, `scripts/`, `rules/`, `models/`, `schemas/`) · git commit named in every
`experiment_runs` row.

Every number in this report names the `run_id` that produced it (spec §5.6). The `experiment_runs` row of each run
(`/seismic/bounded/experiment_runs/<run_id>.parquet`, Hive table `experiment_runs`) records the track, run kind, assets
version, code commit (`-dirty` if the working tree differed from it), rule/feature/model versions with SHA-256 hashes,
the exact Kafka source offsets, replay speed and offset, the reorder lateness `L`, the effective parallelism and the
start and end time. Evidence for each section lives under `results/<phase>-<date>/` with a README listing the commands.

<!-- SECTIONS_RESULTS: filled from results/faz6-full-2026-12-05 -->

---

## 1. Track and why

We chose **Track C — Apache Flink 2.2 DataStream API in Java**, with Python for the producers (course code), training
(scikit-learn) and analysis scripts.

| Requirement | Why Flink fits |
|---|---|
| Kappa: live and bounded must be the *same code with the same streaming semantics* | A bounded `KafkaSource` in `STREAMING` mode runs the identical operator graph; the only difference is the stopping offsets recorded at start. No micro-batch boundaries that change watermarks or "too late" decisions (Spark `AvailableNow`), no hand-written end-offset logic (Kafka Streams). |
| UC1/UC2 are per-key state machines driven by event time | `KeyedProcessFunction` + event-time timers map one-to-one onto the reference methods (per-station filter state, per-partition reorder buffer, association/matching agenda). |
| HDFS output in Avro (live) and Parquet (bounded), exactly once | `FileSink` with Avro/Parquet bulk writers commits files on checkpoints (two-phase commit with a replayable source). |
| Fault tolerance experiment | Checkpoints to HDFS, automatic restart from the last completed checkpoint, retained checkpoints usable as savepoints. |
| Course helpers | `edu.hpdp.seismo.Dsp` (Java) with test vectors — our UC1 filter is the course reference bit for bit. |

Costs we accepted: the 1.x → 2.x API changes (caught by the spike), Java for all stateful logic, and Python ↔ Java model
parity (one JSON format and one scoring formula, tested on both sides with the same vector).

## 2. Technology spike

`results/spike-dev-2026-12-04/README.md` (Dev tier, 2019-07-06 03:00–03:20, `--speed 60`, jitter 0 and 5 s):

| Spike item | Result |
|---|---|
| Keyed state | `PartitionClock` (keyed by partition) and the per-station minute counter (keyed by `seed_id`). |
| Event-time timers on quiet partitions | 8 of 12 partitions carried only heartbeats; minute timers fired from the heartbeat-driven watermark. |
| Live = bounded | jitter 0: IDENTICAL (95/95; 5 rows = live's still-open last minute); jitter 5: IDENTICAL (100/100, the same 4 135 late chunks in both). |
| Flink Avro → Hive; Flink Parquet `TIMESTAMP` → Hive 4 | Both read; a live-Avro ⋈ bounded-Parquet join had 0 unmatched rows. |

The spike found the most important design rule of the project: with `withIdleness(30 s)` and the "too late" decision
taken against the *global* watermark, live and bounded differed (840 chunks late only in live), because the global
watermark depends on how fast each partition is read. We moved the decision to a `keyBy(partition)` operator that uses the
partition's own clock (last heartbeat − L − 1) and turned idleness off (every partition gets a heartbeat each second).
After that every live/bounded comparison in the project has been identical up to the explained tail.

## 3. Deployment

```
            course producers (Python, unchanged)                          Docker Compose project "seismic"
  waveform_producer.py ─► seis.waveform.chunks  (12 p, key seed_id)  ┐    ┌──────────────────────────────┐
  catalog_producer.py  ─► seis.catalog.feed     (1 p, available_at)  ├──► │ Kafka 4.1 (KRaft, 1 broker)  │
  py/training_producer ─► seis.training.chunks  (12 p)               ┘    └──────────────┬───────────────┘
                                                                                         │
     ┌──────────────── Flink 2.2.1: JobManager + 1 TaskManager (4 slots), checkpoints on HDFS ─────────────┐
     │ source (heartbeat watermarks, L + 2 s) ─► UC1 keyBy(partition): reorder L, dedupe, too-late,        │
     │   STA/LTA per station, triggers, station_health, 3 s P window (Pd, τc)                               │
     │ ─► UC2 (p=1): association 15 s / 150 km, catalog matching ±60 s, revisions, labels for UC4           │
     │ ─► UC4 (p=1): first 3 stations → M̂ = eew_magnitude, alert ≥ 4.0                                    │
     │ catalog ─► UC3 (p=1): latest-version map, 6-hour slots × 140 cells, forecast_m3_7d, t + 14 d labels  │
     │ ML platform: predictions / labels / evaluation (delayed label join)                                  │
     └───────┬──────────────────────────────────────────────┬──────────────────────────────────────────────┘
             │ live: Avro FileSink + Kafka (seis.triggers,   │ bounded: Parquet FileSink
             ▼ seis.candidates, seis.predictions)            ▼
     HDFS 3.4.1 /seismic/live/<table>/…            /seismic/bounded/<table>/…  (+ experiment_runs, training_sets,
             └──────────── Hive 4.0.1 external tables (Avro live, Parquet bounded twins) ────────────┘  model_registry)
                                              ▲
                     Python: training (uc3_train / uc4_train), course scorer, reconcile, plots
```

All services run in one Docker Compose project (`infra/compose.sh` adds `infra/docker-compose.flink.yml` to the course's
compose file). Flink: `parallelism.default 2`, hashmap state backend, checkpoints and savepoints on HDFS, 3 retained.

## 4. How to run everything

```bash
bash infra/compose.sh up -d --build            # Kafka, HDFS, Hive, Flink (first time: builds the Flink image)
bash infra/topics.sh                           # source and derived topics, retention -1
bash scripts/hive.sh -f infra/hive/contract.hql
# build the job (Java 21, Maven) — tests run in a Linux container
docker run --rm -v "$PWD":/w -v ~/.m2:/root/.m2 -w /w/flink-job maven:3.9.12-eclipse-temurin-21 mvn -q package
# canonical replay set: produced once and kept (retention -1)
python course-assets-v1/course-assets-v1/producers/catalog_producer.py --start 2000-01-01T00:00:00Z --end 2020-01-15T00:00:00Z --speed max
python course-assets-v1/course-assets-v1/producers/waveform_producer.py --stations all \
       --start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z --speed max --cache cache/waveforms
# live (detached) and bounded (attached) runs of the same job
bash infra/run-job.sh live    <run_id> --uc 1,2,3,4 --model-versions forecast_m3_7d=v1,eew_magnitude=v1
bash infra/run-job.sh bounded <run_id> --uc 1,2,3,4 --model-versions forecast_m3_7d=v1,eew_magnitude=v1 \
       --start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z
bash scripts/stop-live.sh <run_id>             # stop a live run with a savepoint (closes open files)
bash scripts/hive.sh -f infra/hive/repair.hql  # register new partitions
bash scripts/score.sh <run_id> --uc 1,2,3,4    # course scorer → results/<run_id>/scorer.json
python py/reconcile.py export/seismic --live <live run> --bounded <bounded run> --json …
```

Training (bounded runs on the training topic, then Python): `py/uc4_train.py`, `py/uc3_train.py`, published with
`scripts/publish_ml.sh`. Experiments: `scripts/exp2_late.sh`, `infra/hive/exp3_v2.hql`, `scripts/exp4_kill.sh`,
`scripts/exp5_formats.sh` (see §6).

<!-- SECTIONS_UC_AND_EXPERIMENTS -->

## 8. Hardest data problems

1. **The course chunker emits 199 + 1-sample chunks.** All stations' samples sit 8 ms off the 2 s grid, so
   `miniseed_to_chunks` produces a 199-sample chunk followed by a 1-sample chunk. The message count doubles (432 000 chunks
   per Dev day for 5 stations) and any code that assumes 200 samples breaks. We compute every chunk end as
   `start + n·dt` and treat adjacent pieces as contiguous (no gap); health counts and the latency budget are read with this
   in mind.
2. **Watermarks that do not depend on read speed.** Bounded reading runs partitions at different speeds; the global
   watermark is therefore not a function of the data alone. Decisions that must be identical live and bounded ("too
   late", minute closing) use per-partition clocks; event-time operators downstream (UC2, UC3) are single-key and
   consume a watermark that only advances on heartbeats.
3. **Jitter larger than L.** A chunk delayed by δ > L is still accepted (the partition clock has not passed its end + L)
   but its trigger can fall behind the UC2 watermark. UC2's agenda therefore runs a configurable slack behind the
   watermark: 0 on canonical input (proved and measured: identical results, ~9 s lower alert latency) and jitter + 2 s
   for jittered replays (`infra/run-job.sh` adds it automatically).
4. **Catalog revisions.** Versions arrive up to 7 days late and can move an event in time and magnitude. UC2 re-matches
   locally (±60 s), writes REVISED rows (debounced 600 s), and re-labels UC4 entities with a new `label_version`; UC3
   keeps a latest-version map and decides labels at t + 14 d, which equals the final catalog.
5. **Delayed labels and leakage.** UC3 labels need 7 days of future; training splits are by time (2000–2017 / 2018 /
   2019), v2 adds a 7-day purge between train and validation; aftershock sequences would leak across a random split.

## 9. What another track would have done differently

- **Track A (Spark Structured Streaming):** the bounded run would be `Trigger.AvailableNow`; the micro-batch boundaries
  decide when the watermark moves, so "too late" decisions and UC2's agenda would depend on batch sizing and we would
  need the same per-partition-clock trick inside `transformWithState`. Training would use MLlib (spec requirement for A),
  and stateful Python UDFs would cost throughput on 24 M+ messages.
- **Track B (Kafka Streams):** state stores and punctuators fit UC1/UC2 well and exactly-once is built in
  (`exactly_once_v2`, standby replicas for fast failover), but there is no HDFS sink — Avro/Parquet files would come
  from Kafka Connect or our own writer — and the bounded run must stop at end offsets recorded at start by hand.

## 10. Honest limits

See `docs/report_notes.md` (kept in the archive). In short: the course chunker artefact; UC4 training windows cover a
median 62 % of the stations active that year; UC2 re-matches locally (±60 s), so transitive chains of the global greedy
matcher are not followed; a REVISED match that loses its partner does not retract the UC4 label; UC3 cell rates come from
2000–2017 (a small look-ahead for training rows); Kafka output topics are at-least-once (HDFS is exactly-once); the
end-to-end latency is measured from the source deserializer (a lower bound: time spent in Kafka and the fetcher queue is
not included); `withIdleness` is off by design.

## References

- SCEDC (2013): Southern California Earthquake Data Center, Caltech. doi:10.7909/C3WD3xH1
- California Institute of Technology and United States Geological Survey Pasadena (1926): Southern California Seismic
  Network. International Federation of Digital Seismograph Networks. doi:10.7914/SN/CI
- AWS Open Data: Southern California Earthquake Data (`s3://scedc-pds`).
- California Geological Survey — Fault Activity Map of California.
- Course assets `course-assets-v1` (producers, scorer, contract, `seismohelpers`); Apache Flink 2.2 documentation
  (execution mode, Kafka connector, FileSink); Kafka 4.1 upgrade notes.
