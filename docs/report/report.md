# Seismic Pulse — Term Project Report (Track C: Flink)

**Group members:** Görkem Ege Akıncı — 05220000315 · Mert Akyıldız — 05220000358  
**Course:** High Performance Data Processing · **Submission:** 30 December 2026  
**Code:** this archive (`flink-job/`, `py/`, `infra/`, `scripts/`, `rules/`, `models/`, `schemas/`) · git commit named in every
`experiment_runs` row.

Every number in this report names the `run_id` that produced it (spec §5.6). The `experiment_runs` row of each run
(`/seismic/bounded/experiment_runs/<run_id>.parquet`, Hive table `experiment_runs`) records the track, run kind, assets
version, code commit (`-dirty` if the working tree differed from it), rule/feature/model versions with SHA-256 hashes,
the exact Kafka source offsets, replay speed and offset, the reorder lateness `L`, the effective parallelism and the
start and end time. Evidence for each section lives under `results/<phase>-<date>/` with a README listing the commands.

### Results at a glance

| Item | run_id | Result |
|---|---|---|
| UC1 ordering fixtures | `OrderingFixturesTest` | 10 / 10 (5 fixtures × L = 1 s, 5 s) |
| UC1 vs official P picks, full tier 14 days (Dev-tier day) | f6-live14b-v1 (dev-uc1-bounded-2) | precision 0.244, recall 0.474, trigger − pick median 120 ms (0.401 / 0.384 / 100 ms) |
| UC2 matched rate / false per day / DISCARDED / time-to-match, full tier 14 days (Dev-tier day) | f6-live14b-v1 (dev-uc2-bounded-2) | 0.372 / 1 793 / 0.209 / 360 s (0.902 / 71 / 0.293 / 374 s) |
| UC3 Brier skill 2018 / 2019 (reference model v1) | uc3-score-v1c | 0.287 / 0.281 (live window: 0.331, uc3-live-3) |
| UC4 MAE 2018 / 2019 live window (14 days) | uc4-eval-2018 / f6-live14b-v1 | 0.253 / 0.941 (M6.4, M7.1 hours: 0.73, 0.64) |
| UC4 end-to-end latency p50 / p95, L = 1 s | f6-lat-m71-L1000 | 1.16 s / 2.14 s; origin → alert 8.2 s (M7.1) |
| UC3 Brier skill of the live forecasts, 2019-07-04 → 12-31 (724 slots × 140 cells; the catalog runs on after the 14 waveform days) | f6-live14b-v1 (= f6-bounded14-p2) | 0.331 |
| UC4 hits / misses / false alarms, full tier 14 days | f6-live14b-v1 (= f6-bounded14-p2) | 29 / 78 / 155 |
| Exp. 1 reconciliation, 14 days full tier | f6-live14b-v1 ↔ f6-bounded14-p2 | 0 unexplained differences; all differences are the live run's unfinished tail |
| Exp. 2 late data | exp2-j5-L1000 | L < jitter: 31.5 % too-late chunks, TRIGGER_ON −96 %; L ≥ jitter: identical to jitter 0 |
| Exp. 3 v2 reprocessing | f6-live14b-v2 (exp3cu-v2) | rule on 3.5: TRIGGER_ON +13.8 %; forecast v2 skill 0.331 → 0.411 (Hive; course scorer 0.4105); old files readable via Avro resolution; a late v2 caught up one full-tier day in 49 s |
| Exp. 4 fault tolerance | f6-exp4d (f6-exp4e, split UC2) | HDFS exactly-once (0 lost, 0 duplicated, UC1–UC4); Kafka at-least-once; kill → first output 27.7 s (29.7 s); course scorer: killed run = reference up to the horizon |
| UC4 with the catalog in step (spec §3.2) | f6-instep-m71-L1000, f6-instep-m71-L1000-old | split UC2: same decisions and latencies as with the catalog ahead; single UC2 operator: alerts delayed up to 44 s |
| Exp. 5 throughput p = 1 / 2 / 4 | f6-bounded14-p1/-p2/-p4 | 186 k / 273 k / 315 k messages/s, identical output; station health in Parquet 7.2× smaller (triggers 1.46×), query 4.9× faster (1.9× at equal file count) |

---

## 1. Track and why

We chose **Track C — Apache Flink 2.2 DataStream API in Java**, with Python for the producers (course code), training
(scikit-learn) and analysis scripts.

| Requirement | Why Flink fits |
|---|---|
| Kappa: live and bounded must be the *same code with the same streaming semantics* | A bounded `KafkaSource` in `STREAMING` mode (set explicitly in the launcher) runs the identical operator graph; the only difference is the stopping offsets recorded at start. No micro-batch boundaries that change watermarks or "too late" decisions (Spark `AvailableNow`), no hand-written end-offset logic (Kafka Streams). |
| UC1/UC2 are per-key state machines driven by event time | `KeyedProcessFunction` + event-time timers map one-to-one onto the reference methods (per-station filter state, per-partition reorder buffer, association/matching agenda). |
| HDFS output in Avro (live) and Parquet (bounded), exactly once | `FileSink` with Avro/Parquet bulk writers commits files on checkpoints (two-phase commit with a replayable source). |
| Fault tolerance experiment | Checkpoints to HDFS, automatic restart from the last completed checkpoint, retained checkpoints usable as savepoints. |
| Course helpers | `edu.hpdp.seismo.Dsp` (Java) with test vectors — our UC1 filter is the course reference bit for bit. |

Costs we accepted: the 1.x → 2.x API changes (caught by the spike), Java for all stateful logic, and Python ↔ Java model
parity (one JSON format and one scoring formula, tested on both sides with the same vector).

## 2. Technology spike

`results/spike-dev-2026-12-04/README.md` (Dev tier, 2019-07-06 03:00–03:20, `--speed 60`, jitter 0 and 5 s; runs
`spike-live-j0` / `spike-bounded-j0` and `spike-live-j5` / `spike-bounded-j5`):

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

![Spike: live Avro and bounded Parquet read by Hive](img/hive_spike.png)
*Figure 1. Technology spike: live Avro and bounded Parquet read by Hive (spike-live-j0, spike-bounded-j0)*

## 3. Deployment

```
            course producers (Python, unchanged)                          Docker Compose project "seismic"
  waveform_producer.py ─► seis.waveform.chunks  (12 p, key seed_id)  ┐    ┌──────────────────────────────┐
  catalog_producer.py  ─► seis.catalog.feed     (1 p, available_at)  ├──► │ Kafka 4.1 (KRaft, 1 broker)  │
  py/training_producer ─► seis.training.chunks  (12 p)               ┘    └──────────────┬───────────────┘
                                                                                         │
     ┌──────────────── Flink 2.2.1: JobManager + 1 TaskManager (4 slots), checkpoints on HDFS ─────────────┐
     │ source (heartbeat watermarks, L + 2 s) ─► UC1 keyBy(partition): reorder L, dedupe, too-late,        │
     │   STA/LTA per station, triggers, station_health, 3 s P window (Pd, τc)                              │
     │ ─► UC2 association (p=1, trigger watermark): 15 s / 150 km, PRELIMINARY → UC4                       │
     │ ─► UC2 matching (p=1, + catalog): ±60 s re-matching, revisions, labels for UC4                      │
     │ ─► UC4 (p=1): first 3 stations → M̂ = eew_magnitude, alert ≥ 4.0                                     │
     │ catalog ─► UC3 (p=1): latest-version map, 6-hour slots × 140 cells, forecast_m3_7d, t + 14 d labels │
     │ ML platform: predictions / labels / evaluation (delayed label join)                                 │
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

### 3.1 Storage layout and Hive tables (spec §7)

- **Layout.** `/seismic/<live|bounded>/<contract table>/<partition columns>/dt=YYYY-MM-DD/`, partitions as in the
  contract (`rule_version` for UC1–UC3, `model_name` and `model_version` for predictions; `station_health` by `dt`);
  every row carries `run_id`. The DDL is `infra/hive/contract.hql`: the course's contract tables with a few added
  columns (`candidates.state_event_ms`; `region_profiles.is_warmup`, `feature_version`; `experiment_runs.ucs`,
  `rules_sha256`, `models_sha256`, `args`), plus our extra tables; new partitions are registered with `MSCK REPAIR TABLE` (`infra/hive/repair.hql`).
- **Live = Avro, bounded = Parquet, two Hive tables per contract table.** The course DDL points each contract table
  (`triggers_avro`, `candidates_avro`, …) at the live Avro directory, so those names keep their contract meaning. The
  bounded run's Parquet files of the same table sit in `/seismic/bounded/<contract table>/` (the scorer finds them there)
  and are exposed as a twin table with the suffix `_bounded` (`triggers_bounded`, `candidates_bounded`, …). A query on a
  bounded run therefore reads `*_bounded`; `SELECT … FROM triggers_avro WHERE run_id = '<bounded run>'` returns nothing.
  `region_profiles_pq` and `experiment_runs` are Parquet as in the contract; the live run's region profiles are Avro in
  `/seismic/live/region_profiles_pq/` (table `region_profiles_live`).
- **Time columns (deviation).** Spec §7: times are BIGINT in Avro and TIMESTAMP in Parquet. Our Parquet files keep every
  `*_ms` column as BIGINT, because the course scorer and our reconciliation read live and bounded rows with the same
  column names, and add a TIMESTAMP twin `*_ts` for each (`trigger_event_ts`, `event_ts`, `emitted_wall_ts`, …);
  `region_profiles_pq.slot_start` and `experiment_runs.start_time / end_time` are TIMESTAMP as specified.
- **Small files.** Bulk formats can only roll on a checkpoint, so each open partition gets one file per checkpoint
  (60 s by default) plus a roll after 5 s without records (`CheckpointOrIdleRollingPolicy`, so that a finished run's
  files are closed). The 14-day live run left 786 Avro files for 800 k station-health rows; experiment 5 measures what
  this costs a query (§6.5). Remedies not applied: a longer checkpoint interval (it also delays exactly-once commits) or
  a periodic compaction into fewer files.

### 3.2 Data conventions

All timestamps in tables, queries and this report are UTC (the M7.1 is 2019-07-06 03:19:53 UTC, 5 July local time).
Waveforms come from the SCEDC S3 archive through the course producer (cached once, §4); station coordinates and
sensitivities come from the course's `stations.csv` (derived from the station metadata, D4) — no StationXML is read.
Catalog, picks and training windows come only from the course package. The 14-day replay holds 59 301 449 messages
rather than the spec's ~24 M: the course chunker emits alternating 199- and 1-sample chunks (44 786 249 chunks instead of
~22 M two-second ones, §8) and every one of the 12 partitions receives a heartbeat per event-second (14 515 200).
Measured on the Dev tier first (spec §3.3): the Dev-tier day (5 stations, 1 468 800 messages) took 188.6 MB in Kafka,
which scales to ≈ 21 GB for 40 stations × 14 days (spec: ~19 GB raw; `results/uc2-split-2026-12-06/devtier_kafka_size.txt`); the station-day files of the full tier are 6.4 GB
(§4).

## 4. How to run everything

**Prerequisites.** Docker Desktop (≥ 16 GB for the VM is comfortable; we ran with 15.5 GB), Git Bash on Windows or any
POSIX shell, Python 3.12 (tested) with `pip install -r requirements.txt` (pyarrow, fastavro, confluent-kafka, obspy, numpy,
pandas, scikit-learn, matplotlib, Pillow, Markdown). The course archive is not redistributed in this zip: unzip
`course-assets-v1.zip` at the repository root so that `course-assets-v1/course-assets-v1/` exists — the Flink build
compiles the course's `seismohelpers` Java helpers from there (`flink-job/pom.xml`), and the producers, fixtures, static
data and scorer are used from there unchanged. Waveforms are fetched once from the public SCEDC bucket
(`python scripts/prefetch_waveforms.py`; 557 station-day files, 6.4 GB in `cache/waveforms` for
40 stations × 14 days).
`scripts/score.sh` first exports all of `/seismic` from HDFS (`SKIP_EXPORT=1` to reuse an export); for 14-day runs
filter with `py/export_subset.py` and score with `py/score_fast.py` (§5).

```bash
bash infra/compose.sh up -d --build            # Kafka, HDFS, Hive, Flink (first time: builds the Flink image)
bash infra/topics.sh                           # source and derived topics, retention -1
bash scripts/hive.sh -f infra/hive/contract.hql
# build the job (Java 21, Maven) — tests run in a Linux container
docker run --rm -v "$PWD":/w -v ~/.m2:/root/.m2 -w /w/flink-job maven:3.9.12-eclipse-temurin-21 mvn -q package
# canonical replay set: produced once and kept (retention -1); py/produce_to.py runs the course producers unchanged
# (topic name + a FIFO tie-break for the producer's heap, which crashed on equal send times in the 14-day set)
python py/produce_to.py catalog  seis.catalog.feed --start 2000-01-01T00:00:00Z --end 2020-01-15T00:00:00Z --speed max
python py/produce_to.py waveform seis.waveform.chunks --stations all \
       --start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z --speed max
# live (detached) and bounded (attached) runs of the same job
bash infra/run-job.sh live    <run_id> --uc 1,2,3,4 --model-versions forecast_m3_7d=v1,eew_magnitude=v1
bash infra/run-job.sh bounded <run_id> --uc 1,2,3,4 --model-versions forecast_m3_7d=v1,eew_magnitude=v1 \
       --start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z
bash scripts/stop-live.sh <run_id>             # stop a live run with a savepoint (closes open files)
bash scripts/hive.sh -f infra/hive/repair.hql  # register new partitions
bash scripts/score.sh <run_id> --uc 1,2,3,4    # course scorer → results/<run_id>/scorer.json
python py/reconcile.py export/seismic --live <live run> --bounded <bounded run> --json …
```

**Training and evaluation** (the same Java operators produce the training features as bounded runs; Python fits the
models; every step writes an `experiment_runs` row):

```bash
python py/produce_to.py catalog seis.catalog.history \
       --start 2000-01-01T00:00:00Z --end 2020-01-15T00:00:00Z --speed max
python py/training_producer.py                       # seis.training.chunks: course training windows, 7 962 windows
# UC4: features from the training windows (UC1 + UC2 + UC4, no catalog), then fit, register, publish
bash infra/run-job.sh bounded uc4-train-features-4 --uc 1,2,4 --chunks-topic seis.training.chunks --catalog-topic none
python py/uc4_train.py export/seismic --run-id uc4-train-features-4 --version v1 --report <report.json> --register-only
# UC3: point-in-time slot features 2000-2020 from the catalog history, then fit v1 and v2
bash infra/run-job.sh bounded uc3-features-2 --uc 3 --catalog-topic seis.catalog.history \
       --catalog-start 2000-01-01T00:00:00Z --uc3-live-from 2001-01-01T00:00:00Z
python py/uc3_train.py export/seismic --run-id uc3-features-2 --version v1 --register-only
python py/uc3_train.py export/seismic --run-id uc3-features-2 --version v2 --log1p --purge-days 7 --output-fields lift
bash scripts/publish_ml.sh                           # training_sets, model_registry, training experiment_runs -> Hive
# UC4 MAE on 2018: training topic 2018 + catalog history, scored with the course scorer
bash infra/run-job.sh bounded uc4-eval-2018 --uc 1,2,4 --model-versions eew_magnitude=v1 \
       --chunks-topic seis.training.chunks --catalog-topic seis.catalog.history \
       --start 2018-01-01T00:00:00Z --end 2019-01-01T00:00:00Z --catalog-start 2017-12-01T00:00:00Z
bash scripts/load_catalog_csv.sh                     # course catalog CSV -> HDFS, for the independent UC3 Hive check
```

Rebuild the job jar after training (models and rules are embedded in it). The v1 models were first fitted on the
feature runs `uc4-train-features-3` and `uc3-features-1` (named inside `models/*/v1.json`); after the provenance fixes
they were re-fitted with `--register-only` on `uc4-train-features-4` and `uc3-features-2`, which checks that the
coefficients are identical (relative difference < 1e-6) and registers the model without rewriting its JSON — the
registered SHA-256 equals the file's. Without `--register-only` the trainer refuses to overwrite an existing version. Experiments: `scripts/exp2_late.sh`,
`scripts/exp3_v2.sh`, `scripts/exp4_kill.sh`, `scripts/exp5_formats.sh`, `scripts/exp5_isolated.sh`; the two
`--speed 1` windows with the catalog in step: `scripts/latency_instep.sh RUN START END TOPIC_PREFIX` (needs only the two
days: `python scripts/prefetch_waveforms.py --dates 2019-07-04,2019-07-06`); each evidence folder's README lists its
exact commands. The report tests (`python -m pytest tests/report`, offline) check every path, image, run_id and ~430
numbers of this report against the evidence files. Code tests: `mvn test` in `flink-job/` (74 tests: the UC1–UC4
logic with the course fixtures, the UC1 and UC2 Flink operators on a local MiniCluster, a checkpoint/restore test for
every operator, the shared model vectors, and against a real Kafka the offset resolution, the bounded stop at the end
offsets recorded at start and `Launcher.main` end to end — skipped when no Kafka is reachable) and
`python -m pytest tests/py` (scoring, the experiment 1 comparator, the indexed scorer matching of §5, shellcheck and
syntax of every script). `scripts/smoke_test.sh` runs a 10-minute window live and bounded through the shell scripts on
the Docker cluster and checks live = bounded and the scorer (`results/smoke-20261208a/`). CI (`.github/workflows/ci.yml`)
runs the Python tests on every push and the Java tests against a Kafka service container when the repository has a
`COURSE_ASSETS_URL` secret (the course package is not redistributed).

**Slides** for the presentation: `docs/presentation/seismic-pulse-trackC.pptx` (11 slides, speaker notes name the
run_ids).

**Live demo** (`scripts/demo.sh`, spec §8.2; rehearsals `results/demo-demo-prova2/` and, after the UC2 split on Linux,
`results/demo-demo-uc2split-2/` with the same rows): a dedicated topic receives six
minutes around the M7.1 (2019-07-06 03:17–03:23, 40 stations, `--speed 4`) from the course producer, a live job runs
UC1 + UC2 + UC4, and the terminal shows this run's triggers, candidate state changes and UC4 alerts as they arrive on
Kafka; when the producer ends the job stops with a savepoint and three Hive queries show the same rows from the Avro
tables. About four minutes in total. `--speed 4` fits six minutes of event time, including the M7.1 and its first
aftershocks, into ~1.5 minutes of a presentation; latencies are not measured in the demo (they need `--speed 1`, §5.4).
The script's header lists a pre-demo checklist (services up, no other job, jar built, waveforms cached, fresh run_id).
The screenshots are from the rehearsal `demo-prova2`, recorded before the script's status lines were translated to
English; the stream lines are the records themselves.

![demo stream](img/demo_stream.png)
*Figure 2. Live demo: triggers, candidate states and UC4 alerts as they arrive on Kafka (rehearsal demo-prova2)*

![demo: the same run queried in Hive after the stop](img/demo_hive.png)
*Figure 3. Live demo: the same run queried in Hive after the stop (demo-prova2)*

## 5. Use cases and their acceptance checks (spec §4)

Every use case runs the spec's reference method with the thresholds of `rules/v1.yaml` (`rule_version = v1`). Scores
come from the course scorer 1.0.0 (`course-assets-v1/scorer/scorer.py`), whose JSON output is stored next to each run.
The official results are on the full tier (40 stations, 14 days; experiment 1, §6.1), as the spec asks; each use case
was developed on the Dev tier first (5 stations, 2019-07-06, the M7.1 day), whose numbers are kept as the development
baseline. Hive outputs are kept as beeline text and rendered as terminal-style images from that text (`py/term_png.py`, `img/`).

**Course scorer on the full tier, 14 days** (2019-07-04 → 07-18, 40 stations; live run `f6-live14b-v1` and its bounded
twin `f6-bounded14-p2` score identically except where noted; `results/faz6-full-2026-12-05/exp1/scorer_*.json`):

| UC | metric | f6-live14b-v1 (= f6-bounded14-p2) |
|---|---|---|
| UC1 | precision / recall vs official P picks; trigger − pick median / p95 | 0.244 / 0.474; 120 / 1 470 ms |
| UC1 | station health rows / duplicates / too-late / gap seconds | 799 651 (bounded 799 731) / 14 / 0 / 587 739 |
| UC2 | candidates / DISCARDED share / matched rate / false candidates per day | 50 575 / 0.209 / 0.372 / 1 793 |
| UC2 | catalog recall (M ≥ 2.5 within 100 km) / time-to-match median, p95 | 0.815 / 359.8 s, 583.3 s (bounded 360.3 s, 584.3 s) |
| UC3 | forecast_m3_7d v1, live forecasts 2019-07-04 → 12-31 (catalog continues after the 14 days): n / Brier / base-rate Brier / skill | 101 360 / 0.0194 / 0.0290 / 0.331 |
| UC4 | eew_magnitude v1: predictions / MAE / hits / misses / false alarms | 50 561 / 0.941 / 29 / 78 / 155 |

The full tier is harder than the Dev-tier day: with 40 stations and ~30 000 TRIGGER_ON per day at precision 0.24, the
reference association (15 s, 150 km from the first station) builds many three-station candidates from noise triggers,
so the matched rate falls from 0.90 to 0.37. The scorer averages the UC4 error only over predictions whose candidate it
matches to a catalog event: 14 878 of the 50 561 over the 14 days, 32 of the 59 in 2018. The noise candidates are therefore
not in the MAE; it is 0.94 because 88 % of the matched events are below M 2.5, the smallest magnitude in the training data,
and the model overestimates them (mean error +1.03, against +0.09 from M 2.5 up); in 2018 it is 1 event of the 32 (`results/final-check-2026-12-26/denominators.txt`). The scorer's UC2
matching scans the whole 20-year catalog for every candidate, which took hours and exhausted memory for 50 k candidates;
these scores use `py/score_fast.py`, the course scorer itself with only that function replaced by an indexed version
that produces the same pairs (self-test on sampled blocks: identical; UC1 of the live run was scored with the unmodified
scorer, 470 s).

### 5.1 UC1 — Station triggers

**Method.** `keyBy(partition)` operator: per partition a clock driven by heartbeats (last heartbeat − L − 1 ms), a
reorder buffer per channel that releases chunks once the partition clock passes their end + L, duplicate detection on
(SEED id, start), too-late chunks to a side output (`late_chunks_avro`) and counted as gaps. Per station: the course's
`Dsp` filter and recursive STA/LTA (filter and STA/LTA state are a few doubles per station), TRIGGER_ON above 4.0,
TRIGGER_OFF below 1.5, reset + 30 s silent warm-up after a gap > 1 s, and minute `station_health` rows. Raw samples are
held only where the method needs them: chunks wait in the reorder buffer for at most L + 1 s, and an open UC4 candidate
keeps the 3 s P window of its stations. Duplicate detection remembers chunk starts for 600 s behind the last released
chunk (`dedup_horizon_s`); a copy arriving later than that is treated as too late, not as a duplicate.

**Ordering fixtures.** `OrderingFixturesTest`: the five course fixtures (in order, reversed, duplicated, jittered 5 s,
gapped 6 s) × L = 1 s and 5 s = **10 / 10 cases** give exactly the expected triggers, duplicates, late chunks and resets
(`course-assets-v1/fixtures/ordering_expected.json`), both in the pure logic and through the Flink operator on a MiniCluster.

**Against the official P picks** (course scorer; full tier `results/faz6-full-2026-12-05/exp1/scorer_*.json`, Dev-tier
baseline `results/faz2-dev-2026-12-04/dev-uc1-bounded-2/scorer.json`; live and bounded identical in both):

| run_id | TRIGGER_ON | picks | matched (±2 s, 1-to-1) | precision | recall | trigger − pick median / p95 |
|---|---|---|---|---|---|---|
| **f6-live14b-v1** (= f6-bounded14-p2), 40 stations, 14 days | 420 616 | 216 563 | 102 575 | **0.244** | **0.474** | 120 ms / 1 470 ms |
| dev-uc1-bounded-2 (Dev baseline), 5 stations, 07-06 | 5 727 | 5 972 | 2 295 | 0.401 | 0.384 | 100 ms / 1 639 ms |

Precision and recall are modest by construction of the reference method: picks exist only for catalogued events, the
day is full of overlapping M7.1 aftershocks, and while a trigger is open a new P arrival cannot create a new ON.
Station health on the full tier: 0 too-late chunks (canonical input), 587 739 gap seconds (real outages in the archive,
`gaps` in the course manifest) and 14 duplicates, all at CI.CLC on 07-15 20:07–20:08 — chunks the input delivers twice,
dropped and counted identically live and bounded (`exp1/README.md`); on the Dev day 0 / 0 / 0. The effect of jitter and L on
UC1 is experiment 2 (§6.2). The scorer's trigger − pick time is the detection delay on the event-time axis; the
processing latency of a trigger (chunk arrival → trigger emitted) is part of the UC4 budget in §5.4 (reorder L plus
heartbeat watermark, ≈ L + 0–1 s). Hive: `img/hive_uc1_full.png` (full tier, live Avro tables of the M7.1 hour run
f6-instep-m71-L1000: the run's `experiment_runs` row, trigger kinds, station health of the 40 stations, TRIGGER_ON per 5
minutes — the M7.1 at 03:19:53 doubles the rate; `infra/hive/uc1_window.hql`); the Dev-day view is in
`results/faz2-dev-2026-12-04/hive_queries.txt`.

![UC1 in Hive, full tier](img/hive_uc1_full.png)
*Figure 4. UC1 in Hive, full tier, M7.1 hour (f6-instep-m71-L1000)*

### 5.2 UC2 — Candidates and catalog matching

**Method.** Two single-key operators sharing one event-time engine (`Uc2Engine`): *association* sees only the triggers
and advances on their watermark; *matching* sees the closed candidates and the catalog publications and advances on the
minimum of both watermarks. In each, inputs wait until the watermark passes them and are processed in time order, so live
and bounded take every decision in the same order. (Until 6 December this was one operator on the minimum of both
inputs; splitting it changes no decision — `Uc2SplitTest`, `Uc2PipelineTest` (the two Flink operators on a MiniCluster
equal the single engine) and identical outputs of the old and new code on the Dev-tier
day, runs eq-old-2 / eq-new-2, `results/uc2-split-2026-12-06/` — but keeps the catalog out of the alert path, §5.4.)
Association: 15 s / 150 km of the first
station (the 15 s window is measured from the candidate's first trigger, our reading of "within 15 s"); PRELIMINARY at the 3rd station, CONFIRMED at the 4th, DISCARDED if it never reaches 4. A group becomes a candidate at its 3rd station (the spec's life cycle starts at PRELIMINARY): the groups that stay at one or two stations (28 269 in the 14 days, next to 50 575 candidates) write no row and are not in the DISCARDED share, which would be 0.49 instead of 0.209 with them (`results/final-check-2026-12-26/denominators.txt`); `candidate_id` = hash of
first trigger time and first station. Matching: the scorer's rule (0–30 s after origin, ≤ 150 km, score
|Δt|/30 + d/150, greedy one-to-one with the stated ties); on each publication or revision the ±60 s neighbourhood is
re-matched and replaced matches are retracted (REVISED). UNMATCHED after 24 h of event time; a late catalog entry turns
it MATCHED. Two choices beyond the spec: the re-matching is local (±60 s around the change; a chain of re-assignments
reaching further is not followed — on the full tier 99.6 % of our group matches equal the scorer's global matching), and
a REVISED row is written 600 s after the change (`revision_debounce_s`), so that a burst of catalog revisions produces one
REVISED row instead of several, which the scorer's final-state rule cannot order.

**Scorer** (full tier `results/faz6-full-2026-12-05/exp1/`, Dev baseline `results/faz3-dev-2026-12-04/`):

| run_id | candidates | DISCARDED share | matched rate | false candidates / day | time-to-match median / p95 |
|---|---|---|---|---|---|
| **f6-live14b-v1**, 40 stations, 14 days | 50 575 | 0.209 | **0.372** | **1 793** | 359.8 s / 583.3 s |
| f6-bounded14-p2 | 50 575 | 0.209 | 0.372 | 1 793 | 360.3 s / 584.3 s |
| dev-uc2-live-2 (Dev baseline), 5 stations, 07-06 | 1 021 | 0.293 | 0.902 | 71 | 370 s / 575 s |
| dev-uc2-bounded-2 (Dev baseline) | 1 021 | 0.293 | 0.902 | 71 | 374 s / 584 s |

On the full tier the reference association turns noise-trigger coincidences among 40 stations into many candidates
(§5 above); catalog recall (M ≥ 2.5 within 100 km) is 0.815. The live/bounded differences in time-to-match are the
unfinished tail (§6.1).

**Examples in Hive, full tier** (`infra/hive/uc2_acceptance.hql` on f6-live14b-v1 / f6-bounded14-p2,
`results/faz6-full-2026-12-05/acceptance/`, `img/hive_uc2.png`):

- *REVISED:* candidate `002a13753cf00ef3` — PENDING_VALIDATION 07-07 00:02:59 → MATCHED to event `37432804` (version 1)
  at 00:05:08 → `38469447` is published at 00:11:24 and scores better, REVISED row written 600 s later at 00:21:24 →
  `37432804` version 2 is published at 16:15:46 and takes the match back, REVISED row at 16:25:46.
- *Late UNMATCHED → MATCHED:* candidate `00380368f50805ca` (first trigger 07-07 05:29:54.9) becomes UNMATCHED after 24 h
  (07-08 05:29:54); its catalog event `38472199` is published on 07-10 02:49:57 and the candidate turns MATCHED.
- *Busiest aftershock hour:* 07-06 05:00–06:00 UTC, 240 candidates, 119 matched; the final states of live and bounded
  are identical (0 differences, up to the live horizon) and no catalog event is matched twice (one-to-one).

The full-tier 14-day comparison of every candidate state row is in §6.1.

![UC2 acceptance in Hive](img/hive_uc2.png)
*Figure 5. UC2 acceptance in Hive: REVISED, late UNMATCHED → MATCHED and the busiest hour (f6-live14b-v1, f6-bounded14-p2)*

### 5.3 UC3 — Regional profiles and forecasting

**Method.** Catalog-only, single-key operator: per cell a latest-version map `event_id → version` (a revision replaces
its entry, possibly in another cell); at every 6-hour slot tick, for all 140 cells, the eight reference features from
versions with `available_at ≤ t`, counted by origin time; the reference logistic model `forecast_m3_7d` v1 and the
base rate 1 − exp(−7λ) stored beside it; forecasts are never rewritten; labels decided at t + 14 d (PENDING_LABEL before);
slots before 2019-07-04 are `is_warmup`. Static inputs (`features/f1/cell_rates.csv`): λ and the weekly average from
2000–2017, mapped fault length per cell.

**Training rows start in 2001.** Within the spec's 2000–2017 window the catalog is read from 2000-01-01, but the slots of
2000 only build state (`hours_since_m3` looks back up to a year), so v1 and v2 are fitted on the slots of 2001–2017
(3 477 040 rows for v1). Fitted with the slots of 2000 as well, v1's Brier skill would be 0.288 instead of 0.287 in 2018 and 0.285 instead of
0.281 in 2019 (`results/final-check-2026-12-26/uc3_train_from_2000.txt`).

| Acceptance check | Result |
|---|---|
| Revision fixtures (M2.9 → M3.1; an event moving between cells; a re-publication) | `Uc3EngineTest`: the 9 checks of `catalog_fixtures_expected.json` pass |
| n_30d of three cells at the first live slot (2019-07-04 00:00) = an independent Hive query on the course catalog CSV (f6-live14b-v1) | 34.0_-117.0: 7 = 7; 35.5_-118.0: 3 = 3; 35.5_-117.5: 2 = 2 (`img/hive_uc3_n30d.png`) |
| Brier and Brier skill, 2018 and 2019, mature labels (scorer) | below |
| 10-bin calibration plot, 2019 | `results/fixes-2026-12-05/uc3_calibration_2019.png` |
| Ridgecrest cell 4–17 July 2019, M6.4 and M7.1 marked | `results/fixes-2026-12-05/uc3_ridgecrest_cell.png` + paragraph below |

| run_id | period | n (cell-slots) | Brier | base-rate Brier | Brier skill (v1) |
|---|---|---|---|---|---|
| uc3-score-v1c | 2018 (validation year) | 204 400 | 0.01126 | 0.01579 | **0.287** |
| uc3-score-v1c | 2019 (test year) | 204 400 | 0.01656 | 0.02304 | **0.281** |
| uc3-live-3 (official live run, warm-up from 2019-06-04) | 2019-07-04 → 12-31 | 101 360 | 0.01943 | 0.02904 | 0.331 |
| uc3-bounded-w18 (variant: catalog state from 2018-07-04) | 2019-07-04 → 12-31 | 101 360 | 0.01935 | 0.02904 | 0.3335 |

Every row counts only mature labels (decided at t + 14 d, before the end of the catalog); the scorer reports
`pending_label` = 0 for all four, and a forecast whose label is still PENDING_LABEL is never counted as 0. Warm-up
slots (before 2019-07-04) are excluded. The `w18` variant measures the train/serve skew of the spec's 30-day warm-up:
with only 30 days of state, `hours_since_m3` sits at its cap in cells that had an M ≥ 3 earlier in the year, which
training saw; a year of state raises the skill by 0.0025.

The same Brier comes out of three independent computations to 12 decimals: the Python training report, the course
scorer (final catalog) and Flink's own delayed-label join (`evaluation_avro`, labels at t + 14 d). Live = bounded
(`uc3-bounded-3/reconcile.json`): region profiles, predictions, labels and evaluation identical.

**Calibration (2019, v1, all 204 400 cell-slots, uc3-score-v1c).** 97 % of the slots have a forecast below 0.1, and there the
model is well calibrated (mean forecast 0.011, observed 0.013). Between 0.1 and 0.4 it is under-confident: mean forecasts of
0.14, 0.24 and 0.34 verify at 0.18, 0.39 and 0.59. From 0.4 to 0.9 the bins follow the diagonal more closely but hold only 31–79
slots each, so they say little. The top bin is over-confident: 383 slots with a mean forecast of 0.99 verify at 0.90. In 2018, a
year without a large sequence, the error between 0.1 and 0.4 has the opposite sign (0.14, 0.23 and 0.34 verify at 0.09, 0.06 and
0.06), so one fixed recalibration curve would not correct both years (`results/fixes-2026-12-05/uc3-score-v1c/scorer.json`).

**What the model saw in the Ridgecrest cell.** Before the M6.4 (slot 2019-07-04 12:00) the cell had one event in 7 days,
three in 30 and no M ≥ 3 since the live state began on 2019-06-04 (hours_since_m3 at its cap of 8 760 h, which with
30 days of warm-up means "none in the last 30 days", not "none in a year"): forecast 0.011, below the base rate 0.050 — no
precursor, as expected. Between the M6.4 and the M7.1 n_7d rose from 54 to 1 149 and the forecast to 0.95–1.0;
max_mag_7d was only 4.61 and 4.87 in the first two slots (07-04 18:00, 07-05 00:00) because the M6.4's first catalog
version (available 17:42, M6.59) placed it at −117.452°, in the neighbouring cell 35.5_-117.5; its revision (available
07-05 03:18, M6.4, −117.504°) moved it into the Ridgecrest cell, so max_mag_7d is 6.4 from the 07-05 06:00 slot — the
"event moving between cells" revision rule at work on real data. The forecast: "an M ≥ 3 within 7 days" was right (the M7.1 and thousands of aftershocks followed), but the forecast says
nothing about size. Weakness of the reference model: from 07-09, when n_7d passed 5 000, the forecast dropped (≈ 0 from 18:00 to 07-13)
towards 0 because the raw `rate_ratio_7d` (≈ 2 700, far outside training) has a negative coefficient; v2 (log
features, experiment 3) removes this.

![UC3 n_30d check in Hive](img/hive_uc3_n30d.png)
*Figure 6. UC3: n_30d of three cells against an independent Hive query (f6-live14b-v1)*

![UC3 calibration 2019 (uc3-score-v1c)](../../results/fixes-2026-12-05/uc3_calibration_2019.png)
*Figure 7. UC3 calibration in 10 bins, 2019, model v1 (uc3-score-v1c)*

![Ridgecrest cell 4–17 July 2019 (uc3-live-3)](../../results/fixes-2026-12-05/uc3_ridgecrest_cell.png)
*Figure 8. UC3 forecasts of the Ridgecrest cell, 4–17 July 2019, with the M6.4 and M7.1 marked (uc3-live-3)*

### 5.4 UC4 — Experimental early magnitude and alert latency

**Method.** UC1 opens a 3 s P window at each trigger, fills it from the following chunks and computes Pd and τc with the
course `Dsp.pdTauc`. UC2 hands the first three stations of each PRELIMINARY candidate to UC4, which averages log10 Pd and
τc and adds mean log10(1 + d) from the first station to stations 2 and 3. The reference linear model
`eew_magnitude` v1 (trained on the course training windows replayed through the same UC1 + UC2 code as a bounded run;
train 2010–2017, validate 2018 as the spec fixes; picks only confirm the P wave ±1 s) gives
**M̂ = 4.914 + 0.581·mean_log_pd + 0.0717·mean_tauc + 0.940·mean_log_dist**, alert if M̂ ≥ 4.0. Excluded training events by
magnitude and reason, and P-pick mismatches by station (`results/fixes-2026-12-05/uc4_train_v1_register.json`; 491
training events, 427 training rows):

| magnitude bin | events without a training row | P not confirmed ±1 s | no PRELIMINARY candidate | INCOMPLETE (P window not filled in 60 s) | P not confirmed and INCOMPLETE |
|---|---|---|---|---|---|
| 2.5–3.0 | 45 / 321 | 27 | 11 | 1 | 6 |
| 3.0–3.5 | 11 / 117 | 5 | 2 | 2 | 2 |
| 3.5–4.0 | 6 / 40 | 2 | 1 | 2 | 1 |
| ≥ 4.0 | 2 / 13 | 1 | 0 | 0 | 1 |

P-pick mismatches by station (152 station-event mismatches at 32 stations; 123 events excluded for this reason), largest: LMR2 14, WOR 12, ISA 11, SLA 10, TEH 9, SPG2 8,
CCC 8. In live runs a PRELIMINARY candidate whose third P window is not complete within 60 s ends INCOMPLETE and one with
Pd ≤ 0 or undefined τc ends INVALID; neither produces a prediction (full tier: 50 561 predictions for 50 575
PRELIMINARY candidates).

| Acceptance check | run_id | Result |
|---|---|---|
| MAE 2018 (scorer, training topic 2018 replayed + catalog history) | uc4-eval-2018 | **0.253** (over the 32 of 59 predictions matched to a catalog event) |
| MAE 2019 live window (14 days) | f6-live14b-v1 (= f6-bounded14-p2) | **0.941** (over the 14 878 of 50 561 predictions matched to a catalog event) |
| … in the M6.4 / M7.1 hours | f6-lat-m64-L1000 / f6-lat-m71-L1000 | 0.73 / 0.64 |
| Hits / misses / false alarms vs catalog M ≥ 4 within 100 km | f6-live14b-v1 (14 days) | 29 / 78 / 155 |
| … in the M6.4 / M7.1 hours | f6-lat-m64-L1000 / f6-lat-m71-L1000 | 1 / 4 / 12 and 14 / 26 / 47 |
| Scoring latency (emitted − ready) p50 / p95, M7.1 / M6.4 window | f6-lat-m71-L1000 / f6-lat-m64-L1000 | 102 / 122 ms; 97 / 116 ms |
| End-to-end latency (emitted − 3rd chunk arrival) p50 / p95, M7.1 window, L = 1 s / 5 s | f6-lat-m71-L1000 / -L5000 | 1 162 / 2 137 ms; 5 159 / 6 143 ms |
| … M6.4 window, L = 1 s / 5 s | f6-lat-m64-L1000 / -L5000 | 1 163 / 2 165 ms; 5 173 / 6 126 ms |

Latencies are only meaningful at `--speed 1`, in the two real-speed windows the spec fixes (§2.3): 2019-07-04
17:00–18:00 (M6.4) and 2019-07-06 02:45–03:45 (M7.1). All four window runs (M6.4 and M7.1 × L = 1 s and 5 s) are in
`results/faz6-full-2026-12-05/latency/` with their scorer JSON; they ran at the same time on one laptop (≈ 64 min, from
the `experiment_runs` start and end times), so the latencies include that resource sharing.

**Catalog in step with the waveforms (spec §3.2).** The runs above read a catalog topic written in advance (2000 →
2020-01-15 at `--speed max`), whose watermark is always ahead. Replayed in step instead (same `--wall-zero`, one catalog
heartbeat per event-minute), the original single UC2 operator — advancing on the minimum of the trigger and catalog
watermarks — held PRELIMINARY, and with it the UC4 alert, until the next catalog heartbeat. UC2 is therefore split
(§5.2): association advances on the trigger watermark alone, only matching waits for the catalog. Measured in the same
hour with the catalog in step (`results/latency-instep-2026-12-06/`, `scripts/latency_instep.sh`; three runs at the same
time on a 4-core cloud VM, L = 1 s):

| run (M7.1 hour unless noted) | code | catalog | UC1 P / R, candidates, MAE, hits / misses / FA | scoring ms p50 / p95 | end-to-end ms p50 / p95 |
|---|---|---|---|---|---|
| f6-lat-m71-L1000 | one UC2 operator | written in advance | 0.228 / 0.330, 179, 0.64, 14 / 26 / 47 | 102 / 122 | 1 162 / 2 137 |
| f6-instep-m71-L1000 | split UC2 | in step | identical | 87 / 108 | 1 142 / 2 116 |
| f6-instep-m71-L1000-old | one UC2 operator | in step | 174 candidates, FA 46 (tail, below) | **2 402 / 25 003** (max 44 447) | **4 006 / 26 057** |
| f6-instep-m64-L1000 (M6.4 hour) | split UC2 | in step | identical to f6-lat-m64-L1000 | 67 / 107 | 1 142 / 2 086 |

With the split, every decision metric of the course scorer equals the run with the catalog ahead, lead times agree to
≤ 0.1 s (M7.1 Barstow 23.57 s, M6.4 15.59 s) and the budget below is unchanged (origin → alert 8.11 s and 13.21 s).
The old operator with the in-step catalog delayed alerts by up to 44 s (p95 25 s); its M7.1 alert happened not to wait
(the 03:20:00 catalog heartbeat arrived while the P window was still filling), others did (candidate
`b67ad21720cb9b0a`, M̂ 5.47: 22.8 s instead of 15.0 s after its first trigger), and the last ~30 s of the hour were never
decided because no further catalog heartbeat came (14 candidate rows and 5 predictions, 03:44:27–03:44:53, present only
in the split run; all other rows of all tables are identical between the two codes). Output topics equal HDFS in all
three runs (e.g. seis.predictions 179 / 107 / 174).

**Lead time per city** (s; S at 3.5 km/s from the catalog hypocentre; L = 1 s). The alert's wall-clock time is mapped
onto the event axis with the run's logged replay offset (`experiment_runs.replay_offset_ms`, from the producer's
`--wall-zero`): alert event time = `emitted_wall_ms − replay_offset_ms`; lead time = S arrival − alert event time. This
is the only place where wall and event times are combined (spec §3.2).

| event | Ridgecrest | Trona | Barstow | Bakersfield | Lancaster | San Bernardino | Los Angeles | Las Vegas |
|---|---|---|---|---|---|---|---|---|
| M6.4 (f6-lat-m64-L1000) | **−7.25** | **−8.24** | 15.68 | 27.54 | 23.49 | 38.00 | 42.90 | 49.53 |
| M7.1 (f6-lat-m71-L1000) | **−2.66** | **−1.92** | 23.49 | 30.67 | 29.19 | 45.26 | 48.95 | 56.34 |

**Blind zone:** Ridgecrest and Trona (15–25 km from the epicentre) are reached by the S wave before the alert in both
events; with the alert 8–13 s after origin the blind-zone radius is ≈ 30–45 km. With L = 5 s every lead time is 4.0–4.1 s
shorter (M6.4 4.11 s, M7.1 3.99 s).

**Latency budget** (`py/latency_budget.py`, event-time axis, the M ≥ 6 alert of each window):

| item (s) | M6.4, L 1 s | M6.4, L 5 s | M7.1, L 1 s | M7.1, L 5 s |
|---|---|---|---|---|
| origin → first trigger of the matched candidate (P travel + association, see below) | 6.70 | 6.70 | 1.04 | 1.04 |
| P walk-out: first → third station trigger | 0.41 | 0.41 | 2.45 | 2.45 |
| 3 s P window | 3.00 | 3.00 | 3.00 | 3.00 |
| chunking: window end → arrival of the chunk that closes it (≤ 2 s chunks + producer/Kafka) | 0.92 | 0.92 | 0.50 | 0.50 |
| waiting: arrival → features ready (reorder L + heartbeat watermark + UC2 agenda, slack 0) | 2.02 | 6.11 | 1.10 | 5.11 |
| scoring: ready → emitted | 0.08 | 0.09 | 0.10 | 0.09 |
| **origin → alert** | **13.12** | **17.23** | **8.19** | **12.18** |

The M6.4's 6.70 s is not all physics (`results/faz6-full-2026-12-05/latency/hive_m64_first_trigger.txt`): the
nearest station CI.CLC triggered at 17:33:52.128, the same millisecond as the analyst P pick (origin + 3.13 s), and six
more stations followed within 2.3 s. But these triggers fell into the 15 s association window of a candidate that four
unrelated triggers (ISA, DAW, WBM, POR) had opened 9.5 s *before* the origin; that candidate cannot match the M6.4
(first trigger before origin; M̂ 2.77, no alert). Only after its window closed did the next trigger (MPM, origin +
6.70 s) open the candidate that matched. So 3.57 s of the M6.4 budget are lost to the reference association rule in
foreshock/aftershock activity — a concrete case for a location-consistent association. For the M7.1 the nearest station
(9.5 km) triggered 1.04 s after the catalog origin, within the uncertainty of origin time and wave speed.

**Underestimation of large earthquakes: yes.** M̂ was 4.32 for the M6.4 and 4.72 for the M7.1 (both alerted, both about
2–2.4 units low). Three seconds of P wave see only the start of a rupture that lasts tens of seconds, so Pd and τc
saturate, and the linear model pulls towards the middle of its training data (only 10 training rows with M ≥ 4): in the
M7.1 hour the bias by catalog magnitude was +1.26 for M < 3, +0.54 for 3 ≤ M < 4, −0.11 for 4 ≤ M < 5 and −1.60 for
M ≥ 5 (full tier, f6-instep-m71-L1000, `img/hive_uc4_full.png`, `infra/hive/uc4_acceptance.hql`; labels are the
catalog version UC2 matched at the time, e.g. 7.12 for the M7.1); on the Dev-tier day +0.54 for M < 3 and −0.45 for
4 ≤ M < 5 (dev-uc4b-bounded, `results/faz5-dev-2026-12-04/hive_uc4_acceptance.txt`). Of the 47 false alarms in the M7.1 window, 23 are candidates matched to M3.2–4.0 aftershocks and 24 are
candidates that match no catalog event (16 DISCARDED, 8 still PENDING_VALIDATION) in the overlapping aftershock wave
trains; in the M6.4 hour 7 of 12 are matched to M2.4–3.8 events (`py/uc4_alarm_breakdown.py`, which repeats the
scorer's decision and splits it by reason; `results/faz6-full-2026-12-05/latency/alarm_breakdown_*.json`). Over the
14 days (f6-live14b-v1) there are 155 false alarms, about 11 per day.

![UC4 acceptance in Hive, full tier, M7.1 hour](img/hive_uc4_full.png)
*Figure 9. UC4 acceptance in Hive, full tier, M7.1 hour (f6-instep-m71-L1000)*

### 5.5 The shared ML platform (spec §4.5)

One JSON model format (`models/<name>/<version>.json`: model_name, model_version, type, feature_version, features,
coefficients) and one scoring function, implemented twice with a shared test vector (Java `ml/Model` and Python
`py/ml_platform.py`); both reproduce, to 1e-12, 36 predictions that Flink wrote in real runs for all three model
versions (`tests/vectors/model_scores.json`, `ModelVectorsTest`, `tests/py/test_ml_platform.py`); the job loads the requested versions and records their SHA-256 in `experiment_runs`.
Shared tables with a `model_name` column: `training_sets`, `model_registry` (written by the Python training jobs, which
also write their own `experiment_runs` row with `run_kind = train`: train-eew_magnitude-v1 on the feature run
uc4-train-features-4, train-forecast_m3_7d-v1 and train-forecast_m3_7d-v2 on uc3-features-2), `predictions_avro`, `labels_avro`,
`evaluation_avro`; one delayed-label join in Flink evaluates a prediction when its label arrives (UC3 at t + 14 d, UC4 when
UC2 matches the candidate) and again, as a new row, when a catalog revision changes the label (new `label_version`;
`DelayedLabelJoinTest`); if the candidate loses its partner the new version is `RETRACTED` (`label_status`; since
commit `2d75ac1`, after the runs in this report: on the full-tier 6 July day (the M7.1 day) 7 of 2 162 labelled UC4 predictions,
every contract table unchanged, `results/retraction-2026-12-08/`). In f6-instep-m71-L1000, 76 UC4 predictions were evaluated and 8 of them again after a revision,
e.g. `b83b467db7f0503c` (M̂ 4.58): label 4.46 → 4.56, absolute error 0.122 → 0.022
(`results/latency-instep-2026-12-06/evaluation_label_versions.txt`, `py/label_versions.py`). The registry holds three model versions (two models),
each with its training run, feature run, row count, commit and SHA-256 (`img/ml_registry.png`, read from the Parquet
files `scripts/publish_ml.sh` publishes to `/seismic/bounded/model_registry/`; the Hive query of the registry,
`results/fixes-2026-12-05/hive_ml_registry.txt`, was taken before v2 existed and shows the two v1 rows; the v2 training
row is in the full `experiment_runs` dump, `results/faz6-full-2026-12-05/experiment_runs_all.txt`).

![model registry](img/ml_registry.png)
*Figure 10. Model registry: three model versions with training run, commit and SHA-256*

## 6. Experiments (spec §5)

All runs below are on the full tier (40 stations) unless stated. Evidence directories are under
`results/faz6-full-2026-12-05/`; every table names its `run_id`, and every run has its `experiment_runs` row.

### 6.1 Experiment 1 — Reconciliation (Kappa)

The canonical input (no jitter) — 14 days, 2019-07-04 → 07-18, 40 stations, 59 301 449 messages — was replayed once
into `seis.waveform.chunks` and read live (`f6-live14b-v1`, `--speed max`, UC1–UC4, forecast_m3_7d v1, eew_magnitude
v1, rules v1, stopped with a savepoint 120 s after its lag reached 0), then bounded with the same arguments
(`f6-bounded14-p2`, 217 s). The Flink code, rules and models are identical in both runs (commits `f1cc45d` and
`8ebf376` differ only in scripts and documents). The comparison runs in Hive (`infra/hive/exp1_reconcile.hql`;
`exp1/hive_exp1_reconcile.txt`, `.png`), because loading 14 days of export into Python did not fit the machine's memory.
Keys are deterministic and exclude wall-clock fields; the live horizon is the largest event time live reached in each
table.

| table (key → compared values) | live | bounded | identical | value differs | only live | only bounded, all after the live horizon |
|---|---|---|---|---|---|---|
| triggers (seed, kind, time → peak ratio) | 841 176 | 841 176 | 841 176 | 0 | 0 | 0 |
| station health rows (seed, minute → 5 counters) | 799 651 | 799 731 | 799 651 | 0 | 0 | 80 |
| candidate state rows (id, state, time → match, version, stations) | 180 821 | 182 908 | 180 821 | 0 | 0 | 2 087 |
| final candidate states up to the horizon (id → state, catalog event) | 50 575 | 50 575 | 50 575 | 0 | 0 | 0 |
| … of which matches | 14 846 | 14 846 | | | | |
| UC4 features (candidate → status, Pd, τc, distance) | 50 575 | 50 575 | 50 575 | 0 | 0 | 0 |
| slot features (cell, slot → 8 features, warm-up flag) | 126 000 | 126 000 | 126 000 | 0 | 0 | 0 |
| forecasts (cell, slot → p, base rate) | 126 000 | 126 000 | 126 000 | 0 | 0 | 0 |
| UC4 predictions (candidate → M̂, alert) | 50 561 | 50 561 | 50 561 | 0 | 0 | 0 |
| UC3 labels / UC4 labels (entity, version → label) | 118 160 / 31 097 | 118 160 / 31 969 | 118 160 / 31 097 | 0 | 0 | 0 / 872 |

**Every difference falls into one class — the unfinished tail.** When the live job was stopped its clocks had not yet
reached decisions that the bounded run takes at the end of its input (watermark = +∞): the last two station-health
minutes of the 40 stations (80 rows), the 24-hour UNMATCHED decision for the candidates of the last day (2 034 rows), 53
MATCHED/REVISED rows from catalog versions published after the horizon, and the 872 UC4 labels that follow from them.
Nothing differs in value, nothing exists only live, and nothing is missing before the horizon: **0 unexplained
differences.** The 14 846 matches count candidates that hold a catalog event in their final state. The same live run ends with 13 461 MATCHED
and 1 422 REVISED candidates, 14 883 in all (`exp3_v2/hive_exp3_states.txt`); the other 37 are REVISED rows without an event, candidates that lost their
partner to another candidate or to a revision and found no new one. One detail: 229 (station, minute) keys carry two health rows in *both* runs — when a long outage ends,
the part of the gap learned after the minute's row was written arrives as an additional row for that minute (rows are
additive; `HealthGapTest`, the scorer sums them), so health is compared as a multiset of rows.

**The course scorer agrees** (§5, `exp1/scorer_*.json`): every UC1–UC4 metric is identical for the two runs except
those touched by the tail — station-health rows (+80), the share of group matches agreeing with the official matching
(0.9959 live, 0.9985 bounded) and time-to-match (359.8 vs 360.3 s median). Without the horizon, the final state differs
for 2 062 candidates, all after the live horizon (`exp1/hive_exp1_extra.txt`: 2 012 PENDING_VALIDATION → UNMATCHED,
27 PENDING_VALIDATION → MATCHED, 14 UNMATCHED → MATCHED, 8 MATCHED → REVISED, 1 UNMATCHED → REVISED). Rows equal distinct
keys in every table of both runs, so the comparison on distinct keys hides no duplicates. The canonical topic holds
exactly the 59 301 449 messages of the successful producer run (sum of the 12 partition end offsets; an earlier attempt
crashed on the producer's heap tie, `exp1/canonical_topic_offsets.txt`).

![Experiment 1 in Hive](../../results/faz6-full-2026-12-05/exp1/hive_exp1_reconcile.png)
*Figure 11. Experiment 1 in Hive: f6-live14b-v1 against f6-bounded14-p2*

### 6.2 Experiment 2 — Late-data sensitivity

One day (2019-07-06, the M7.1 day), each jitter value produced once into its own topic (`seis.exp2.j0.chunks`,
`seis.exp2.j5.chunks`, course producer with `--jitter J --seed 0`), then bounded runs of UC1 + UC2 with L = 1 s and 5 s
(`scripts/exp2_late.sh`, counts by `infra/hive/exp2_counts.hql`; `exp2/hive_exp2.txt`, `exp2/hive_exp2.png`).
The runs are bounded on purpose: the jitter lives in the topic (the producer's send order), a bounded read replays that
order exactly, and UC1 decides "too late" on its partition's own clock, which depends only on the offset order — so a
live read of the same topic gives the same decisions (the spike's jittered pair `spike-live-j5` / `spike-bounded-j5`
was identical, 4 135 too-late chunks in both), and every cell of the table can be reproduced by rerunning one command.

| run_id | jitter | L | chunks accepted | too-late chunks | TRIGGER_ON | candidates | MATCHED | REVISED | DISCARDED |
|---|---|---|---|---|---|---|---|---|---|
| exp2-j0-L1000 | 0 | 1 s | 3 197 778 | 0 | 42 431 | 4 611 | 1 724 | 443 | 764 |
| exp2-j0-L5000 | 0 | 5 s | 3 197 778 | 0 | 42 431 | 4 611 | 1 724 | 443 | 764 |
| exp2-j5-L1000 | 5 s | 1 s | 2 191 177 | **1 006 601 (31.5 %)** | **1 578** | **23** | 1 | 0 | 22 |
| exp2-j5-L5000 | 5 s | 5 s | 3 197 778 | 0 | 42 431 | 4 611 | 1 724 | 443 | 764 |

MATCHED and REVISED are final states: a REVISED candidate was matched and then changed by a later catalog version, so the
scorer's matched rate below counts candidates from both columns. Duplicates were 0 in every run. Mean reorder delay per chunk: 0 ms (jitter 0), 1 381 ms (j5-L1), 1 999 ms (j5-L5).

Course scorer on the same day (2019-07-06, `--uc 1,2`; `results/denetim4-2026-12-06/exp2_scorer/`):

| run_id | UC1 precision | UC1 recall | UC2 matched rate | false candidates / day | catalog recall | group agreement |
|---|---|---|---|---|---|---|
| exp2-j0-L1000 | 0.252 | 0.425 | 0.561 | 1 687 | 0.728 | 0.9986 |
| exp2-j0-L5000 | 0.252 | 0.425 | 0.561 | 1 687 | 0.728 | 0.9977 |
| exp2-j5-L1000 | 0.172 | **0.060** | 1.0 (1 of 1 not discarded) | 0 | **0.001** | 1.0 |
| exp2-j5-L5000 | 0.252 | 0.425 | 0.561 | 1 687 | 0.728 | 0.9986 |

exp2-j5-L1000-s0 scores exactly like exp2-j5-L1000. j0-L5000's candidate rows equal j0-L1000's key by key
(17 399 rows, 0 differences in either direction); its group agreement and p95 time-to-match (583.5 vs 583.8 s) differ
because the scorer keeps the first row it reads among rows of equal (state rank, catalog_version), and 7 of the 4 611
candidates have more than one such row — the pick then depends on file order, not on the run.

- **L ≥ jitter hides the jitter completely.** j5-L5000 equals j0 key by key (trigger keys with peak ratio and
  candidate state rows with their catalog event, in both directions: 0 differences; `infra/hive/exp2_keys.hql`,
  `exp2/hive_exp2_keys.txt`). The price is latency: every chunk waits in the reorder buffer, and every UC4
  alert leaves L later (§5.4: L 5 s shortens every city's warning by 4.0–4.1 s).
- **L < jitter collapses the reference detector.** A third of the chunks arrive after their partition clock passed
  end + L; they go to the side output and count as gaps. The spec's rule "after a gap longer than 1 s, reset and stay
  silent for a 30 s warm-up" then keeps most stations in warm-up most of the time: TRIGGER_ON drops by 96 % and
  candidates from 4 611 to 23. Nothing fails loudly; only `station_health.chunks_too_late` and `gap_seconds` show it.
- **UC2 agenda slack.** With jitter > L a trigger *can* reach UC2 behind its watermark, so the experiment 2 runs pass
  an explicit slack of 10 s (all five, jitter 0 included; for other runs `infra/run-job.sh` adds jitter + 2 s
  automatically when the replay jitter exceeds L). A control run with slack 0
  (`exp2-j5-L1000-s0`) had 0 late UC2 inputs (`experiment_runs.args.result.uc2_late_items`) and identical candidate
  rows, so on this day the risk did not materialise; on the canonical input the slack is 0 by proof
  (`docs/report_notes.md`).
- **Choice:** if the jitter bound of a live feed is known, L must be at least that bound: too small an L loses
  detections silently, too large an L only costs latency, linearly.

![Experiment 2 in Hive](../../results/faz6-full-2026-12-05/exp2/hive_exp2.png)
*Figure 12. Experiment 2 in Hive: jitter and L (exp2-j0-L1000 to exp2-j5-L5000)*

### 6.3 Experiment 3 — Reprocessing with v2

Two live jobs read the canonical topics from the earliest offset **at the same time, as separate consumer groups**
(`seismic-<run_id>`), writing to the same Hive tables under their `rule_version` / `model_version` partitions
(`scripts/exp3_v2.sh start|compare`; `exp3_v2/hive_exp3.txt`, `exp3_v2/hive_exp3.png`). v2 started 18 s after v1, both from offset 0 while the producer
was still writing, so v2 runs beside v1 rather than catching up on history v1 had already processed; re-processing the
retained log after the fact is what the bounded runs of experiment 1 do. The course scorer covers v1 (§5); v2 is compared
in Hive (the 14-day export subset for scoring it was stopped when the machine ran short of memory; a one-day repetition
scored by the course scorer follows below):

| run_id | rules | forecast_m3_7d | eew_magnitude |
|---|---|---|---|
| f6-live14b-v1 | `rules/v1.yaml` (UC1 on 4.0) | v1 | v1 |
| f6-live14b-v2 | `rules/v2.yaml` (UC1 on **3.5**) | **v2** | v1 |

**Model v2** (`py/uc3_train.py --log1p --purge-days 7 --output-fields lift`, training run `train-forecast_m3_7d-v2`):
`log1p` on the seven count/ratio features (v1's linear terms saturated to probability 1 during the aftershock
sequence), a 7-day purge between training and validation, and one **new defaulted output field**
`lift = prediction / baseline` (null when the base rate is 0).

**Schema evolution.** The `predictions_avro` table switches its reader schema with
`ALTER TABLE … SET TBLPROPERTIES ('avro.schema.url' = '…/predictions_avro.v2.avsc')`; no file is rewritten. Old v1
files lack the field and Avro schema resolution fills in the reader's default (null):

| model | version | run_id | rows | lift not null | mean lift |
|---|---|---|---|---|---|
| eew_magnitude | v1 | f6-live14b-v1 | 50 561 | 0 | NULL |
| eew_magnitude | v1 | f6-live14b-v2 | 58 040 | 0 | NULL |
| forecast_m3_7d | v1 | f6-live14b-v1 | 126 000 | 0 | NULL |
| forecast_m3_7d | v2 | f6-live14b-v2 | 126 000 | 93 600 | 1.56 |

(32 400 = 36 cells × 900 slots have a zero base rate.) The Parquet twin gets `ADD COLUMNS (lift DOUBLE)` (Parquet
matches columns by name). `PredictionSchemaEvolutionTest` checks both directions in Java (v1 file read with the v2
schema → null; v2 file read with the v1 schema → field ignored).

**Rule v2** raises TRIGGER_ON from 420 616 to 478 679 (+13.8 %); final candidate states (`hive_exp3_states.txt`):
MATCHED 13 461 → 14 249 (+788), UNMATCHED 23 061 → 28 244 (+5 183), DISCARDED 10 592 → 11 604. The lower threshold buys
a few more matches at the price of many more unmatched candidates.

**Model v2, same slots** (2019-07-04 → 12-31, warm-up excluded, mature labels, n = 101 360):
Brier 0.01943 → 0.01712, **skill 0.331 → 0.411** (base-rate Brier 0.02904 in both). On the aftershock days 07-06 … 07-10
the highest cell forecast drops from 1.0 (v1, saturated) to 0.94–0.96 (v2).

**Switch and roll-back.** Consumers switch by selecting the `model_version='v2'` / `rule_version='v2'` partitions;
both versions stay side by side and both runs record the rule and model SHA-256 in `experiment_runs`. Roll-back: stop
the v2 job and point the queries back at v1; the reader schema can go back to v1 (`UNSET TBLPROPERTIES
('avro.schema.url')`), and v2 files stay readable through it because the extra field is ignored. Nothing is rewritten.

**Late v2: catch-up, one-day scale** (exp3cu-v1 / exp3cu-v2, `scripts/exp3_catchup.sh`,
`results/exp3-catchup-exp3cu-v2/`; 4-core cloud VM, split UC2). Here the log is complete before v2 exists: the full-tier
day 2019-07-06 (40 stations, 4 234 578 messages) is written into its own topic at `--speed max` while v1 processes it
live (producer 116 s; v1 at the end of the day 4 s later). Only then v2 is submitted, from the earliest offset with its
own consumer group: RUNNING after 5.4 s, **the whole day re-processed 49.0 s after submission** (43.6 s of processing,
≈ 97 000 messages/s, v1 still running beside it; linear in the log size, ≈ 10 min for the 14 days). The course scorer on
both runs (that day; UC3 over 2019):

| | exp3cu-v1 (rules v1, forecast v1) | exp3cu-v2 (rules v2, forecast v2) |
|---|---|---|
| UC1 TRIGGER_ON / precision / recall | 42 431 / 0.252 / 0.425 | 47 728 / 0.237 / 0.449 |
| UC2 candidates / matched rate / false per day / catalog recall | 4 611 / 0.561 / 1 687 / 0.728 | 5 228 / 0.521 / 2 109 / 0.754 |
| UC4 predictions / MAE / hits / misses / false alarms | 4 604 / 0.656 / 21 / 51 / 106 | 5 221 / 0.661 / 23 / 49 / 118 |
| UC3 forecast 2019 (n = 101 360) Brier / skill | 0.01943 / 0.331 | 0.01712 / **0.4105** |

v1's UC1 and UC2 scores equal the bounded run of the same day in experiment 2 (exp2-j0-L1000, before the UC2 split) to
the last digit; the v2 forecast skill from the course scorer equals the Hive figure above (UC3 depends on the catalog
only, so its forecasts are the same as in f6-live14b-v2); the Hive comparison of the pair repeats the schema-evolution
result (`hive_exp3.txt`).

*Honest limit:* v2's design (log features, purge) was chosen after looking at v1's 2019 aftershock behaviour; the
selection criterion was the 2018 validation skill (0.293 for v2 against 0.287 for v1, training run
`train-forecast_m3_7d-v2`, `exp3_v2/uc3_train_v2.json`), but the 2019 numbers are not a fully blind test.

![Experiment 3 in Hive](../../results/faz6-full-2026-12-05/exp3_v2/hive_exp3.png)
*Figure 13. Experiment 3 in Hive: v1 beside v2 (f6-live14b-v1, f6-live14b-v2)*

### 6.4 Experiment 4 — Fault tolerance

The live job (UC1–UC4, eew_magnitude v1 and forecast_m3_7d v1, checkpoints every 10 s on HDFS, parallelism 2) reads
2019-07-06 02:45–04:15 of the full tier, replayed at `--speed 10` into its own topic. When event time reaches 03:25
(five minutes after the M7.1, in the densest aftershocks) `scripts/exp4_kill.sh` sends **SIGKILL to the TaskManager
container** and restarts it 15 s later; Flink's restart strategy restarts the same job from the last completed
checkpoint (failure model: sudden death of the worker process, JobManager, Kafka and HDFS stay up; not a manual cancel
and resubmit). `--speed 10` is not one of the speeds of §3 but puts the kill in the middle of the stream: at `max` the job
would have consumed most of the hour before the kill, at 1 the run takes 90 min. A bounded run
of the same topic is the reference, and `infra/hive/exp4_faults.hql` compares them key by key
(`exp4/README.md`, `exp4/f6-exp4d/hive_exp4.txt`, `hive_exp4.png`):

| table (run f6-exp4d vs f6-exp4d-ref) | rows | distinct keys | lost (in reference, not in live) | extra (in live, not in reference) |
|---|---|---|---|---|
| triggers | 5 114 | 5 114 | 0 | 0 |
| candidate state rows | 935 | 935 | 0 | 0 |
| UC4 predictions / alerts (alerts up to the horizon: 76 = 76) | 274 / 78 | 274 / 78 | 0 / 0 | 0 / 0 |
| UC3 forecasts | 126 000 | 126 000 | 0 | 0 |
| station health | 3 520 | 3 520 | — | — |

(UC1, UC2 and UC4 compared up to the end of the window − 10 min, because the live job is stopped with a savepoint and
never sees the end of its input; alerts are compared as the set of alerted UC4 predictions, `hive_exp4_alerts.txt`.
UC3 forecasts are compared over the whole catalog — but the catalog topic is written up to 2020-01-15 in advance and the
live job reads it in its first minute, so most forecasts were committed before the kill: for them the check shows "no
re-emission after the restore", not "nothing in flight was lost"; the in-flight evidence is UC1, UC2 and UC4.
The key-level comparison is the primary check; the course scorer was added on the repetition with the split UC2 below.)

**Guarantee.** HDFS tables are **exactly-once**: the FileSink commits files only when a checkpoint completes, so after
the kill the in-progress files are discarded, sources and operator state go back to checkpoint 32 and the same records
are processed again. The Kafka output topics are **at-least-once**: 32 of the 3 542 trigger records published after
recovery repeated keys published before the kill. Consumers de-duplicate by the deterministic key. A transactional Kafka
sink would make them exactly-once but would hold every alert until the next checkpoint commit (up to 10 s), which defeats
UC4.

**Recovery time** (Flink REST timestamps and Kafka CreateTime, same clock), two independent repetitions:

| after the kill | f6-exp4d (UC1–UC4) | f6-exp4c (UC1, UC2, UC4) |
|---|---|---|
| TaskManager container back (15 s outage by design) | 16.5 s | 16.5 s |
| job RESTARTING ("TaskManager … no longer reachable") | 24.3 s | 25.4 s |
| job RUNNING, restored from checkpoint 32 | 25.4 s | 26.4 s |
| **first new output on `seis.triggers`** | **27.7 s** | **28.1 s** |

Most of the time is failure detection (heartbeat timeout) and the deliberate 15 s outage; restore itself takes about
1 s and the first output follows 2.3 s later.

**Repetition with the split UC2 and the course scorer** (f6-exp4e / f6-exp4e-ref, same script and settings, 4-core cloud
VM, `results/exp4-f6-exp4e/`). UC2 being two operators changes the job graph, so the experiment was repeated: Hive finds
the same rows and keys as f6-exp4d (5 114 triggers, 935 candidate state rows, 274 predictions with 78 alerts — 76 = 76 up
to the horizon — 126 000 forecasts, 3 520 health rows), 0 lost and 0 extra in every table; Kafka repeated 58 trigger
keys; the job was RUNNING again 27.4 s after the kill (restored from checkpoint 32; last checkpoint 24.8 MB, 332 ms) and
the first new output came at 29.7 s. The course scorer over 02:45 → 04:05 (`--uc 1,2,3,4`) gives the killed live run and
its reference the same decision metrics — UC1 2 107 triggers, precision 0.242, recall 0.316; UC2 234 candidates, matched
rate 0.668; UC4 234 predictions, MAE 0.587, 16 / 29 / 60; UC3 2019 Brier skill 0.331 — and differs only where the live
run's tail is undecided: 65 candidates whose deciding row (62 UNMATCHED after 24 h, 1 late MATCHED, 2 REVISED) has an
event time after the horizon, which moves UC2's agreement with the official matching (0.976 vs 1.0) and its
time-to-match, plus 80 health rows after the horizon (`scorer_diff_explained.txt`). Equal rows up to the horizon thus
give equal scores for everything decided by the horizon.

**A bug this experiment found.** The first attempt (`f6-exp4`) lost 528 candidate state rows and 148 predictions after
the kill: triggers continued, but UC2 never emitted again. Flink does not checkpoint watermarks; the restored catalog
source had already read its whole topic, produced no new record and therefore no watermark, and UC2 (which waits for the
minimum of both inputs) stalled forever. The fix (`RestoredWatermark`, commit `8173128`) stores the last forwarded
catalog watermark in operator state and re-emits it after a restore; `RestoredWatermarkTest` covers it, and both later
runs are loss-free. An automated counterpart of the kill: `Uc1RestoreTest` … `Uc4RestoreTest` snapshot every operator
(state and event-time timers) in the middle of its input, restore it into a new instance and continue — the output equals
the uninterrupted run, with restores after every step as well as sparse ones.

![Experiment 4 in Hive](../../results/faz6-full-2026-12-05/exp4/f6-exp4d/hive_exp4.png)
*Figure 14. Experiment 4 in Hive: killed run against its reference (f6-exp4d, f6-exp4d-ref)*

### 6.5 Experiment 5 — Performance

Single Windows 11 laptop, Docker Desktop (20 cores, 15.5 GB VM), Flink 1 TaskManager × 4 slots; one Kafka broker and
one HDFS datanode share the same CPUs (`exp5/README.md`).

**Throughput, bounded runs over the 14 days at maximum speed.** At `--speed max` the live run cannot measure the engine:
it only keeps up with the Python producer (~10 240 messages/s, see below). Engine throughput is therefore measured by
bounded reads of the same, complete canonical topic — the same job, the same operators and sinks, reading as fast as it
can (59 301 449 messages = 44 786 249 chunks + 14 515 200
heartbeats, 12 partitions × 1 209 600 s; UC1–UC4 and the ML platform; duration = `experiment_runs.start_time →
end_time`). The spec estimates ~24 M messages for 40 stations of 2 s chunks; the course chunker cuts every 2 s of 100 Hz
data into a 199-sample and a 1-sample chunk, which doubles the chunk count (60 chunks per station-minute in
`station_health`), and adds one heartbeat per partition per second:

| run_id | parallelism | duration | messages/s | × real time |
|---|---|---|---|---|
| f6-bounded14-p1 | 1 | 318 s | 186 483 | 3 804 |
| f6-bounded14-p2 | 2 | 217 s | 273 279 | 5 574 |
| f6-bounded14-p4 | 4 | 188 s | 315 433 | 6 434 |

Scaling is sub-linear (1.47× from 1 to 2, 1.15× from 2 to 4): only UC1 is keyed by partition/station; UC2, UC3 and UC4
are single-key operators by design (one event-time agenda for all stations), and at p = 4 all slots share the machine
with Kafka, HDFS and Hive. **Parallelism does not change results:** the three runs are identical in Hive
(`exp1/hive_parallelism_equal.txt`: 841 176 triggers each; 182 908 candidate state rows each with 0 differences
p1 ↔ p2 and p4 ↔ p2, trigger keys and values identical in both directions; identical prediction counts and sums;
`infra/hive/exp5_parallelism.hql`). The live 14-day run (`f6-live14b-v1`) was bound by the Python producer
(~10 240 messages/s, 96 min, `exp1/producer_14d_b.log`).

**Latency in the two `--speed 1` windows** (course scorer, §5.4): runs f6-lat-m71-L1000 / -L5000 and f6-lat-m64-L1000 / -L5000 (scoring p50/p95 ≈ 100/120 ms; end-to-end ≈ 1.16/2.15 s at L = 1 s and
5.2/6.1 s at L = 5 s); with the catalog in step and the split UC2, f6-instep-m71-L1000 and f6-instep-m64-L1000 give
scoring p50/p95 87/108 and 67/107 ms, end-to-end 1 142/2 116 and 1 142/2 086 ms (`results/latency-instep-2026-12-06/`).

**Avro vs Parquet** (`scripts/exp5_formats.sh` and `scripts/exp5_isolated.sh f6-live14b-v1 f6-bounded14-p2 3`):
bytes of the files that hold the same run's rows (found with Hive's `INPUT__FILE__NAME`), and one query (a full scan
of the run's station health, grouped by station) on external tables built from exactly those files, three times each,
minus the `SELECT 1` start-up baseline (≈ 2.57 s), with nothing else running on HiveServer2. Both formats are written
uncompressed (Flink's defaults), so byte differences come from encoding alone. To separate format from file count, the
same Avro rows were also rewritten into 97 files, Parquet's file count:

| station_health of one run (≈ 800 k rows) | files | bytes | query time |
|---|---|---|---|
| Avro, live run's files (f6-live14b-v1) | 786 | 35 737 950 | 7.52 s |
| Avro, same rows in 97 files | 97 | 41 864 306 | 2.91 s |
| Parquet, bounded run's files (f6-bounded14-p2) | 97 | 4 983 899 — **7.2× smaller** | **1.53 s — 4.9× faster** (1.9× vs Avro in 97 files) |

For triggers (841 176 rows) Parquet is 1.46× smaller (63 237 442 B in 764 Avro files vs 43 357 620 B in 96 Parquet
files). Numeric, repetitive minute rows encode very well in Parquet's dictionary/RLE pages; trigger rows carry
high-cardinality strings. Most of the live Avro query cost (7.52 → 2.91 s) is the many small files — the live FileSink
rolls a file per checkpoint — and the rest is the row format, which decodes every column where Parquet reads the four the query needs.
(A first timing scanned the whole tables, i.e. all runs, and mixed format with data volume; it is kept in
`exp5/query_times.txt` but not used.)

![Experiment 5: bytes and isolated query timings](img/hive_exp5.png)
*Figure 15. Experiment 5: bytes and isolated query timings, Avro against Parquet (f6-live14b-v1, f6-bounded14-p2)*

## 7. Provenance (experiment 6)

Every run — live, bounded and training — writes one `experiment_runs` row before it starts (live) or when it ends
(bounded), and a `run_id` can be used only once (the launcher refuses a used id: this is why some attempts in the
evidence folders have suffixes). The row holds track, run kind, assets version, code commit, rule / feature / model
versions with SHA-256, the Kafka source offsets per partition, replay speed and offset, L, parallelism, start and end time
and the run's own result counters (`args.result`, e.g. `uc2_late_items`). A live run is a stream and does not know its
end: `scripts/stop-live.sh` stops it with a savepoint and then writes the stop time into the row's `end_time`
(`py/set_end_time.py`; the phase 6 live runs were back-filled from the stop logs,
`results/faz6-full-2026-12-05/live_end_time_backfill.txt`). Every number in §5–§6 names its run; all columns of the
rows of the phase 6, training and demo runs (34 runs) are dumped in `results/faz6-full-2026-12-05/experiment_runs_all.txt`.
Six rows carry a `-dirty` commit: the training runs `train-eew_magnitude-v1` and `train-forecast_m3_7d-v1` and the runs
`uc3-live-3`, `uc3-bounded-3`, `uc4-eval-2018` (`553e76b-dirty`), and `train-forecast_m3_7d-v2` (`96da5cc-dirty`): the
training and launcher scripts had uncommitted edits at that moment, committed right after (`20d0e21`, `96da5cc`); the
models themselves are pinned by the SHA-256 in the same rows. Five rows without `end_time` are attempts that produced no
result (two submissions before the sink-uid fix, two runs on the crashed first producer, one refused resubmission).
The three training rows written by the first version of `py/ml_platform.py` carry `track = "C"`, all other rows
`"C-flink"` (same track). The spike runs (§2) predate the `experiment_runs` writer and have no row; their commands and
offsets are in `results/spike-dev-2026-12-04/README.md` and its replay log. The runs of 6–7 December (UC2 split,
in-step catalog §5.4, experiments 3 and 4 repeated, second demo rehearsal) are dumped with the same tool (`py/dump_experiment_runs.py`) in
`results/provenance-2026-12-06/experiment_runs_extra.txt`, together with the original UC4 feature run
`uc4-train-features-3` (its `replay_speed`/`replay_offset_ms` are those of the last waveform replay, a launcher bug fixed
before phase 6), and the 5 December fix runs `uc3-features-2`, `uc4-train-features-4`, `uc3-bounded-w18`,
`a1-lat-s0-live`, `a1-lat-s10000-live` (dumped from the local HDFS export; commits `553e76b-dirty` and `18276c6-dirty`
like the other rows of that night; the two latency runs started before `scripts/stop-live.sh` wrote a live `end_time`, so
theirs is empty although they produced the numbers in §8). Rows not in the archive: `uc3-features-1` (original UC3 v1
feature run; its HDFS copy was lost with a container restart before any export; the model file it trained,
`models/forecast_m3_7d/v1.json`, names it) and the two Dev-tier UC2 runs of §5.2, `dev-uc2-live-2` and `dev-uc2-bounded-2`,
of which only the scorer and Hive outputs were kept (`results/faz3-dev-2026-12-04/`); of `dev-uc1-bounded-2` the main columns
are in `results/faz2-dev-2026-12-04/hive_queries.txt`. `feature_version` is empty in the rows of the earlier UC4 runs without
UC3 (`f6-lat-*`, `uc4-eval-2018`, `uc4-train-features-3`, `uc4-train-features-4`, `dev-uc4b-bounded`, `a1-lat-*`): the launcher recorded only UC3's version
then. They used the UC4 features `uc4-f1`, the only version there is; where a model was loaded, its file (pinned by the
SHA-256 in the row) names it.

![experiment_runs, key columns of all 34 rows](img/experiment_runs.png)
*Figure 16. experiment_runs: key columns of all 34 rows*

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
   watermark: 0 on canonical input (proved and measured: identical results, and ~9 s lower alert latency — end-to-end
   p50 1.11 s with slack 0 vs 9.69 s with 10 s, runs `a1-lat-s0-live` / `a1-lat-s10000-live`) and jitter + 2 s
   for jittered replays (`infra/run-job.sh` adds it automatically).
4. **Catalog revisions.** Versions arrive up to 7 days late and can move an event in time and magnitude. UC2 re-matches
   locally (±60 s), writes REVISED rows (debounced 600 s), and re-labels UC4 entities with a new `label_version`
   (retracted when the candidate loses its partner); UC3
   keeps a latest-version map and decides labels at t + 14 d, which equals the final catalog.
5. **Delayed labels and leakage.** UC3 labels need 7 days of future; training splits are by time (2000–2017 / 2018 /
   2019, with 2000 used only to build state, §5.3), v2 adds a 7-day purge between train and validation; aftershock sequences would leak across a random split.

## 9. What another track would have done differently

- **Track A (Spark Structured Streaming):** the bounded run would be `Trigger.AvailableNow`; the micro-batch boundaries
  decide when the watermark moves, so "too late" decisions and UC2's agenda would depend on batch sizing and we would
  need the same per-partition-clock trick inside `transformWithState`. Training would use MLlib (spec requirement for A),
  and stateful Python UDFs would cost throughput on 24 M+ messages.
- **Track B (Kafka Streams):** state stores and punctuators fit UC1/UC2 well and exactly-once is built in
  (`exactly_once_v2`, standby replicas for fast failover), but there is no HDFS sink — Avro/Parquet files would come
  from Kafka Connect or our own writer — and the bounded run must stop at end offsets recorded at start by hand.

## 10. Honest limits

The full list with explanations is `docs/report_notes.md` (kept in the archive). The ones that matter most:

- **Reference methods, modest numbers.** UC1 precision / recall 0.401 / 0.384 on the Dev-tier day and 0.244 / 0.474 on
  the full tier (picks exist only for catalogued events; open triggers swallow new P arrivals during aftershock
  sequences); UC2 matched rate 0.37 on the full tier, with ~1 800 false candidates per day built from noise triggers; UC4 v1 underestimates large events by 2–2.4 units and
  produces many false alarms in the aftershock sequence; UC3 v1 collapses when `rate_ratio_7d` leaves its training range
  (fixed in v2, whose design was chosen after looking at 2019 — its 2019 skill is not a blind test).
- **Course chunker artefact.** 199 + 1-sample chunks double the message count; we treat the pieces as contiguous.
- **UC2** re-matches locally (±60 s), so transitive chains of the global greedy matcher are not followed. In the runs
  reported here (code before `2d75ac1`) a REVISED match that loses its partner kept its last UC4 label; the label is
  now retracted, measured on the full-tier 6 July day (the M7.1 day) with old and new code on the same input: 7 retracted labels,
  every other row of every table identical, so no course-scorer number changes (`results/retraction-2026-12-08/`).
- **UC4 training windows** cover a median 62 % of the stations active that year; 2 of 13 M ≥ 4 training events fail
  the P confirmation. UC3 cell rates come from 2000–2017 (a small look-ahead for training rows before 2017).
- **Guarantees.** HDFS output is exactly-once; Kafka output topics are at-least-once by choice (32 and 49 duplicates per
  recovery in experiment 4, runs `f6-exp4d` and `f6-exp4c`). Flink does not checkpoint watermarks: we restore the catalog watermark explicitly; the chunk
  source would show the same limitation only if its producer had stopped before the restore.
- **Station health rows are additive.** When a long outage ends, the gap learned after a minute's row was written
  arrives as an extra row for that minute (229 of 800 k keys in 14 days, identical live and bounded).
- **Catalog in step only in the latency windows.** The 14-day runs and the experiments read the canonical catalog topic
  written in advance (kept fixed as part of the replay set). With the catalog in step, a single UC2 operator on the
  minimum watermark delayed alerts by up to 44 s (measured, f6-instep-m71-L1000-old); UC2 is now split so that only
  matching waits for the catalog, and the in-step runs reproduce every decision and latency of the pre-written-catalog
  runs (§5.4). Catalog-driven outputs (matching, UC3) still follow the catalog's one-heartbeat-per-minute pace.
- **Experiment 3 at two scales.** The 14-day v1 ↔ v2 comparison is a parallel run (v2 started 18 s after v1 while the
  producer was still writing); the catch-up of a late v2 was measured on one full-tier day (49 s for the whole day), not
  on the 14 days. The course scorer scored v2 on that day and the v2 forecasts over 2019, not v2's 14-day UC1/UC2/UC4.
- **State size.** STA/LTA and the filters keep a few doubles per station, but the UC1 reorder buffer and the UC4 P
  windows hold raw samples (bounded by L + 1 s and 3 s per station), and UC2, UC3 and UC4 are single-key operators whose
  state grows with open candidates and the catalog map (370 k distinct events in the 2000–2020 feature run of UC3).
  Measured checkpoints: 0.32–0.63 MB for UC1 + UC2 + UC4 over one hour of 40 stations (f6-instep-*, ~430 ms), 24.8 MB
  with UC3's catalog map from 2019-06-04 (f6-exp4e, 332 ms); not measured over the 14 days.
- **Small output files.** Live sinks roll a file per checkpoint and partition (786 Avro files for 14 days of
  station_health); no compaction step (§3.1, §6.5).
- **Experiment 4 scoring.** The course scorer was run on the repetition with the split UC2 (f6-exp4e), not on f6-exp4d;
  it agrees with the reference except for the live run's undecided tail after the horizon (§6.4).
- **Latency** is measured from the source deserializer (time in Kafka and the fetcher queue is not included), only in
  the two `--speed 1` windows, with all window runs of a series at the same time on one machine where Kafka, HDFS, Hive
  and Flink share it (f6-lat-*: a 20-core laptop; f6-instep-*: a 4-core cloud VM).
- **Tooling.** The 14-day reconciliation ran as Hive queries instead of `py/reconcile.py` (the Python tool loads the whole
  export and did not fit in memory); the course scorer's UC2 matching scans the 20-year catalog per candidate, so the
  14-day scores used an indexed but equivalent version of that one function (`py/score_fast.py`, self-test identical on
  sampled blocks); everything else is the course scorer unchanged.
- `withIdleness` is off by design (every partition gets a heartbeat each second).

## References

- SCEDC (2013): Southern California Earthquake Data Center, Caltech. doi:10.7909/C3WD3xH1
- California Institute of Technology and United States Geological Survey Pasadena (1926): Southern California Seismic
  Network. International Federation of Digital Seismograph Networks. doi:10.7914/SN/CI
- AWS Open Data: Southern California Earthquake Data (`s3://scedc-pds`).
- California Geological Survey — Fault Activity Map of California.
- Course assets `course-assets-v1` (producers, scorer, contract, `seismohelpers`).
- Apache Flink 2.2 documentation: execution mode (https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/execution_mode/),
  Kafka connector, FileSink, checkpointing.
- Apache Kafka 4.1 upgrade notes (https://kafka.apache.org/documentation/#upgrade).
- M. Kleppmann, *Designing Data-Intensive Applications*, O'Reilly 2017: ch. 4 (Avro schema evolution), ch. 11 (event
  time, stream joins), ch. 12 (reprocessing, Kappa).
- F. Hueske and V. Kalavri, *Stream Processing with Apache Flink*, O'Reilly 2019: ch. 3 (architecture, checkpoints),
  ch. 6 (time-based operators, watermarks, timers), ch. 7 (stateful operators).
