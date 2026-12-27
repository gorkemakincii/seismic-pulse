# Seismic Pulse — Track C (Apache Flink 2.2)

Term project for High Performance Data Processing (spec: `Seismic_Pulse_Term_Project.pdf`, v4).

- **Report:** `docs/report/report.md` (PDF: `docs/report/report.pdf`). Every number names its `run_id`.
- **Honest limits and design notes:** `docs/report_notes.md`.
- **Evidence:** `results/<phase>-<date>/README.md` (commands, scorer JSON, Hive outputs and screenshots).
  Final full-tier runs and the five experiments: `results/faz6-full-2026-12-05/`; UC2 split, the latency windows with
  the catalog in step and the experiment 4 repetition with the course scorer: `results/uc2-split-2026-12-06/`,
  `results/latency-instep-2026-12-06/`, `results/exp4-f6-exp4e/`; a late v2 catching up one day:
  `results/exp3-catchup-exp3cu-v2/`; the final code on a fresh cluster and the last review's recounts:
  `results/final-check-2026-12-26/`, `results/review-2026-12-27/`.
- **Report checks:** `python -m pytest tests/report` (offline; paths, images, run_ids and numbers against the evidence).
- **Code tests:** `cd flink-job && mvn test` (74: UC1–UC4 logic and course fixtures, Flink operators on a MiniCluster,
  checkpoint/restore of every operator, shared Java/Python model vectors, Kafka integration — skipped without Kafka) and
  `python -m pytest tests/py` (Python tools, shellcheck; `pip install pytest`, on Linux or in WSL). End to end on the Docker cluster: `bash scripts/smoke_test.sh`.
- **CI:** `.github/workflows/ci.yml`. The Java job needs the course package: add a repository secret `COURSE_ASSETS_URL`
  (download URL of `course-assets-v1.zip`; its SHA-256 is checked), otherwise only the Python job runs.

| Directory | Contents |
|---|---|
| `flink-job/` | The one Flink job (Java 21, Maven): live and bounded launcher, UC1–UC4, shared ML platform, sinks, tests |
| `py/` | Producers wrapper (`produce_to.py`), training producer, training (`uc3_train.py`, `uc4_train.py`), ML platform, reconcile, plots, latency budget |
| `infra/` | Docker Compose overlay for Flink, topic setup, Hive DDL and queries (`infra/hive/*.hql`), `run-job.sh` |
| `scripts/` | Hive, scorer, export, experiments (`exp2_late.sh` … `exp5_formats.sh`), live demo (`demo.sh`), packaging |
| `rules/` | Rule files `v1.yaml` (reference) and `v2.yaml` (UC1 on-threshold 3.5) |
| `models/` | Model JSON files: `eew_magnitude/v1`, `forecast_m3_7d/v1`, `forecast_m3_7d/v2` |
| `schemas/` | Avro schemas of every table (live Avro and the evolved `predictions_avro.v2.avsc`) |
| `features/` | Static UC3 features (`f1/cell_rates.csv`: λ, weekly averages, fault length) |

Quick start (see report §4 for the full sequence; Docker Desktop, Python 3.12, on Windows in Git Bash). Put
`course-assets-v1.zip` next to this file first:

```bash
python -m venv .venv && source .venv/Scripts/activate     # Linux and macOS: source .venv/bin/activate
pip install -r requirements.txt
unzip -q course-assets-v1.zip -d course-assets-v1         # gives course-assets-v1/course-assets-v1/
python scripts/prefetch_waveforms.py --dates 2019-07-06   # the demo day; without --dates all 14 days (6.4 GB)
bash infra/compose.sh up -d --build && bash infra/topics.sh && bash scripts/hive.sh -f infra/hive/contract.hql
docker run --rm -v "$PWD":/w -v ~/.m2:/root/.m2 -w /w/flink-job maven:3.9.12-eclipse-temurin-21 mvn -q package
python py/produce_to.py catalog seis.catalog.feed --start 2000-01-01T00:00:00Z --end 2020-01-15T00:00:00Z --speed max
bash scripts/demo.sh            # 6-minute replay around the M7.1: triggers, candidates and alerts arriving, then Hive
```

The course assets (`course-assets-v1/`: producers, scorer, fixtures, helpers) are used unchanged and are not part of
this archive.
