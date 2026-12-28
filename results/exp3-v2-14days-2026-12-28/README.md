# Experiment 3: v2 on the full 14 days, scored by the course scorer (28 December 2026)

`f6-live14b-v2` (Phase 6) processed the 14 days but was never scored: the export for the scorer ran out of memory on the
laptop. Here the replay set was written again from the SCEDC archive with the course producer (59 301 449 messages, the same
count as the canonical topic) on a fresh cluster (4-core cloud VM), and v2 read it from the earliest offset as a bounded run,
code of commit `148b82aea59a` (main after PR #11). Row: `experiment_runs.txt`.

| File | What |
|---|---|
| `scorer_f7-bounded14-v2_uc1.json` | UC1, the unmodified course scorer |
| `scorer_f7-bounded14-v2_uc234.json` | UC2–UC4, `py/score_fast.py` (indexed UC2 matching; `score_fast_selftest.txt`: same pairs as the original on three blocks) |
| `states.txt` (`states.py`) | TRIGGER_ON and final candidate states |

- Same as `f6-live14b-v2`: TRIGGER_ON 478 679, candidates 58 055, DISCARDED 11 604, UC4 predictions 58 040, forecast skill
  0.4105. The other states differ because a bounded run also decides the live run's unfinished tail (no PENDING_VALIDATION).
- v1 for comparison: `f6-bounded14-p2` (`../faz6-full-2026-12-05/exp1/scorer_f6-bounded14-p2.json`), also bounded.
- Latencies in the JSON mean nothing at `--speed max`.

```bash
python py/produce_to.py catalog  seis.catalog.feed --start 2000-01-01T00:00:00Z --end 2020-01-15T00:00:00Z --speed max
python py/produce_to.py waveform seis.waveform.chunks --stations all --start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z --speed max
W="--start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z"
bash infra/run-job.sh bounded f7-bounded14-v2 --uc 1,2,3,4 --rule-version v2 --model-versions forecast_m3_7d=v2,eew_magnitude=v1 $W
bash scripts/export.sh
python course-assets-v1/course-assets-v1/scorer/scorer.py --export export/seismic --assets course-assets-v1/course-assets-v1/data --run-id f7-bounded14-v2 --uc 1 $W
python py/score_fast.py --export export/seismic --assets course-assets-v1/course-assets-v1/data --run-id f7-bounded14-v2 --uc 2,3,4 $W
```
