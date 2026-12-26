# Final check of the submitted code (26 December 2026)

A fresh cluster (4-core cloud VM), the code of commit `15c91787b938` (main after PR #9), and the replay set written again
from the SCEDC archive with the course producer. Rows: `experiment_runs.txt`.

| Run | What | Result |
|---|---|---|
| `v-14` | 14 days, 40 stations, UC1–UC4, bounded, parallelism 2 (59 301 449 messages) | every UC1–UC4 decision metric of the course scorer equals `f6-bounded14-p2` (`scorer_v-14_uc1.json`, `scorer_v-14_uc234.json`); only UC2 group agreement and time-to-match (order of equal-rank rows) and wall-clock latencies differ |
| `v-uc4eval` | UC4 on the 2018 training windows, same arguments as `uc4-eval-2018` | MAE 0.2533, identical |
| `v-uc3feat` | UC3 slot features 2000–2020, same arguments as `uc3-features-2` | input of `uc3_train_from_2000.py` |

- `denominators.txt` (`denominators.py`): how many predictions the scorer's UC4 MAE averages over, and how many
  association groups stay below three stations.
- `uc3_train_from_2000.txt` (`uc3_train_from_2000.py`): forecast_m3_7d v1 fitted with and without the year 2000.

Scoring used `py/score_fast.py` (the course scorer with an indexed UC2 matching).
