# Review of the final report (27 December 2026)

Numbers the report explains in words, recomputed from the exported rows of the official runs with the course scorer's own
matching and catalog. No new run; the scripts only read. `export_runs/` holds the runs' rows (`scripts/export.sh`, then
`py/export_subset.py`) and is not part of the archive. The checks in `tests/report` read the `.txt` files.

| Output | Script | Report | What it shows |
|---|---|---|---|
| `uc2_counts.txt` | `uc2_counts.py` | §3.1, §5, §5.2 | every candidate in the matched rate has at least 4 stations; unmatched candidates per hour before the M6.4 and over 14 days; busiest hour with and without DISCARDED; matches older than the final catalog version; files of the live run |
| `uc4_misses.txt` | `uc4_misses.py` | §5.4 | why 78 of 107 events of M ≥ 4 are missed; the 155 false alarms by kind |
| `exp2_by_station.txt` | `exp2_by_station.py` | §6.2, §8 | jitter 5 s, L 1 s: 5 stations with whole 2 s chunks against 35 with 199 + 1-sample chunks; recall over all picks |
| `long_gaps.txt` | `long_gaps.py` | §5.1 | the CI.CLC outage longer than 24 h is written into one health row |
| `distances.txt` | `distances.py` | §5.4 | distances of Ridgecrest and Trona; what the association rule cost the M6.4 alert |

```bash
W="2019-07-04T00:00:00Z 2019-07-18T00:00:00Z"; D=results/review-2026-12-27
python $D/uc2_counts.py export_runs/exp1/bounded f6-bounded14-p2 export_runs/exp1v1/live $W
python $D/uc4_misses.py export_runs/exp1/bounded f6-bounded14-p2 $W
python $D/exp2_by_station.py export_runs/exp2 results/denetim4-2026-12-06/exp2_scorer
python $D/long_gaps.py export_runs/exp1/bounded f6-bounded14-p2
python $D/distances.py
```
