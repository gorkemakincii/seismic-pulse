"""Experiment 2 (jitter 5 s, L = 1 s) split by how the course chunker cuts a station's data (read-only).

    python results/review-2026-12-27/exp2_by_station.py EXPORT_DIR SCORER_DIR

EXPORT_DIR: bounded rows of exp2-j0-L1000 and exp2-j5-L1000 (py/export_subset.py); SCORER_DIR: their course-scorer JSONs.
A station whose two-second pieces stay whole sends 30 chunks per minute; the 199 + 1-sample cut makes 60.
"""
import collections
import glob
import json
import os
import sys

import pyarrow.parquet as pq

BASE, LATE = "exp2-j0-L1000", "exp2-j5-L1000"


def rows(export, table, cols):
    for f in glob.glob(os.path.join(export, "bounded", table, "**", "*.parquet"), recursive=True):
        t = pq.ParquetFile(f).read(columns=["run_id", *cols]).to_pydict()
        yield from zip(t["run_id"], *(t[c] for c in cols))


def main(export, scorer_dir):
    per_min, ok, late = collections.Counter(), collections.Counter(), collections.Counter()
    for run, sid, n, tl in rows(export, "station_health_avro", ["seed_id", "chunks", "chunks_too_late"]):
        if run == BASE:
            per_min[sid] = max(per_min[sid], n)
        elif run == LATE:
            ok[sid] += n
            late[sid] += tl
    on = {BASE: collections.Counter(), LATE: collections.Counter()}
    for run, sid, kind in rows(export, "triggers_avro", ["seed_id", "kind"]):
        if run in on and kind == "TRIGGER_ON":
            on[run][sid] += 1
    print(f"{'chunks/min':>10} {'stations':>8} {'accepted':>9} {'too late':>9} {'share':>7} {'ON jitter 0':>11} {'ON j5-L1':>8}")
    few = min(per_min.values())
    for name, s in ((str(few), [x for x in per_min if per_min[x] == few]),
                    (f"{2 * few}+", [x for x in per_min if per_min[x] >= 2 * few])):
        a, b = sum(ok[x] for x in s), sum(late[x] for x in s)
        print(f"{name:>10} {len(s):>8} {a:>9} {b:>9} {b / (a + b):>7.1%} {sum(on[BASE][x] for x in s):>11} {sum(on[LATE][x] for x in s):>8}")
    print("stations with", few, "chunks/min:", ", ".join(sorted(x for x in per_min if per_min[x] == few)))
    print("stations with a TRIGGER_ON in", LATE + ":", len([x for x in per_min if on[LATE][x]]))
    u = {r: json.load(open(os.path.join(scorer_dir, f"scorer_{r}.json"), encoding="utf-8"))["uc1"] for r in on}
    for r in u:
        print(f"{r}: picks scored {u[r]['picks']}, matched {u[r]['matched']}, recall {u[r]['recall']:.4f}, "
              f"over the {u[BASE]['picks']} picks of all 40 stations {u[r]['matched'] / u[BASE]['picks']:.4f}")


if __name__ == "__main__":
    main(*sys.argv[1:3])
