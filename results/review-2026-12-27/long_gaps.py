"""Station-health minutes that have no row: outages longer than 24 h are written into one row (read-only).

    python results/review-2026-12-27/long_gaps.py EXPORT_DIR RUN_ID

rules/v1.yaml `max_gap_split_h`: a gap up to 24 h is split over its minutes, a longer one goes into a single row.
"""
import collections
import glob
import os
import sys

import pyarrow.parquet as pq


def main(export, run):
    minutes, gap, top = collections.defaultdict(set), 0.0, (0.0, "", 0)
    for f in glob.glob(os.path.join(export, "**", "station_health_avro", "**", "*.parquet"), recursive=True):
        t = pq.ParquetFile(f).read(columns=["run_id", "seed_id", "minute_event_ms", "gap_seconds"]).to_pydict()
        for r, s, m, g in zip(t["run_id"], t["seed_id"], t["minute_event_ms"], t["gap_seconds"]):
            if r == run:
                minutes[s].add(m)
                gap += g
                top = max(top, (g, s, m))
    allm = set().union(*minutes.values())
    missing = {s: len(allm - v) for s, v in minutes.items() if allm - v}
    print(f"{run}: {len(minutes)} stations, {len(allm)} minutes, gap seconds {gap:.0f}")
    print("minutes without a row:", missing)
    print(f"largest gap in one row: {top[0]:.0f} s at {top[1]} ({top[0] / gap:.0%} of all gap seconds)")


if __name__ == "__main__":
    main(*sys.argv[1:3])
