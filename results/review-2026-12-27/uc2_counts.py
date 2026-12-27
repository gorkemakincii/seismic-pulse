"""Three UC2 / output facts the report states in words (read-only; course scorer matching and final states).

    python results/review-2026-12-27/uc2_counts.py EXPORT_DIR BOUNDED_RUN LIVE_DIR START_ISO END_ISO

1) stations per candidate and the unmatched candidates per hour, before the M6.4 and over the whole window;
2) candidates per clock hour with and without DISCARDED (the "busiest hour");
3) matched candidates whose last row in time carries an older catalog_version than the final one (same partner, no REVISED row);
4) files a live run left per table (LIVE_DIR: the run's rows copied file by file with py/export_subset.py).
"""
import collections
import os
import statistics
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "py"))
import score_fast  # noqa: E402

S = score_fast.scorer
A = os.path.join(os.path.dirname(score_fast.SCORER), "..", "data")
QUIET_END = "2019-07-04T17:00:00Z"


def main(export, run, live_dir, start, end):
    t0, t1 = S.ms(start), S.ms(end)
    cat, sta = S.final_catalog(A), S.stations(A)
    cand = S.final_candidates(export, run, t0, t1)
    match = score_fast.indexed_official_matches(cand, cat, sta)
    kept = {k: c for k, c in cand.items() if c["state"] != "DISCARDED"}
    print(f"{run}: candidates {len(cand)}, not DISCARDED {len(kept)}, matched {sum(k in match for k in kept)}, "
          f"matched rate {sum(k in match for k in kept) / len(kept):.4f}")
    size = {k: len(c["stations"]) for k, c in cand.items()}
    print("stations: DISCARDED", dict(collections.Counter(size[k] for k in cand if k not in kept)),
          "| not DISCARDED min", min(size[k] for k in kept),
          "median matched", statistics.median(size[k] for k in kept if k in match),
          "median unmatched", statistics.median(size[k] for k in kept if k not in match))
    un = [c["first_trigger_event_ms"] for k, c in kept.items() if k not in match]
    q = S.ms(QUIET_END)
    print(f"unmatched per hour: {start}..{QUIET_END} {sum(t < q for t in un) / ((q - t0) / 3.6e6):.1f}, "
          f"whole window {len(un) / ((t1 - t0) / 3.6e6):.1f}")
    for name, group in (("all candidates", cand), ("without DISCARDED", kept)):
        h = collections.Counter((c["first_trigger_event_ms"] - t0) // 3_600_000 for c in group.values())
        print(f"busiest hours, {name}:", ", ".join(
            f"07-{4 + int(x) // 24:02d} {int(x) % 24:02d}:00 {n}" for x, n in h.most_common(3)))
    # last row by state_event_ms: the scorer's final row breaks ties of (state, version) by file order
    last = {}
    for r in S.load(export, "candidates_avro", run):
        k = r["candidate_id"]
        if k in kept and (k not in last or r["state_event_ms"] > last[k]["state_event_ms"]):
            last[k] = r
    partner = [(c["catalog_event_id"], c["catalog_version"]) for c in last.values() if c.get("catalog_event_id")]
    print(f"candidates with a partner {len(partner)}, row older than the partner's final version "
          f"{sum(v < cat[e]['version'] for e, v in partner)}")
    files = {t: sum(len(f) for _, _, f in os.walk(os.path.join(live_dir, t))) for t in sorted(os.listdir(live_dir))}
    print("files of the live run:", sum(files.values()), files)


if __name__ == "__main__":
    main(*sys.argv[1:6])
