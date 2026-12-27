"""Why UC4 misses 78 of the 107 M >= 4 events, and what the 155 false alarms are (read-only; course scorer decisions).

    python results/review-2026-12-27/uc4_misses.py EXPORT_DIR RUN_ID START_ISO END_ISO

Matches, final candidate states, catalog and distances are the course scorer's (py/score_fast.py only indexes its UC2
matching); hits, misses and false alarms are recounted here and must equal the scorer JSON of the run.
"""
import bisect
import collections
import os
import statistics
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "py"))
import score_fast  # noqa: E402

S = score_fast.scorer
A = os.path.join(os.path.dirname(score_fast.SCORER), "..", "data")
RIDGECREST = (35.770, -117.599)
BINS = [(4.0, 4.5), (4.5, 5.0), (5.0, 5.5), (5.5, 9.9)]


def main(export, run, start, end):
    t0, t1 = S.ms(start), S.ms(end)
    cat, sta = S.final_catalog(A), S.stations(A)
    cand = S.final_candidates(export, run, t0, t1)
    match = score_fast.indexed_official_matches(cand, cat, sta)
    pred = {r["entity_id"]: r for r in S.load(export, "predictions_avro", run)
            if r["model_name"] == "eew_magnitude" and t0 <= r["event_ms"] < t1}
    by_event = {e: c for c, e in match.items()}
    first = sorted((c["first_trigger_event_ms"], k) for k, c in cand.items())
    times = [t for t, _ in first]
    big = {e: v for e, v in cat.items() if t0 <= v["origin_ms"] < t1 and v["magnitude"] >= 4.0
           and S.distance_km(*RIDGECREST, v["lat"], v["lon"]) <= 100}

    def why(e, v):
        c = by_event.get(e)
        if c:
            if cand[c]["state"] == "DISCARDED":
                return "matched, candidate DISCARDED"
            if c not in pred:
                return "matched, no prediction"
            return "hit" if pred[c]["alerted"] else "matched, M_hat < 4"
        o = v["origin_ms"]
        near = [k for _, k in first[bisect.bisect_left(times, o):bisect.bisect_right(times, o + 30_000)]
                if S.distance_km(*sta[cand[k]["stations"][0]], v["lat"], v["lon"]) <= 150]
        if not near:
            older = bisect.bisect_left(times, o) - bisect.bisect_left(times, o - 15_000)
            return "no match: only a candidate opened before the origin" if older else "no match: no candidate"
        return ("no match: only DISCARDED candidates" if all(cand[k]["state"] == "DISCARDED" for k in near)
                else "no match: candidate went to another event")

    res = {e: why(e, v) for e, v in big.items()}
    print(f"{run}: events M >= 4 within 100 km {len(big)}, hits {sum(w == 'hit' for w in res.values())}, "
          f"misses {sum(w != 'hit' for w in res.values())}")
    head = "".join(f"{f'M {a}-{b}' if b < 9 else f'M >= {a}':>12}" for a, b in BINS)
    print(f"{'outcome':<54}{'events':>7}{'median M':>10}{head}")
    for w, n in sorted(collections.Counter(res.values()).items(), key=lambda x: -x[1]):
        m = [big[e]["magnitude"] for e in res if res[e] == w]
        print(f"{w:<54}{n:>7}{statistics.median(m):>10.2f}" + "".join(f"{sum(a <= x < b for x in m):>12}" for a, b in BINS))
    fa = collections.Counter()
    for c, r in pred.items():
        if not r["alerted"]:
            continue
        e, st = match.get(c), cand[c]["state"]
        if e and cat[e]["magnitude"] >= 4.0 and st != "DISCARDED":
            continue
        if e:
            fa["matched to M 3-4" if cat[e]["magnitude"] >= 3 else "matched to M < 3"
               if cat[e]["magnitude"] < 4 else "matched to M >= 4, DISCARDED"] += 1
        else:
            fa[f"no catalog event, {st}"] += 1
    print(f"false alarms {sum(fa.values())}: " + ", ".join(f"{k} {n}" for k, n in fa.most_common()))


if __name__ == "__main__":
    main(*sys.argv[1:5])
