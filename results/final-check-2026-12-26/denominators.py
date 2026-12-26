"""Denominators behind two course-scorer metrics (read-only; course scorer rules and catalog).

    python results/final-check-2026-12-26/denominators.py EXPORT_DIR RUN_ID START_ISO END_ISO

1) UC4 MAE: the scorer averages |M_hat - M| only over predictions whose candidate it matches to a catalog event.
2) UC2 groups: the reference association (15 s, 150 km) recomputed from the run's TRIGGER_ON rows, counted by size;
   groups of one or two stations never reach PRELIMINARY and have no row in candidates_avro.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "py"))
import score_fast  # noqa: E402

S = score_fast.scorer
A = os.path.join(os.path.dirname(score_fast.SCORER), "..", "data")


def mean(x):
    return f"{sum(x) / len(x):+.2f}" if x else "-"


def main(export, run, start, end):
    t0, t1 = S.ms(start), S.ms(end)
    cat, sta = S.final_catalog(A), S.stations(A)
    m = score_fast.indexed_official_matches(S.final_candidates(export, run, t0, t1), cat, sta)
    preds = [r for r in S.load(export, "predictions_avro", run)
             if r["model_name"] == "eew_magnitude" and t0 <= r["event_ms"] < t1]
    e = [(cat[m[r["entity_id"]]]["magnitude"], r["prediction"]) for r in preds if r["entity_id"] in m]
    print(f"{run}: predictions {len(preds)}, matched (MAE denominator) {len(e)}, "
          f"MAE {sum(abs(p - g) for g, p in e) / len(e):.4f}, bias {sum(p - g for g, p in e) / len(e):+.4f}, "
          f"matched events below M 2.5 (the smallest training magnitude) {sum(g < 2.5 for g, _ in e) / len(e):.3f}, "
          f"mean error below / from M 2.5 {mean([p - g for g, p in e if g < 2.5])} / {mean([p - g for g, p in e if g >= 2.5])}")
    del preds
    on = sorted((r["trigger_event_ms"], r["seed_id"]) for r in S.load(export, "triggers_avro", run)
                if r["kind"] == "TRIGGER_ON" and t0 <= r["trigger_event_ms"] < t1)
    sizes, groups = {"1-2": 0, "3": 0, ">=4": 0}, []

    def close(g):
        sizes["1-2" if len(g[1]) < 3 else "3" if len(g[1]) == 3 else ">=4"] += 1

    for t, s in on:
        for g in groups:
            if t - g[0] > 15_000:
                close(g)
        groups = [g for g in groups if t - g[0] <= 15_000]
        for g in groups:
            if s not in g[1] and S.distance_km(*sta[g[1][0]], *sta[s]) <= 150:
                g[1].append(s)
                break
        else:
            groups.append((t, [s]))
    for g in groups:
        close(g)
    n1, n3, n4 = sizes.values()
    print(f"{run}: groups by stations {sizes}; DISCARDED share of candidates {n3 / (n3 + n4):.3f}, "
          f"if groups of 1-2 stations counted too {(n1 + n3) / (n1 + n3 + n4):.3f}")


if __name__ == "__main__":
    main(*sys.argv[1:5])
