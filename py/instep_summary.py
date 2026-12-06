"""Katalog adımlı --speed 1 pencerelerinin özeti (results/latency-instep-2026-12-06/): kursun scorer çıktıları, UC4
puanlama gecikmesinin dağılımı, eski ↔ yeni kodun kararları (live tablolar satır satır), önceden yazılmış katalogla
koşulmuş f6-lat-* sonuçlarıyla karşılaştırma ve checkpoint boyutları.

    python py/instep_summary.py EXPORT OUT_DIR
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import reconcile as R  # noqa: E402

RUNS = {"f6-instep-m71-L1000": "f6-lat-m71-L1000", "f6-instep-m64-L1000": "f6-lat-m64-L1000",
        "f6-instep-m71-L1000-old": "f6-lat-m71-L1000"}
LAT = os.path.join(HERE, "..", "results", "faz6-full-2026-12-05", "latency")
TABLES = ["triggers_avro", "station_health_avro", "candidates_avro", "uc4_features_avro", "predictions_avro",
          "labels_avro", "evaluation_avro"]


def pct(xs, q):
    xs = sorted(xs)
    if not xs:
        return None
    k = (len(xs) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def rows_key(rows):
    import collections
    return collections.Counter(tuple(sorted((k, R.norm(v)) for k, v in r.items() if not R.ignored(k))) for r in rows)


def main():
    export, out = sys.argv[1], sys.argv[2]
    res = {"runs": {}}
    for run, ref in RUNS.items():
        sc = json.load(open(os.path.join(out, run, "scorer.json")))
        old = json.load(open(os.path.join(LAT, ref, "scorer.json")))
        preds = [r for r in R.read(export, "live", "predictions_avro", run) if r.get("__model") == "eew_magnitude"]
        scoring = [r["emitted_wall_ms"] - r["ready_wall_ms"] for r in preds if r.get("ready_wall_ms")]
        cp = json.load(open(os.path.join(out, run, "checkpoints.json")))
        last = cp["latest"]["completed"]
        u1, u2, u4 = sc["uc1"], sc["uc2"], sc["uc4"]["v1"]
        o1, o2, o4 = old["uc1"], old["uc2"], old["uc4"]["v1"]
        same = {k: (u1[k], o1[k]) for k in ("triggers", "matched", "precision", "recall")}
        same.update({k: (u2[k], o2[k]) for k in ("candidates", "matched_rate", "catalog_recall_m2_5_within_100km")})
        same.update({k: (u4[k], o4[k]) for k in ("predictions", "mae_magnitude", "hits", "misses", "false_alarms")})
        res["runs"][run] = {
            "reference_run_precomputed_catalog": ref,
            "scorer_equal_to_reference": {k: v[0] == v[1] for k, v in same.items()},
            "scorer_values_vs_reference": same,
            "scoring_latency_ms": {"n": len(scoring), "p50": pct(scoring, .5), "p95": pct(scoring, .95), "max": max(scoring)},
            "scorer_latency_ms": {"scoring": u4["scoring_latency_ms"], "end_to_end": u4["end_to_end_latency_ms"],
                                  "reference_scoring": o4["scoring_latency_ms"],
                                  "reference_end_to_end": o4["end_to_end_latency_ms"]},
            "lead_time_s": u4.get("lead_time_s"), "reference_lead_time_s": o4.get("lead_time_s"),
            "checkpoint": {"completed": cp["counts"]["completed"], "failed": cp["counts"]["failed"],
                           "last_state_size_bytes": last.get("state_size"),
                           "last_checkpointed_size_bytes": last.get("checkpointed_size"),
                           "last_duration_ms": last.get("end_to_end_duration")},
        }
    # eski ↔ yeni kod, aynı girdi ve aynı adımlı katalog: kararlar satır satır
    a, b = "f6-instep-m71-L1000", "f6-instep-m71-L1000-old"
    cmp = {}
    for t in TABLES:
        ka, kb = rows_key(R.read(export, "live", t, a)), rows_key(R.read(export, "live", t, b))
        cmp[t] = {"new": sum(ka.values()), "old": sum(kb.values()), "only_new": sum((ka - kb).values()),
                  "only_old": sum((kb - ka).values())}
    res["new_vs_old_code_m71"] = cmp
    json.dump(res, open(os.path.join(out, "summary.json"), "w"), indent=1, default=str)
    print(json.dumps(res, indent=1, default=str))


if __name__ == "__main__":
    main()
