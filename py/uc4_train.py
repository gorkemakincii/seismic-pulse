"""UC4 eew_magnitude eğitimi (spec §4 UC4, §4.5; Python, Track C).

Girdi: training window'larının aynı UC1 + UC2 + UC4 koduyla bounded koşusu (`--uc 1,2,4 --chunks-topic
seis.training.chunks --catalog-topic none`) → uc4_features_avro (bounded Parquet), ve kursun training_windows/index.csv'si.

Aday başına bir eğitim satırı: PRELIMINARY'nin ilk 3 istasyonunun P özellikleri (COMPLETE), etiket = olayın katalog
büyüklüğü (index.csv). Olay: ilk trigger'dan 0–30 s önceki training olayı. Pick'ler yalnız P dalgasını doğrular:
ilk 3 istasyonun her trigger'ı o istasyonun resmi P pick'ine ±1 s. Olay başına en erken doğrulanmış aday.
Dışlananlar büyüklük ve istasyona göre raporlanır. Bölme: eğitim 2010–2017, doğrulama 2018 (origin yılı).
Model: M̂ = a + b·mean(log10 Pd) + c·mean(τc) + d·mean_log_dist (en küçük kareler) → models/eew_magnitude/<sürüm>.json.

    python py/uc4_train.py EXPORT --run-id uc4-train-features-2 --version v1 --report results/.../uc4_train_report.json
"""
import argparse
import collections
import csv
import glob
import json
import os
import sys
from datetime import datetime, timezone

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import ml_platform  # noqa: E402

ASSETS = os.path.join(HERE, "..", "course-assets-v1", "course-assets-v1", "data")
FEATURES = ["mean_log_pd", "mean_tauc", "mean_log_dist"]


def year(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).year


def mag_bin(m):
    return f"M{int(m * 2) / 2:.1f}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("export")
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--version", required=True)
    ap.add_argument("--report")
    ap.add_argument("--train-run-id", help="eğitim koşusunun run_id'si (experiment_runs; varsayılan train-eew_magnitude-<sürüm>)")
    ap.add_argument("--register-only", action="store_true",
                    help="modeli yeniden eğitir, kayıtlı JSON'la aynı olduğunu doğrular; JSON'a dokunmadan kaydeder")
    a = ap.parse_args()
    import time
    t_start = int(time.time() * 1000)
    train_run_id = a.train_run_id or f"train-eew_magnitude-{a.version}"

    idx = [r for r in csv.DictReader(open(os.path.join(ASSETS, "training_windows", "index.csv"))) if r["status"] == "ok"]
    events = {}
    picks = {}
    for r in idx:
        events[r["event_id"]] = {"origin": int(r["origin_ms"]), "mag": float(r["magnitude"])}
        picks[(r["event_id"], r["seed_id"])] = int(r["pick_ms"])
    by_origin = sorted((e["origin"], k) for k, e in events.items())
    origins = [o for o, _ in by_origin]

    files = glob.glob(os.path.join(a.export, "bounded", "uc4_features_avro", "**", "*.parquet"), recursive=True)
    t = pa.concat_tables([pq.read_table(f) for f in files if not os.path.basename(f).startswith(".")])
    rows = [r for r in t.to_pylist() if r["run_id"] == a.run_id]
    status = collections.Counter(r["status"] for r in rows)

    import bisect
    excl = collections.Counter()
    excl_by_station = collections.Counter()
    best = {}
    reasons = collections.defaultdict(set)  # olay → adaylarının dışlanma nedenleri (S6: büyüklük × neden tablosu)
    for r in sorted(rows, key=lambda r: r["event_ms"]):
        t0 = r["event_ms"]
        i = bisect.bisect_right(origins, t0) - 1
        cand = [k for o, k in by_origin[max(0, i - 3):i + 1] if 0 <= t0 - o <= 30_000]
        if not cand:
            excl["no_event_within_30s"] += 1
            continue
        ev = max(cand, key=lambda k: events[k]["origin"])  # en yakın önceki olay
        if r["status"] != "COMPLETE":
            excl[f"status_{r['status']}"] += 1
            reasons[ev].add(f"status_{r['status']}")
            continue
        ok = True
        for seed, tm in zip(r["seeds"], r["trigger_ms"]):
            p = picks.get((ev, seed))
            if p is None or abs(tm - p) > 1000:
                ok = False
                excl_by_station[seed] += 1
        if not ok:
            excl["p_not_confirmed_1s"] += 1
            reasons[ev].add("p_not_confirmed_1s")
            continue
        if ev in best:
            excl["later_candidate_same_event"] += 1
            continue
        best[ev] = r

    train_rows = []
    for ev, r in best.items():
        e = events[ev]
        y = year(e["origin"])
        split = "train" if y <= 2017 else "val_2018" if y == 2018 else "other"
        train_rows.append({"entity_id": r["candidate_id"], "event_ms": r["event_ms"],
                           "features": {f: r[f] for f in FEATURES}, "label": e["mag"], "split": split,
                           "source_run_id": a.run_id, "event_id": ev})
    covered = set(best)
    missed = collections.Counter(mag_bin(e["mag"]) for k, e in events.items() if k not in covered)
    total = collections.Counter(mag_bin(e["mag"]) for e in events.values())
    # olay bazında: neden eğitim satırı yok (birden çok aday farklı nedenlerle düşebilir: hepsi yazılır, birleşik etiket)
    by_mag_reason = collections.defaultdict(collections.Counter)
    for k, e in events.items():
        if k in covered:
            by_mag_reason[mag_bin(e["mag"])]["training_row"] += 1
        else:
            why = "+".join(sorted(reasons[k])) or "no_preliminary_candidate"
            by_mag_reason[mag_bin(e["mag"])][why] += 1

    X = {s: np.array([[1.0] + [r["features"][f] for f in FEATURES] for r in train_rows if r["split"] == s]) for s in ("train", "val_2018")}
    Y = {s: np.array([r["label"] for r in train_rows if r["split"] == s]) for s in ("train", "val_2018")}
    beta, *_ = np.linalg.lstsq(X["train"], Y["train"], rcond=None)
    model = {"model_name": "eew_magnitude", "model_version": a.version, "type": "linear", "feature_version": "uc4-f1",
             "features": FEATURES, "coefficients": {"intercept": float(beta[0]), **{f: float(b) for f, b in zip(FEATURES, beta[1:])}}}
    metrics = {}
    for s in ("train", "val_2018"):
        pred = np.array([ml_platform.score(model, dict(zip(FEATURES, x[1:]))) for x in X[s]])
        err = pred - Y[s]
        big = Y[s] >= 4.0
        metrics[s] = {"n": int(len(Y[s])), "mae": float(np.mean(np.abs(err))), "bias": float(np.mean(err)),
                      "mae_m_ge_4": float(np.mean(np.abs(err[big]))) if big.any() else None,
                      "bias_m_ge_4": float(np.mean(err[big])) if big.any() else None, "n_m_ge_4": int(big.sum())}
    if a.register_only:
        path = os.path.join(HERE, "..", "models", "eew_magnitude", f"{a.version}.json")
        saved = json.load(open(path))
        for k, v in model["coefficients"].items():
            assert abs(saved["coefficients"][k] - v) < 1e-9, f"yeniden eğitim kayıtlı modelden farklı: {k}"
    else:
        path = ml_platform.save(model, {"training": {"run_id": a.run_id, "train": "2010-2017", "validate": "2018",
                                                     "rows": len(train_rows)}})
    out_root = os.path.join(HERE, "..", "export", "ml")
    ml_platform.write_training_set("eew_magnitude", a.version, train_rows, out_root, train_run_id)
    ml_platform.register(path, a.run_id, len(train_rows), metrics, out_root, run_id=train_run_id)
    ml_platform.write_experiment_run(out_root, train_run_id, "eew_magnitude", a.version, "uc4-f1",
                                     {"features_run_id": a.run_id, "labels": "training_windows/index.csv"},
                                     t_start, int(time.time() * 1000), sys.argv[1:], "4", model_path=path)
    report = {"run_id": a.run_id, "train_run_id": train_run_id, "model": f"eew_magnitude/{a.version}", "coefficients": model["coefficients"],
              "uc4_feature_rows": len(rows), "status": dict(status), "events": len(events),
              "training_rows": len(train_rows), "excluded": dict(excl),
              "p_mismatch_by_station": dict(excl_by_station.most_common()),
              "events_without_training_row_by_magnitude": {k: f"{missed[k]}/{total[k]}" for k in sorted(total)},
              "events_by_magnitude_and_outcome": {k: dict(v.most_common()) for k, v in sorted(by_mag_reason.items())},
              "metrics": metrics}
    text = json.dumps(report, indent=1)
    if a.report:
        os.makedirs(os.path.dirname(a.report) or ".", exist_ok=True)
        open(a.report, "w").write(text)
    print(text)


if __name__ == "__main__":
    main()
