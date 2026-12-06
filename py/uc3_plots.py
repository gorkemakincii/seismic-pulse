"""UC3 grafikleri (spec §4 UC3 kabul): 2019 için 10 kutulu kalibrasyon ve Ridgecrest hücresi (35.5_-118.0),
4–17 Temmuz 2019, M6.4 ve M7.1 işaretli.

Girdiler HDFS'ten indirilmiş /seismic (export): predictions_avro (live Avro ya da bounded Parquet), run_id ile.
Etiketler scorer'la aynı kuralla son katalogdan (py/uc3_train.py).

    python py/uc3_plots.py EXPORT --calibration-run uc3-score-v1 --cell-run uc3-live-1 --out results/faz4-...
"""
import argparse
import glob
import json
import os
import sys
from datetime import datetime, timezone

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from uc3_static import ms  # noqa: E402
from uc3_train import label, m3_origins  # noqa: E402

CELL = "35.5_-118.0"
MAINSHOCKS = [("M6.4", "2019-07-04T17:33:49Z"), ("M7.1", "2019-07-06T03:19:53Z")]


def predictions(export, run_id):
    rows = []
    for mode in ("live", "bounded"):
        base = os.path.join(export, mode, "predictions_avro", "model_name=forecast_m3_7d")
        for f in glob.glob(os.path.join(base, "**", "*.avro"), recursive=True):
            if not os.path.basename(f).startswith("."):
                from fastavro import reader
                rows += [r for r in reader(open(f, "rb")) if r["run_id"] == run_id]
        for f in glob.glob(os.path.join(base, "**", "*.parquet"), recursive=True):
            if not os.path.basename(f).startswith("."):
                import pyarrow.parquet as pq
                rows += [r for r in pq.read_table(f).to_pylist() if r["run_id"] == run_id]
    for r in rows:  # pyarrow Parquet map'ini (anahtar, değer) listesi olarak verir
        if isinstance(r.get("features"), list):
            r["features"] = dict(r["features"])
    return rows


def utc(t):
    return datetime.fromtimestamp(t / 1000, tz=timezone.utc)


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("export")
    ap.add_argument("--calibration-run", required=True)
    ap.add_argument("--cell-run", required=True)
    ap.add_argument("--assets", default=os.path.join(here, "..", "course-assets-v1", "course-assets-v1", "data"))
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    origins = m3_origins(a.assets)

    # 1) kalibrasyon, 2019, olgun etiketler, is_warmup hariç
    rows = [r for r in predictions(a.export, a.calibration_run)
            if not r["is_warmup"] and utc(r["event_ms"]).year == 2019 and r["event_ms"] + 14 * 86_400_000 <= ms("2020-01-15T00:00:00Z")]
    p = np.array([r["prediction"] for r in rows])
    y = np.array([label(origins.get(r["entity_id"]), r["event_ms"]) for r in rows])
    bins = []
    for i in range(10):
        m = (p >= i / 10) & ((p < (i + 1) / 10) if i < 9 else (p <= 1))
        bins.append((i, int(m.sum()), float(p[m].mean()) if m.any() else None, float(y[m].mean()) if m.any() else None))
    fig, ax = plt.subplots(figsize=(5.2, 5))
    ax.plot([0, 1], [0, 1], color="#999", lw=1, ls="--", label="perfect calibration")
    xs = [b[2] for b in bins if b[1]]
    ys = [b[3] for b in bins if b[1]]
    ax.plot(xs, ys, marker="o", color="#2563eb", label="forecast_m3_7d v1")
    for b in bins:
        if b[1]:
            ax.annotate(f"n={b[1]}", (b[2], b[3]), textcoords="offset points", xytext=(4, -10), fontsize=7, color="#555")
    ax.set_xlabel("forecast probability (bin mean)")
    ax.set_ylabel("observed frequency")
    ax.set_title(f"UC3 calibration, 2019 ({len(rows)} cell-slots, {a.calibration_run})")
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.legend(loc="upper left", fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(a.out, "uc3_calibration_2019.png"), dpi=150)

    # 2) Ridgecrest hücresi, 4–17 Temmuz 2019
    t0, t1 = ms("2019-06-27T00:00:00Z"), ms("2019-07-18T00:00:00Z")
    cell = sorted((r for r in predictions(a.export, a.cell_run) if r["entity_id"] == CELL and t0 <= r["event_ms"] < t1),
                  key=lambda r: r["event_ms"])
    if not cell:
        raise SystemExit(f"{a.cell_run} içinde {CELL} tahmini yok")
    t = [utc(r["event_ms"]) for r in cell]
    fig, (ax, ax2) = plt.subplots(2, 1, figsize=(9, 5.5), sharex=True, gridspec_kw={"height_ratios": [2, 1]})
    ax.step(t, [r["prediction"] for r in cell], where="post", color="#2563eb", label="forecast_m3_7d v1")
    ax.step(t, [r["baseline"] for r in cell], where="post", color="#999", ls="--", label="base-rate 1 − exp(−7λ)")
    ax2.step(t, [r["features"]["n_7d"] for r in cell], where="post", color="#16a34a", label="n_7d (M ≥ 1.5)")
    for name, iso in MAINSHOCKS:
        for axx in (ax, ax2):
            axx.axvline(utc(ms(iso)), color="#dc2626", lw=1)
        ax.annotate(name, (utc(ms(iso)), 0.98), color="#dc2626", fontsize=9, ha="right", va="top",
                    xycoords=("data", "axes fraction"))
    warm = [x for x, r in zip(t, cell) if r["is_warmup"]]
    if warm:
        ax.axvspan(warm[0], warm[-1], color="#f3f4f6", label="is_warmup")
    ax.set_ylabel("P(M ≥ 3 within 7 days)")
    ax.set_ylim(0, 1.02)
    ax.legend(loc="center left", fontsize=8)
    ax2.set_ylabel("n_7d")
    ax2.set_yscale("symlog", linthresh=1)
    ax2.set_ylim(bottom=0)
    ax2.legend(loc="upper left", fontsize=8)
    ax2.xaxis.set_major_formatter(mdates.DateFormatter("%m-%d"))
    ax.set_title(f"Ridgecrest cell {CELL}, live run {a.cell_run}")
    fig.tight_layout()
    fig.savefig(os.path.join(a.out, "uc3_ridgecrest_cell.png"), dpi=150)

    summary = {"calibration_2019": [{"bin": f"{i / 10:.1f}-{(i + 1) / 10:.1f}", "n": n, "mean_forecast": mf, "observed": ob}
                                    for i, n, mf, ob in bins],
               "ridgecrest": [{"slot": utc(r["event_ms"]).isoformat(), "prediction": r["prediction"], "baseline": r["baseline"],
                               "n_1d": r["features"]["n_1d"], "n_7d": r["features"]["n_7d"],
                               "max_mag_7d": r["features"]["max_mag_7d"], "hours_since_m3": r["features"]["hours_since_m3"],
                               "is_warmup": r["is_warmup"]} for r in cell]}
    json.dump(summary, open(os.path.join(a.out, "uc3_plots.json"), "w"), indent=1)
    print("grafikler:", a.out)


if __name__ == "__main__":
    main()
