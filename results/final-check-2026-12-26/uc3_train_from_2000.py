"""Effect of the year 2000 on forecast_m3_7d v1: same fit as py/uc3_train.py (no files written), training rows from
2001 (as registered) and from 2000 (its 6-hour slots are is_warmup in the feature run).

    python results/final-check-2026-12-26/uc3_train_from_2000.py EXPORT_DIR FEATURE_RUN_ID
"""
import csv
import os
import sys

import numpy as np
from sklearn.linear_model import LogisticRegression

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..")
sys.path.insert(0, os.path.join(ROOT, "py"))
import uc3_train as U  # noqa: E402

d = U.load(sys.argv[1], sys.argv[2])
origins = U.m3_origins(os.path.join(ROOT, "course-assets-v1", "course-assets-v1", "data"))
y = np.array([U.label(origins.get(c), t) for c, t in zip(d["cell"], d["slot"])], float)
lam = {r["region_cell"]: float(r["lambda_m3_per_day"])
       for r in csv.DictReader(open(os.path.join(ROOT, "features", "f1", "cell_rates.csv")))}
base = np.array([1 - np.exp(-7 * lam[c]) for c in d["cell"]])
X, slot = d["X"], d["slot"]
for name, first in (("2001-2017", U.ms("2001-01-01T00:00:00Z")), ("2000-2017", U.SPLITS["train"][0])):
    tr = (slot >= first) & (slot < U.SPLITS["train"][1])
    mu, sd = X[tr].mean(0), X[tr].std(0)
    clf = LogisticRegression(C=1.0, max_iter=2000).fit((X[tr] - mu) / sd, y[tr])
    out = []
    for k in ("val_2018", "test_2019"):
        lo, hi = U.SPLITS[k]
        q = (slot >= lo) & (slot < hi) & (slot + 14 * U.DAY <= U.FEED_END)
        p = clf.predict_proba((X[q] - mu) / sd)[:, 1]
        out.append(f"{k} Brier skill {1 - U.brier(p, y[q]) / U.brier(base[q], y[q]):.4f}")
    print(f"train {name}: n = {int(tr.sum())}, " + ", ".join(out))
