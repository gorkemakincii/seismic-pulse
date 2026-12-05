"""Koşu başına sayımlar (deney 2 geç veri duyarlılığı, deney 4 kayıp/tekrar kontrolü).

export/seismic'ten (scripts/export.sh) okur; her run_id için:
  triggers      TRIGGER_ON / TRIGGER_OFF sayısı, tekrar eden (seed_id, kind, trigger_event_ms) anahtarı
  candidates    satır, aday sayısı, son durum dağılımı (durum sırası: PRELIMINARY < CONFIRMED|REVISED|FALSE_ALARM…
                scorer gibi son satır = en büyük state_event_ms), tekrar eden (candidate_id, state, state_event_ms)
  too_late      late_chunks satırı ve station_health.chunks_too_late toplamı
  predictions   satır ve tekrar eden (model, entity_id, event_ms)

    python py/run_counts.py export/seismic bounded RUN [RUN ...] [--json OUT]
"""
import argparse
import collections
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from reconcile import read  # noqa: E402


def dup(rows, key):
    c = collections.Counter(tuple(r[k] for k in key) for r in rows)
    return sum(n - 1 for n in c.values() if n > 1)


def counts(root, mode, run):
    out = {}
    tr = read(root, mode, "triggers_avro", run)
    kinds = collections.Counter(r["kind"] for r in tr)
    out["triggers"] = {"rows": len(tr), **dict(kinds), "duplicate_keys": dup(tr, ("seed_id", "kind", "trigger_event_ms"))}
    ca = read(root, mode, "candidates_avro", run)
    last = {}
    for r in ca:
        k = r["candidate_id"]
        if k not in last or r["state_event_ms"] >= last[k]["state_event_ms"]:
            last[k] = r
    out["candidates"] = {"rows": len(ca), "candidates": len(last),
                         "final_states": dict(collections.Counter(r["state"] for r in last.values())),
                         "duplicate_keys": dup(ca, ("candidate_id", "state", "state_event_ms"))}
    lc = read(root, mode, "late_chunks_avro", run)
    sh = read(root, mode, "station_health_avro", run)
    out["too_late"] = {"late_chunks_rows": len(lc), "station_health_chunks_too_late": sum(r["chunks_too_late"] for r in sh),
                       "station_health_chunks": sum(r["chunks"] for r in sh),
                       "station_health_duplicates": sum(r["duplicates"] for r in sh),
                       "station_health_duplicate_keys": dup(sh, ("seed_id", "minute_event_ms"))}
    pr = read(root, mode, "predictions_avro", run)
    if pr:
        out["predictions"] = {"rows": len(pr), "by_model": dict(collections.Counter(r["__model"] for r in pr)),
                              "alerted": sum(1 for r in pr if r.get("alerted")),
                              "duplicate_keys": dup(pr, ("__model", "entity_id", "event_ms"))}
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("root")
    ap.add_argument("mode", choices=["live", "bounded"])
    ap.add_argument("runs", nargs="+")
    ap.add_argument("--json")
    a = ap.parse_args()
    res = {r: counts(a.root, a.mode, r) for r in a.runs}
    text = json.dumps(res, indent=1)
    if a.json:
        os.makedirs(os.path.dirname(a.json) or ".", exist_ok=True)
        open(a.json, "w").write(text)
    print(text)


if __name__ == "__main__":
    main()
