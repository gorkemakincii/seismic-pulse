"""İki bounded koşunun labels_avro ve evaluation_avro tablolarını karşılaştırır (etiket geri çekme değişikliğinin
etkisi): label_status dışındaki alanlarla satır kümeleri; yalnız birinde olan satırlar ve bunların durumu.
Geri çekilen her aday için candidates_avro'daki son REVISED satırı (eşsiz) da gösterilir.

    python py/label_diff.py EXPORT OLD_RUN NEW_RUN [--examples N]
"""
import argparse
import collections
import glob
import json
import math
import os

import pyarrow.parquet as pq

IGNORE = {"run_id", "label_status"}


def rows(export, table, run):
    out = []
    for f in glob.glob(os.path.join(export, "bounded", table, "**", "*.parquet"), recursive=True):
        if os.path.basename(f).startswith("."):
            continue
        model = next((p.split("=", 1)[1] for p in f.split(os.sep) if p.startswith("model_name=")), None)
        for r in pq.read_table(f).to_pylist():
            if r["run_id"] == run:
                r["model_name"] = r.get("model_name") or model
                out.append(r)
    return out


def key(r):
    return json.dumps({k: (None if isinstance(v, float) and math.isnan(v) else v) for k, v in sorted(r.items())
                       if k not in IGNORE and "wall" not in k}, default=str)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("export")
    ap.add_argument("old")
    ap.add_argument("new")
    ap.add_argument("--examples", type=int, default=5)
    a = ap.parse_args()
    report = {}
    for t in ("labels_avro", "evaluation_avro"):
        old, new = rows(a.export, t, a.old), rows(a.export, t, a.new)
        ko, kn = collections.Counter(map(key, old)), collections.Counter(map(key, new))
        only_new = [r for r in new if ko[key(r)] == 0]
        only_old = [r for r in old if kn[key(r)] == 0]
        report[t] = {"old": len(old), "new": len(new), "common": sum((ko & kn).values()),
                     "only_old": len(only_old), "only_new": len(only_new),
                     "only_new_by_status": dict(collections.Counter(r.get("label_status") for r in only_new)),
                     "new_by_status": dict(collections.Counter(r.get("label_status") for r in new))}
    cands = collections.defaultdict(list)
    for r in rows(a.export, "candidates_avro", a.new):
        cands[r["candidate_id"]].append(r)
    retracted = sorted({r["entity_id"] for r in rows(a.export, "labels_avro", a.new) if r.get("label_status") == "RETRACTED"})
    report["retracted_candidates"] = len(retracted)
    ex = []
    for cid in retracted[: a.examples]:
        hist = sorted(cands[cid], key=lambda r: (r["state_event_ms"], r["state"]))
        ex.append({"candidate_id": cid, "states": [f"{r['state']}@{r['state_event_ms']}"
                                                   + (f":{r['catalog_event_id']}/{r['catalog_version']}" if r["catalog_event_id"] else "")
                                                   for r in hist if r["state"] in ("MATCHED", "REVISED", "UNMATCHED")]})
    report["examples"] = ex
    print(json.dumps(report, indent=1))


if __name__ == "__main__":
    main()
