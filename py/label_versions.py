"""Gecikmeli etiket join'inin yeniden değerlendirmeleri (spec §4.5: "evaluates a prediction when its label arrives and
again when the label changes"): evaluation_avro'da run ve model başına label_version dağılımı ve etiketi değişen
tahminlerin her sürümdeki satırı.

    python py/label_versions.py export/seismic RUN_ID [RUN_ID ...]
"""
import collections
import pathlib
import sys

import fastavro


def rows(export, run_ids):
    for f in sorted(pathlib.Path(export, "live", "evaluation_avro").rglob("*")):
        if not f.is_file() or f.name.startswith("."):
            continue
        with open(f, "rb") as fh:
            try:
                for r in fastavro.reader(fh):
                    if r["run_id"] in run_ids:
                        yield r
            except ValueError:   # yarım yazılmış / Avro olmayan dosya
                continue


def main(export, run_ids):
    by = collections.defaultdict(list)
    for r in rows(export, set(run_ids)):
        by[(r["run_id"], r["model_name"], r["entity_id"], r["event_ms"])].append(r)
    for run in run_ids:
        keys = [k for k in by if k[0] == run]
        dist = collections.Counter(r["label_version"] for k in keys for r in by[k])
        changed = [k for k in keys if len({r["label_version"] for r in by[k]}) > 1]
        retr = sum(1 for k in keys for r in by[k] if r.get("label_status") == "RETRACTED")
        print(f"{run}: {sum(dist.values())} evaluation rows, label_version {dict(sorted(dist.items()))}; "
              f"{len(keys)} predictions evaluated, {len(changed)} re-evaluated after their label changed"
              + (f", {retr} retracted" if retr else ""))
        for k in sorted(changed, key=lambda k: k[3]):
            for r in sorted(by[k], key=lambda r: r["label_version"]):
                retracted = r.get("label_status") == "RETRACTED"   # UC2: aday eşini kaybetti, etiket geri çekildi
                print(f"  {r['model_name']} {r['model_version']} {r['entity_id']} event_ms {r['event_ms']}  "
                      f"prediction {r['prediction']:.3f}  label v{r['label_version']} = "
                      + ("RETRACTED" if retracted else f"{r['label']:.2f}  abs_err {r['abs_err']:.3f}"))


if __name__ == "__main__":
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2:])
