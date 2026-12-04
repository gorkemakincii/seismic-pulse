"""Spike 3: live ve bounded koşunun mantıksal çıktısını karşılaştırır.

HDFS'ten indirilmiş Avro dosyalarını okur (dizin ağacı, *.avro), run_id'ye göre ayırır ve
deterministik anahtar (seed_id, minute_event_ms) üzerinden satırları karşılaştırır.
Live koşu sürdürülen bir akış olduğu için son, henüz kapanmamış dakikalar live'da yoktur;
bunlar ayrı sınıflandırılır ("live'da henüz kesinleşmemiş kuyruk").

    python py/spike_compare.py EXPORT_DIR --live RUN_ID --bounded RUN_ID [--json OUT]
"""
import argparse
import glob
import json
import os
import sys

from fastavro import reader


def load(export_dir):
    rows = {}
    for path in glob.glob(os.path.join(export_dir, "**", "*.avro"), recursive=True):
        with open(path, "rb") as f:
            for r in reader(f):
                rows.setdefault(r["run_id"], {})
                key = (r["seed_id"], r["minute_event_ms"])
                if key in rows[r["run_id"]]:
                    raise SystemExit(f"tekrarlı anahtar {r['run_id']} {key} ({path})")
                rows[r["run_id"]][key] = (r["chunks"], r["samples"])
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("export_dir")
    ap.add_argument("--live", required=True)
    ap.add_argument("--bounded", required=True)
    ap.add_argument("--json")
    a = ap.parse_args()

    rows = load(a.export_dir)
    live, bounded = rows.get(a.live, {}), rows.get(a.bounded, {})
    if not live or not bounded:
        raise SystemExit(f"run bulunamadı; mevcut run_id'ler: {sorted(rows)}")

    live_last = max(k[1] for k in live)
    common = live.keys() & bounded.keys()
    differing = sorted(k for k in common if live[k] != bounded[k])
    only_live = sorted(live.keys() - bounded.keys())
    only_bounded = sorted(bounded.keys() - live.keys())
    tail = [k for k in only_bounded if k[1] > live_last]
    unexplained = [k for k in only_bounded if k[1] <= live_last]

    report = {
        "live_run_id": a.live, "bounded_run_id": a.bounded,
        "live_rows": len(live), "bounded_rows": len(bounded), "identical_rows": len(common) - len(differing),
        "differing_values": [list(k) for k in differing],
        "only_live": [list(k) for k in only_live],
        "only_bounded_unfinalized_tail": [list(k) for k in tail],
        "only_bounded_unexplained": [list(k) for k in unexplained],
    }
    report["verdict"] = "IDENTICAL" if not (differing or only_live or unexplained) else "DIFFERENT"
    text = json.dumps(report, indent=1)
    print(text)
    if a.json:
        os.makedirs(os.path.dirname(a.json) or ".", exist_ok=True)
        with open(a.json, "w") as f:
            f.write(text)
    sys.exit(0 if report["verdict"] == "IDENTICAL" else 1)


if __name__ == "__main__":
    main()
