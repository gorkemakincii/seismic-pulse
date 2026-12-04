"""Spike 3: live ve bounded koşunun mantıksal çıktısını karşılaştırır.

HDFS'ten indirilmiş spike kökünü okur (hdfs dfs -get /seismic/spike EXPORT_DIR):
  station_minute/**.avro        live (zaman BIGINT epoch ms)
  station_minute_pq/**.parquet  bounded (zaman TIMESTAMP → ms'ye çevrilir)
  station_minute_late/run_id=…/   partition saatine göre geç chunk'lar (seed_id,start_event_ms)
  station_minute_closed/run_id=…/ dakikası kapanmışken gelen chunk'lar (beklenen: boş)
Satırlar deterministik anahtar (seed_id, minute_event_ms) ile, geç chunk'lar küme olarak karşılaştırılır.
Dosya sırası ve duvar saati alanları yok sayılır. Live koşu sürdürülen bir akış olduğu için son,
henüz kapanmamış dakikalar live'da yoktur; bunlar ayrı sınıflandırılır ("kesinleşmemiş kuyruk").
Gizli dosyalar (.part-*.inprogress, henüz commit edilmemiş) okunmaz.

    python py/spike_compare.py EXPORT_DIR --live RUN_ID --bounded RUN_ID [--json OUT]
"""
import argparse
import glob
import json
import os
import sys

import pyarrow.parquet as pq
from fastavro import reader


def visible(paths):
    return [p for p in paths if not os.path.basename(p).startswith(".")]


def add(rows, run_id, key, value, path):
    rows.setdefault(run_id, {})
    if key in rows[run_id]:
        raise SystemExit(f"tekrarlı anahtar {run_id} {key} ({path})")
    rows[run_id][key] = value


def load_minutes(root):
    rows = {}
    for path in visible(glob.glob(os.path.join(root, "station_minute", "**", "*.avro"), recursive=True)):
        with open(path, "rb") as f:
            for r in reader(f):
                add(rows, r["run_id"], (r["seed_id"], r["minute_event_ms"]), (r["chunks"], r["samples"]), path)
    for path in visible(glob.glob(os.path.join(root, "station_minute_pq", "**", "*.parquet"), recursive=True)):
        t = pq.read_table(path)
        ms = t.column("minute_ts").cast("int64").to_pylist()  # TIMESTAMP(MILLIS) → epoch ms
        for run_id, seed, m, c, s in zip(t.column("run_id").to_pylist(), t.column("seed_id").to_pylist(), ms,
                                         t.column("chunks").to_pylist(), t.column("samples").to_pylist()):
            add(rows, run_id, (seed, m), (c, s), path)
    return rows


def load_chunks(root, table, run_id):
    out = set()
    for path in visible(glob.glob(os.path.join(root, table, f"run_id={run_id}", "**", "*"), recursive=True)):
        if os.path.isfile(path):
            with open(path) as f:
                for line in f:
                    if line.strip():
                        seed, start = line.strip().split(",")
                        out.add((seed, int(start)))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("export_dir")
    ap.add_argument("--live", required=True)
    ap.add_argument("--bounded", required=True)
    ap.add_argument("--json")
    a = ap.parse_args()

    rows = load_minutes(a.export_dir)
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

    late_l, late_b = (load_chunks(a.export_dir, "station_minute_late", r) for r in (a.live, a.bounded))
    closed_l, closed_b = (load_chunks(a.export_dir, "station_minute_closed", r) for r in (a.live, a.bounded))

    report = {
        "live_run_id": a.live, "bounded_run_id": a.bounded,
        "live_rows": len(live), "bounded_rows": len(bounded), "identical_rows": len(common) - len(differing),
        "differing_values": [list(k) for k in differing],
        "only_live": [list(k) for k in only_live],
        "only_bounded_unfinalized_tail": [list(k) for k in tail],
        "only_bounded_unexplained": [list(k) for k in unexplained],
        "too_late_live": len(late_l), "too_late_bounded": len(late_b),
        "too_late_only_live": sorted(map(list, late_l - late_b)),
        "too_late_only_bounded": sorted(map(list, late_b - late_l)),
        "closed_minute_live": len(closed_l), "closed_minute_bounded": len(closed_b),
    }
    same = not (differing or only_live or unexplained or late_l != late_b or closed_l or closed_b)
    report["verdict"] = "IDENTICAL" if same else "DIFFERENT"
    text = json.dumps(report, indent=1)
    print(text)
    if a.json:
        os.makedirs(os.path.dirname(a.json) or ".", exist_ok=True)
        with open(a.json, "w") as f:
            f.write(text)
    sys.exit(0 if report["verdict"] == "IDENTICAL" else 1)


if __name__ == "__main__":
    main()
