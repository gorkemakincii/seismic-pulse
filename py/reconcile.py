"""Live ve bounded koşunun sözleşme tablolarını karşılaştırır (spec §5 deney 1, reconciliation).

HDFS'ten indirilmiş /seismic'i okur (scripts/score.sh'nin export/seismic'i): live koşu /seismic/live/<tablo>/ (Avro),
bounded koşu /seismic/bounded/<tablo>/ (Parquet). Satırlar deterministik anahtarlarla eşleştirilir; duvar saati
alanları (*_wall_ms, *_wall_ts) ve dosya sırası yok sayılır. Her fark sınıflandırılır:

  identical                aynı anahtar, aynı değerler
  differing_values         aynı anahtar, farklı değer  → açıklanmalı
  only_bounded_tail        yalnız bounded'da ve live'ın o kanal için son kesinleşmiş zamanından sonra: live akış hâlâ
                           açıkken bounded girdinin sonunda her şeyi bırakır (flush). Beklenen.
  only_bounded_unexplained yalnız bounded'da, live'ın kesinleşmiş aralığında → açıklanmalı
  only_live                yalnız live'da → açıklanmalı

    python py/reconcile.py EXPORT --live RUN --bounded RUN [--tables triggers_avro,station_health_avro] [--json OUT]
"""
import argparse
import collections
import glob
import json
import os
import sys

# tablo → (anahtar alanları, kanal alanı, zaman alanı)
TABLES = {
    "triggers_avro": (("seed_id", "kind", "trigger_event_ms"), "seed_id", "trigger_event_ms"),
    "station_health_avro": (("seed_id", "minute_event_ms"), "seed_id", "minute_event_ms"),
    # durum değişiklikleri (append-only): kuyruk, live'ın tek UC2 operatörünün ulaştığı son olay zamanına göre
    "candidates_avro": (("candidate_id", "state", "state_event_ms"), None, "state_event_ms"),
}
FLOAT_TOL = 1e-9


def ignored(field):
    return field.endswith("_wall_ms") or field.endswith("_wall_ts") or field.endswith("_ts") or field == "run_id"


def read(root, mode, table, run_id):
    rows = []
    base = os.path.join(root, mode, table)
    for path in glob.glob(os.path.join(base, "**", "*.avro"), recursive=True):
        if os.path.basename(path).startswith("."):
            continue
        from fastavro import reader
        with open(path, "rb") as f:
            rows += [r for r in reader(f) if r["run_id"] == run_id]
    for path in glob.glob(os.path.join(base, "**", "*.parquet"), recursive=True):
        if os.path.basename(path).startswith("."):
            continue
        import pyarrow.parquet as pq
        rows += [r for r in pq.read_table(path).to_pylist() if r["run_id"] == run_id]
    return rows


def norm(v):
    if isinstance(v, float):
        return round(v, 9)
    if isinstance(v, list):
        return tuple(norm(x) for x in v)
    if isinstance(v, dict):
        return tuple(sorted((k, norm(x)) for k, x in v.items()))
    return v


def values(row, key):
    return tuple(sorted((k, norm(v)) for k, v in row.items() if k not in key and not ignored(k)))


def compare(live_rows, bounded_rows, key, chan, tfield):
    # Aynı anahtar birden çok kez olabilir (station_health'in ek düzeltme satırları): çoklu küme olarak karşılaştır.
    L, B = collections.defaultdict(list), collections.defaultdict(list)
    for r in live_rows:
        L[tuple(r[k] for k in key)].append(values(r, key))
    for r in bounded_rows:
        B[tuple(r[k] for k in key)].append(values(r, key))
    def chan_of(k):
        return k[key.index(chan)] if chan else "*"

    last_live = {}
    for k in L:
        c, t = chan_of(k), k[key.index(tfield)]
        last_live[c] = max(last_live.get(c, t), t)
    out = {"live_rows": len(live_rows), "bounded_rows": len(bounded_rows), "identical": 0, "differing_values": [],
           "only_live": [], "only_bounded_tail": [], "only_bounded_unexplained": []}
    for k in sorted(L.keys() | B.keys(), key=str):
        if k in L and k in B:
            if sorted(L[k]) == sorted(B[k]):
                out["identical"] += 1
            else:
                out["differing_values"].append({"key": k, "live": L[k], "bounded": B[k]})
        elif k in L:
            out["only_live"].append(k)
        else:
            c, t = chan_of(k), k[key.index(tfield)]
            (out["only_bounded_tail"] if t > last_live.get(c, -1) else out["only_bounded_unexplained"]).append(k)
    out["verdict"] = "IDENTICAL" if not (out["differing_values"] or out["only_live"] or out["only_bounded_unexplained"]) \
        else "DIFFERENT"
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("export")
    ap.add_argument("--live", required=True)
    ap.add_argument("--bounded", required=True)
    ap.add_argument("--tables", default=",".join(TABLES))
    ap.add_argument("--json")
    a = ap.parse_args()
    report = {"live_run_id": a.live, "bounded_run_id": a.bounded, "tables": {}}
    for t in a.tables.split(","):
        key, chan, tfield = TABLES[t]
        report["tables"][t] = compare(read(a.export, "live", t, a.live), read(a.export, "bounded", t, a.bounded),
                                      key, chan, tfield)
    report["verdict"] = "IDENTICAL" if all(v["verdict"] == "IDENTICAL" for v in report["tables"].values()) else "DIFFERENT"
    text = json.dumps(report, indent=1, default=str)
    if a.json:
        os.makedirs(os.path.dirname(a.json) or ".", exist_ok=True)
        with open(a.json, "w") as f:
            f.write(text)
    summary = {t: {k: (len(v) if isinstance(v, list) else v) for k, v in r.items()} for t, r in report["tables"].items()}
    print(json.dumps({"verdict": report["verdict"], "tables": summary}, indent=1))
    sys.exit(0 if report["verdict"] == "IDENTICAL" else 1)


if __name__ == "__main__":
    main()
