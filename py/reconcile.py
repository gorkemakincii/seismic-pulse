"""Live ve bounded koşunun sözleşme tablolarını karşılaştırır (spec §5 deney 1, reconciliation).

HDFS'ten indirilmiş /seismic'i okur (scripts/score.sh'nin export/seismic'i): live koşu /seismic/live/<tablo>/ (Avro),
bounded koşu /seismic/bounded/<tablo>/ (Parquet). Satırlar deterministik anahtarlarla eşleştirilir; duvar saati
alanları (*_wall_ms, *_wall_ts) ve dosya sırası yok sayılır. Her fark sınıflandırılır:

  identical                aynı anahtar, aynı değerler
  differing_values         aynı anahtar, farklı değer  → açıklanmalı
  only_bounded_tail        yalnız bounded'da ve live'ın o kanal için son kesinleşmiş zamanından sonra: live akış hâlâ
                           açıkken bounded girdinin sonunda her şeyi bırakır (flush). Beklenen.
  only_bounded_unexplained yalnız bounded'da, live'ın kesinleşmiş aralığında → açıklanmalı
  only_bounded_missing_channel  yalnız bounded'da ve kanal live'da hiç yok (ör. takılan bir partition) → açıklanmalı
  only_live                yalnız live'da → açıklanmalı

candidates_avro için ayrıca "candidates_final": her adayın olay zamanına (state_event_ms) göre SON satırı, bounded'da
live'ın ufkuna kadar alınarak karşılaştırılır. Scorer son durumu (durum sırası, catalog_version) ile seçer, eşitlikte
dosya sırasına bağlıdır; bu kontrol bizim gerçek son kararlarımızın aynı olduğunu gösterir.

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
    # UC3 (yalnız katalog; slot başına 140 hücre)
    "region_profiles_pq": (("region_cell", "slot_start"), "region_cell", "slot_start"),
    # Ortak ML tabloları: model partition dizininden (__model). Kanal: UC3'te hücre (her slotta her hücre satır alır),
    # UC4'te tek bir küresel ufuk (aday kimlikleri kanal değildir).
    "predictions_avro": (("__model", "entity_id", "event_ms"), "MODEL_ENTITY", "event_ms"),
    "labels_avro": (("__model", "entity_id", "event_ms", "label_version"), "MODEL_ENTITY", "decided_event_ms"),
    "evaluation_avro": (("__model", "model_version", "entity_id", "event_ms", "label_version"), "MODEL_ENTITY", "event_ms"),
    "uc4_features_avro": (("candidate_id", "event_ms"), None, "event_ms"),
}
UC1_UC2 = "triggers_avro,station_health_avro,candidates_avro"
UC3 = "region_profiles_pq,predictions_avro,labels_avro,evaluation_avro"
UC4 = "triggers_avro,station_health_avro,candidates_avro,uc4_features_avro,predictions_avro,labels_avro,evaluation_avro"
FLOAT_TOL = 1e-9


def ignored(field):
    # duvar saati alanları, Parquet TIMESTAMP ikizleri ve partition'dan gelen kolonlar karşılaştırılmaz
    return field.endswith("_wall_ms") or field.endswith("_ts") or field.startswith("__") or field in (
        "run_id", "rule_version", "dt", "model_name", "model_version")


def parts(path):
    return dict(seg.split("=", 1) for seg in path.split(os.sep) if "=" in seg)


def read(root, mode, table, run_id):
    rows = []
    base = os.path.join(root, mode, table)
    for path in glob.glob(os.path.join(base, "**", "*.avro"), recursive=True):
        if os.path.basename(path).startswith("."):
            continue
        from fastavro import reader
        with open(path, "rb") as f:
            rows += [dict(r, __model=parts(path).get("model_name")) for r in reader(f) if r["run_id"] == run_id]
    for path in glob.glob(os.path.join(base, "**", "*.parquet"), recursive=True):
        if os.path.basename(path).startswith("."):
            continue
        import pyarrow.parquet as pq
        rows += [dict(r, __model=parts(path).get("model_name")) for r in pq.read_table(path).to_pylist()
                 if r["run_id"] == run_id]
    import datetime as _dt
    for r in rows:  # Parquet TIMESTAMP (ör. slot_start) → epoch ms: live Avro'daki BIGINT ile aynı anahtar
        for k, v in r.items():
            if isinstance(v, _dt.datetime):
                r[k] = int(v.timestamp() * 1000)
    return rows


def norm(v):
    if isinstance(v, float):
        return "NaN" if v != v else round(v, 9)
    if isinstance(v, list):
        # pyarrow, Parquet map'ini (anahtar, değer) listesi olarak verir; Avro sözlük olarak: sırasız karşılaştır
        if v and all(isinstance(x, tuple) and len(x) == 2 and isinstance(x[0], str) for x in v):
            return tuple(sorted((k, norm(x)) for k, x in v))
        return tuple(norm(x) for x in v)
    if isinstance(v, dict):
        return tuple(sorted((k, norm(x)) for k, x in v.items()))
    return v


def values(row, key):
    return tuple(sorted((k, norm(v)) for k, v in row.items() if k not in key and not ignored(k)))


def compare(live_rows, bounded_rows, key, chan, tfield, progress=None):
    """progress: kanal → live'ın o kanalda kesin olarak ulaştığı zaman (ör. trigger'lar için son station_health
    dakikası + 60 s: o dakikanın satırı yazıldığında o ana kadarki bütün chunk'lar bırakılmıştır). Kuyruk ancak
    max(son live satırı, progress) sonrası olabilir; daha önceki eksik satır "açıklanamayan" sayılır."""
    # Aynı anahtar birden çok kez olabilir (station_health'in ek düzeltme satırları): çoklu küme olarak karşılaştır.
    L, B = collections.defaultdict(list), collections.defaultdict(list)
    T = {}  # anahtar → zaman alanı (anahtarda olmayabilir, ör. etiketlerde decided_event_ms)
    for r in live_rows:
        k = tuple(r[x] for x in key)
        L[k].append(values(r, key))
        T[k] = r[tfield]
    for r in bounded_rows:
        k = tuple(r[x] for x in key)
        B[k].append(values(r, key))
        T.setdefault(k, r[tfield])
    def chan_of(k):
        if chan == "MODEL_ENTITY":
            m = k[key.index("__model")]
            return (m, k[key.index("entity_id")] if m == "forecast_m3_7d" else "*")
        return k[key.index(chan)] if chan else "*"

    last_live = {}
    for k in L:
        c, t = chan_of(k), T[k]
        last_live[c] = max(last_live.get(c, t), t)
    for c, t in (progress or {}).items():
        last_live[c] = max(last_live.get(c, t), t)
    out = {"live_rows": len(live_rows), "bounded_rows": len(bounded_rows), "identical": 0, "differing_values": [],
           "only_live": [], "only_bounded_tail": [], "only_bounded_unexplained": [], "only_bounded_missing_channel": []}
    for k in sorted(L.keys() | B.keys(), key=str):
        if k in L and k in B:
            if sorted(L[k]) == sorted(B[k]):
                out["identical"] += 1
            else:
                out["differing_values"].append({"key": k, "live": L[k], "bounded": B[k]})
        elif k in L:
            out["only_live"].append(k)
        else:
            c, t = chan_of(k), T[k]
            if c not in last_live:
                out["only_bounded_missing_channel"].append(k)
            else:
                (out["only_bounded_tail"] if t > last_live[c] else out["only_bounded_unexplained"]).append(k)
    spans = [T[k] - last_live[chan_of(k)] for k in out["only_bounded_tail"]]
    out["max_tail_span"] = str(max(spans)) if spans else None  # beklenen: birkaç dakika (live'ın açık kalan ucu)
    out["verdict"] = "IDENTICAL" if not (out["differing_values"] or out["only_live"] or out["only_bounded_unexplained"]
                                         or out["only_bounded_missing_channel"]) else "DIFFERENT"
    return out


def final_candidates(live_rows, bounded_rows):
    """Aday başına state_event_ms'e göre son satır (eşitlikte durum sırası); bounded live'ın ufkuna kadar."""
    rank = {s: i for i, s in enumerate(["PRELIMINARY", "CONFIRMED", "PENDING_VALIDATION", "UNMATCHED", "MATCHED",
                                        "REVISED", "DISCARDED"])}
    horizon = max((r["state_event_ms"] for r in live_rows), default=-1)

    def last(rows):
        best = {}
        for r in rows:
            k = (r["state_event_ms"], rank.get(r["state"], -1))
            if r["candidate_id"] not in best or k > best[r["candidate_id"]][0]:
                best[r["candidate_id"]] = (k, (r["state"], r.get("catalog_event_id")))
        return {c: v[1] for c, v in best.items()}

    L = last(live_rows)
    B = last([r for r in bounded_rows if r["state_event_ms"] <= horizon])
    diff = sorted(c for c in L.keys() | B.keys() if L.get(c) != B.get(c))
    return {"live_horizon_ms": horizon, "candidates": len(L.keys() | B.keys()), "identical": len(L.keys() | B.keys()) - len(diff),
            "differing": [{"candidate_id": c, "live": L.get(c), "bounded": B.get(c)} for c in diff],
            "verdict": "IDENTICAL" if not diff else "DIFFERENT"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("export")
    ap.add_argument("--live", required=True)
    ap.add_argument("--bounded", required=True)
    ap.add_argument("--tables", default=UC1_UC2, help=f"varsayılan UC1+UC2; UC3: {UC3}; UC4: {UC4}")
    ap.add_argument("--json")
    a = ap.parse_args()
    report = {"live_run_id": a.live, "bounded_run_id": a.bounded, "tables": {}}
    tables = a.tables.split(",")
    progress = None
    if "triggers_avro" in tables:
        health = read(a.export, "live", "station_health_avro", a.live)
        progress = {}
        for r in health:
            progress[r["seed_id"]] = max(progress.get(r["seed_id"], -1), r["minute_event_ms"] + 60_000)
    for t in tables:
        key, chan, tfield = TABLES[t]
        live_rows, bounded_rows = read(a.export, "live", t, a.live), read(a.export, "bounded", t, a.bounded)
        report["tables"][t] = compare(live_rows, bounded_rows, key, chan, tfield,
                                      progress if t == "triggers_avro" else None)
        if t == "evaluation_avro" and "labels_avro" in report["tables"]:
            # bir değerlendirme, etiketi ya da tahmini live'ın kuyruğundaysa o da kuyruktur
            r = report["tables"][t]
            tail_labels = {tuple(k) for k in report["tables"]["labels_avro"]["only_bounded_tail"]}
            tail_preds = {tuple(k) for k in report["tables"].get("predictions_avro", {}).get("only_bounded_tail", [])}
            keep = []
            for k in r["only_bounded_unexplained"] + r["only_bounded_missing_channel"]:
                model, ent, ev, lv = k[0], k[2], k[3], k[4]
                if (model, ent, ev, lv) in tail_labels or (model, ent, ev) in tail_preds:
                    r["only_bounded_tail"].append(k)
                else:
                    keep.append(k)
            r["only_bounded_unexplained"], r["only_bounded_missing_channel"] = keep, []
            r["verdict"] = "IDENTICAL" if not (r["differing_values"] or r["only_live"] or keep) else "DIFFERENT"
        if t == "candidates_avro":
            report["tables"]["candidates_final"] = final_candidates(live_rows, bounded_rows)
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
