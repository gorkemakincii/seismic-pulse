"""UC4 gecikme bütçesi (spec §4 UC4 "Timing", §5 "latency budget"): --speed 1 koşusunda M ≥ 6 olayların alarmı
nereden gecikiyor? Eşleştirme kursun scorer'ıyla aynıdır (final_candidates + official_matches).

Her alarm için olay zamanı ekseninde (duvar saati − replay_offset_ms; speed 1'de ikisi aynı ölçek):
  fizik      origin → ilk trigger (P dalgasının ilk istasyona varışı + STA/LTA)
  veri       ilk trigger → 3. istasyonun 3 s P penceresini kapatan chunk'ın kaynağa varışı (P'nin 3. istasyona
             yürümesi + 3 s pencere + chunk süresi 2 s + producer/Kafka)
  bekleme    kaynağa varış → özellik hazır (sıralama tamponu L + heartbeat'li watermark + UC2 ajandası)
  skor       hazır → yayın (model + ML platform; scorer'ın "scoring latency"si)
  toplam     origin → alarm yayını
    python py/latency_budget.py export/seismic RUN... [--json OUT]
"""
import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ASSETS = os.path.join(HERE, "..", "course-assets-v1", "course-assets-v1")
sys.path.insert(0, os.path.join(ASSETS, "scorer"))
import scorer  # noqa: E402


def budget(export, run, catalog, sta, min_mag=6.0):
    runs = scorer.load(export, "experiment_runs", run)
    offset = runs[0]["replay_offset_ms"]
    preds = [r for r in scorer.load(export, "predictions_avro", run) if r.get("model_name") == "eew_magnitude"]
    t0 = min(r["event_ms"] for r in preds) - 3_600_000
    t1 = max(r["event_ms"] for r in preds) + 3_600_000
    cands = scorer.final_candidates(export, run, t0, t1)
    matches = scorer.official_matches(cands, catalog, sta)
    out = []
    for r in preds:
        e = matches.get(r["entity_id"])
        if not e or catalog[e]["magnitude"] < min_mag:
            continue
        o = catalog[e]["origin_ms"]
        arr = r["third_chunk_arrival_wall_ms"] - offset
        ready = r["ready_wall_ms"] - offset
        emit = r["emitted_wall_ms"] - offset
        out.append({"event": f"M{catalog[e]['magnitude']} {e}", "prediction": round(r["prediction"], 2),
                    "alerted": r["alerted"],
                    "s": {"fizik_origin_to_first_trigger": (r["event_ms"] - o) / 1000,
                          "veri_first_trigger_to_3rd_chunk_arrival": (arr - r["event_ms"]) / 1000,
                          "bekleme_arrival_to_ready": (ready - arr) / 1000,
                          "skor_ready_to_emit": (emit - ready) / 1000,
                          "toplam_origin_to_alert": (emit - o) / 1000}})
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("export")
    ap.add_argument("runs", nargs="+")
    ap.add_argument("--json")
    a = ap.parse_args()
    catalog = scorer.final_catalog(os.path.join(ASSETS, "data"))
    sta = scorer.stations(os.path.join(ASSETS, "data"))
    res = {run: budget(a.export, run, catalog, sta) for run in a.runs}
    for run, rows in res.items():
        for b in rows:
            print(run, b["event"], b["prediction"], b["alerted"], {k: round(v, 2) for k, v in b["s"].items()})
    if a.json:
        with open(a.json, "w", encoding="utf-8") as f:
            json.dump(res, f, indent=1)


if __name__ == "__main__":
    main()
