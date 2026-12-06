"""UC4 alarmlarının dökümü: kursun scorer'ının isabet / yanlış alarm kararını aynen tekrarlar ve yanlış alarmları nedene
göre ayırır (eşleşmemiş aday; M < 4 olayla eşleşen; M ≥ 4 olayla eşleşen ama aday DISCARDED).

Scorer'ın kendisi kullanılır (score_fast: indeksli ama eşdeğer resmi eşleştirme); bu araç yalnız sayımı ayrıntılandırır,
toplamlar scorer JSON'undaki hits / false_alarms ile aynı olmalıdır (kontrol edilir).

    python py/uc4_alarm_breakdown.py EXPORT RUN_ID START END
"""
import collections
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import score_fast  # noqa: E402

sc = score_fast.scorer
sc.official_matches = score_fast.indexed_official_matches


def main(export, run, start, end):
    assets = os.path.join(os.path.dirname(score_fast.SCORER), "..", "data")
    t0, t1 = sc.ms(start), sc.ms(end)
    catalog = sc.final_catalog(assets)
    sta = sc.stations(assets)
    _, cands, matches = sc.uc2(export, assets, run, t0, t1, catalog, sta)
    preds = [r for r in sc.load(export, "predictions_avro", run)
             if r.get("model_name") == "eew_magnitude" and t0 <= r["event_ms"] < t1]
    out = {}
    for mv in sorted({r.get("model_version", "?") for r in preds}):
        hits, kinds, mags = set(), collections.Counter(), collections.defaultdict(list)
        for r in preds:
            if r.get("model_version", "?") != mv or not r.get("alerted"):
                continue
            e = matches.get(r["entity_id"])
            state = cands.get(r["entity_id"], {}).get("state")
            if e and catalog[e]["magnitude"] >= 4.0 and state != "DISCARDED":
                hits.add(e)
            elif not e:
                kinds["unmatched_candidate"] += 1
                kinds[f"unmatched_candidate_state_{state}"] += 1
            elif catalog[e]["magnitude"] < 4.0:
                kinds["matched_event_below_m4"] += 1
                mags["matched_event_below_m4"].append(catalog[e]["magnitude"])
            else:
                kinds["matched_m4plus_but_discarded"] += 1
                mags["matched_m4plus_but_discarded"].append(catalog[e]["magnitude"])
        fa = kinds["unmatched_candidate"] + kinds["matched_event_below_m4"] + kinds["matched_m4plus_but_discarded"]
        out[mv] = {"hits": len(hits), "false_alarms": fa, "breakdown": dict(kinds),
                   "magnitude_range": {k: [min(v), max(v)] for k, v in mags.items()}}
    json.dump({"run_id": run, "window": [start, end], **out}, sys.stdout, indent=1)
    print()


if __name__ == "__main__":
    main(*sys.argv[1:5])
