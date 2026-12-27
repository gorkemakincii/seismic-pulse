"""Distances of the blind-zone towns and of the nearest station, and what the association rule cost the M6.4 alert.

    python results/review-2026-12-27/distances.py

Course data only (cities.csv, stations.csv, final catalog); trigger times from
results/faz6-full-2026-12-05/latency/hive_m64_first_trigger.txt (run f6-lat-m64-L1000).
"""
import math
import os
import re
import sys

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..")
sys.path.insert(0, os.path.join(ROOT, "py"))
import score_fast  # noqa: E402

S = score_fast.scorer
A = os.path.join(os.path.dirname(score_fast.SCORER), "..", "data")
M64_THIRD_TRIGGER_MS = "17:33:56", 108   # third station of the candidate that matched the M6.4 (e0a687d0fee9a89e)


def main():
    cat, sta = S.final_catalog(A), S.stations(A)
    cities = {c["city"]: (float(c["lat"]), float(c["lon"])) for c in S.read_csv(os.path.join(A, "cities.csv"))}
    big = sorted((e for e in cat.values() if e["magnitude"] >= 6.3 and S.ms("2019-07-04T00:00:00Z") <= e["origin_ms"]
                  < S.ms("2019-07-18T00:00:00Z")), key=lambda e: e["origin_ms"])
    for e in big:
        d = {c: S.distance_km(e["lat"], e["lon"], *cities[c]) for c in ("Ridgecrest", "Trona")}
        km, sid = min((S.distance_km(e["lat"], e["lon"], *p), s) for s, p in sta.items())
        print(f"M{e['magnitude']} {e['event_id']}: epicentral km " + ", ".join(f"{c} {v:.1f}" for c, v in d.items())
              + f"; nearest station {sid} {km:.1f} km epicentral, {math.hypot(km, e['depth_km']):.1f} km hypocentral")
    o = big[0]["origin_ms"] % 86_400_000
    txt = open(os.path.join(ROOT, "results/faz6-full-2026-12-05/latency/hive_m64_first_trigger.txt"), encoding="utf-8").read()

    def day_ms(hms, ms):
        h, m, s = map(int, hms.split(":"))
        return (h * 3600 + m * 60 + s) * 1000 + int(ms)

    on = [(day_ms(t, ms) - o, s) for s, t, ms in
          re.findall(r"\| (CI\.\w+)\.\.HHZ\s*\| TRIGGER_ON\s*\| (\S+)\s*\| (\d+)", txt)]
    p = sorted(x for x in on if x[0] > 3000)[:3]     # from the P arrival at the nearest station (CI.CLC) on
    third = day_ms(*M64_THIRD_TRIGGER_MS) - o
    print("M6.4: first three stations after the P arrival " + ", ".join(f"{s} +{t / 1000:.2f} s" for t, s in p))
    print(f"M6.4: third trigger of the candidate that matched +{third / 1000:.2f} s; a candidate opened by {p[0][1]} would have had "
          f"its third at +{p[2][0] / 1000:.2f} s: {(third - p[2][0]) / 1000:.2f} s later")


if __name__ == "__main__":
    main()
