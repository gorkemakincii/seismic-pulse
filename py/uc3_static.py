"""UC3 statik hücre dosyası (feature_version f1): features/f1/cell_rates.csv.

Her 0,5° hücre için (kursun regions.geojson'ı, güneybatı köşe kimliği):
  fault_km           regions.geojson'dan (CGS Quaternary faults)
  lambda_m3_per_day  2000-01-01 ≤ origin < 2018-01-01, M ≥ 3 olay sayısı / gün   → base-rate 1 − exp(−7λ)
  weekly_avg_m15     aynı dönemde M ≥ 1,5 olay sayısı / hafta                      → rate_ratio_7d = n_7d / bu
Katalog: catalog_feed.csv'de her olayın son sürümü (eğitim dönemi 2000–2017, spec §2.3; test yılları kullanılmaz).

    python py/uc3_static.py [--assets course-assets-v1/course-assets-v1/data] [--out features/f1/cell_rates.csv]
"""
import argparse
import csv
import json
import os
from datetime import datetime, timezone

T0 = datetime(2000, 1, 1, tzinfo=timezone.utc)
T1 = datetime(2018, 1, 1, tzinfo=timezone.utc)


def ms(s):
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


def cell_id(lat, lon):
    """Scorer'la aynı ızgara (scorer.cell_id)."""
    if not (32.0 <= lat < 37.0 and -121.0 <= lon < -114.0):
        return None
    return f"{32.0 + int((lat - 32.0) // 0.5) * 0.5:.1f}_{-121.0 + int((lon + 121.0) // 0.5) * 0.5:.1f}"


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("--assets", default=os.path.join(here, "..", "course-assets-v1", "course-assets-v1", "data"))
    ap.add_argument("--out", default=os.path.join(here, "..", "features", "f1", "cell_rates.csv"))
    a = ap.parse_args()
    cells = {f["properties"]["region_cell"]: f["properties"]["fault_km"]
             for f in json.load(open(os.path.join(a.assets, "regions.geojson")))["features"]}
    final = {}
    for r in csv.DictReader(open(os.path.join(a.assets, "catalog_feed.csv"))):
        if r["is_slot_tick"] == "true":
            continue
        v = int(r["version"])
        if r["event_id"] not in final or v >= final[r["event_id"]][0]:
            final[r["event_id"]] = (v, ms(r["origin_time"]), float(r["lat"]), float(r["lon"]), float(r["magnitude"]))
    t0, t1 = T0.timestamp() * 1000, T1.timestamp() * 1000
    days = (t1 - t0) / 86_400_000
    m3 = dict.fromkeys(cells, 0)
    m15 = dict.fromkeys(cells, 0)
    for v, origin, lat, lon, mag in final.values():
        c = cell_id(lat, lon)
        if c is None or not (t0 <= origin < t1):
            continue
        if mag >= 3.0:
            m3[c] += 1
        if mag >= 1.5:
            m15[c] += 1
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    with open(a.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["region_cell", "fault_km", "lambda_m3_per_day", "weekly_avg_m15", "n_m3_2000_2017", "n_m15_2000_2017"])
        for c in sorted(cells):
            w.writerow([c, cells[c], repr(m3[c] / days), repr(m15[c] / (days / 7)), m3[c], m15[c]])
    print(f"{len(cells)} hücre → {a.out}; M≥3 olay {sum(m3.values())}, M≥1,5 olay {sum(m15.values())}, {days:.0f} gün")


if __name__ == "__main__":
    main()
