"""miniSEED günlük dosyalarını s3://scedc-pds'ten (HTTPS) önceden indirir.

Producer ile aynı dosya adlandırması (S3 anahtarının basename'i) kullanılır, böylece
`waveform_producer.py --cache cache/waveforms` indirme yapmadan okur.
Dev tier istasyonları önce iner. Yarım kalan dosyalar (.part) yeniden indirilir; biten atlanır.

    python scripts/prefetch_waveforms.py [--assets DIR] [--cache DIR] [--dev-only] [--dates 2019-07-04,2019-07-06]
"""
import argparse
import csv
import os
import sys
import time
import urllib.request

S3 = "https://scedc-pds.s3.us-west-2.amazonaws.com"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--assets", default=os.path.join(ROOT, "course-assets-v1", "course-assets-v1", "data"))
    ap.add_argument("--cache", default=os.path.join(ROOT, "cache", "waveforms"))
    ap.add_argument("--dev-only", action="store_true")
    ap.add_argument("--dates", help="yalnız bu günler (virgülle, YYYY-MM-DD), ör. iki --speed 1 penceresi için")
    a = ap.parse_args()

    with open(os.path.join(a.assets, "stations.csv"), newline="") as f:
        dev = {r["seed_id"] for r in csv.DictReader(f) if r["dev_tier"] == "yes"}
    with open(os.path.join(a.assets, "manifest.csv"), newline="") as f:
        rows = [r for r in csv.DictReader(f) if r["status"] != "missing"]
    rows.sort(key=lambda r: (r["seed_id"] not in dev, r["date"], r["seed_id"]))
    if a.dev_only:
        rows = [r for r in rows if r["seed_id"] in dev]
    if a.dates:
        rows = [r for r in rows if r["date"] in set(a.dates.split(","))]

    os.makedirs(a.cache, exist_ok=True)
    done = skipped = failed = 0
    total_bytes = 0
    t0 = time.time()
    for i, r in enumerate(rows, 1):
        path = os.path.join(a.cache, os.path.basename(r["s3_key"]))
        if os.path.exists(path):
            skipped += 1
            continue
        for attempt in range(3):
            try:
                urllib.request.urlretrieve(f"{S3}/{r['s3_key']}", path + ".part")
                os.replace(path + ".part", path)
                total_bytes += os.path.getsize(path)
                done += 1
                break
            except Exception as e:  # ağ hatası: kısa bekle, yeniden dene
                print(f"retry {attempt + 1} {r['s3_key']}: {e}", file=sys.stderr, flush=True)
                time.sleep(5 * (attempt + 1))
        else:
            failed += 1
        if i % 20 == 0 or i == len(rows):
            mb = total_bytes / 1e6
            print(f"{i}/{len(rows)} indirildi={done} atlandı={skipped} hata={failed} "
                  f"{mb:.0f} MB {mb / max(1, time.time() - t0):.1f} MB/s", flush=True)
    print("BİTTİ" if failed == 0 else f"BİTTİ, {failed} dosya indirilemedi", flush=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
