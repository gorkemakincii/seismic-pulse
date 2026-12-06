"""Kursun scorer'ı (course-assets-v1/scorer/scorer.py, 1.0.0) — UC2 resmi eşleştirmesi indeksli.

Scorer'ın `official_matches`'i her aday için katalogu (2000–2020, ~800 k olay) en baştan origin > t olana kadar tarar:
14 gün tam tierde ~50 k aday × ~750 k olay ≈ 4·10¹⁰ adım (saatler). Buradaki sürüm aynı çiftleri üretir — yalnız
origin ∈ [t − 30 s, t] aralığındaki olaylara ikili aramayla gider (scorer'ın koşulu 0 ≤ t − origin ≤ 30 000 ms) — ve
aynı tam sıralamayla (score, event_id, candidate_id) aynı açgözlü 1-1 atamayı yapar. Scorer dosyasına dokunulmaz;
modül içe aktarılır, yalnız bu fonksiyon değiştirilir, geri kalan her şey (yükleme, metrikler, JSON) scorer'ındır.

    python py/score_fast.py --export DIR --run-id RUN --uc 1,2,3,4 [--start ISO --end ISO]   # scorer'la aynı argümanlar
    python py/score_fast.py --selftest DIR RUN      # orijinal ↔ indeksli: aynı eşleşmeler (örneklem adaylarla)
"""
import bisect
import importlib.util
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SCORER = os.path.join(HERE, "..", "course-assets-v1", "course-assets-v1", "scorer", "scorer.py")
spec = importlib.util.spec_from_file_location("scorer", SCORER)
scorer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scorer)
original_official_matches = scorer.official_matches

_index = {}


def indexed_official_matches(cands, catalog, sta):
    key = id(catalog)
    if key not in _index:
        evs = sorted(catalog.values(), key=lambda e: e["origin_ms"])
        _index.clear()
        _index[key] = (evs, [e["origin_ms"] for e in evs])
    evs, origins = _index[key]
    pairs = []
    for c in cands.values():
        if c["state"] == "DISCARDED" or not c["stations"]:
            continue
        s = sta.get(c["stations"][0])
        if not s:
            continue
        t = c["first_trigger_event_ms"]
        lo = bisect.bisect_left(origins, t - 30_000)
        hi = bisect.bisect_right(origins, t)
        for e in evs[lo:hi]:
            dt = t - e["origin_ms"]
            d = scorer.distance_km(s[0], s[1], e["lat"], e["lon"])
            if d <= 150:
                pairs.append((dt / 30_000 + d / 150, e["event_id"], c["candidate_id"]))
    pairs.sort()
    ue, uc, m = set(), set(), {}
    for score, e, c in pairs:
        if e not in ue and c not in uc:
            ue.add(e); uc.add(c); m[c] = e
    return m


def selftest(export, run, n=120, seed=0):
    """Ardışık aday blokları (1-1 atama komşulara bağlı olduğundan rastgele tek tek değil, bitişik pencereler)."""
    catalog = scorer.final_catalog(os.path.join(os.path.dirname(SCORER), "..", "data"))
    sta = scorer.stations(os.path.join(os.path.dirname(SCORER), "..", "data"))
    cands = scorer.final_candidates(export, run, scorer.ms("2019-07-04T00:00:00Z"), scorer.ms("2019-07-18T00:00:00Z"))
    ordered = sorted(cands.values(), key=lambda c: c["first_trigger_event_ms"])
    rnd = random.Random(seed)
    for k in range(3):
        i = rnd.randrange(0, max(1, len(ordered) - n))
        block = {c["candidate_id"]: c for c in ordered[i:i + n]}
        a = original_official_matches(block, catalog, sta)
        b = indexed_official_matches(block, catalog, sta)
        print(f"blok {k}: {len(block)} aday, orijinal {len(a)} eşleşme, indeksli {len(b)}, aynı: {a == b}")
        assert a == b


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--selftest":
        selftest(sys.argv[2], sys.argv[3])
    else:
        scorer.official_matches = indexed_official_matches
        scorer.main()
