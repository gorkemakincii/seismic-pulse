"""py/score_fast.py: 14 günlük skorlamada kullanılan indeksli resmi eşleştirme, kursun scorer'ının
official_matches'iyle aynı eşleşmeleri vermeli (aynı koşullar, aynı sıralama, aynı açgözlü 1-1 atama)."""
import os
import random

import pytest


COURSE = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "course-assets-v1", "course-assets-v1"))

pytestmark = pytest.mark.skipif(not os.path.exists(os.path.join(COURSE, "scorer", "scorer.py")),
                                reason="course-assets-v1 açılmamış")


def synthetic(seed, n_ev=400, n_c=500):
    r = random.Random(seed)
    sta = {f"S{i}": (35.0 + r.random() * 1.5, -118.5 + r.random() * 1.5) for i in range(8)}
    t0 = 1_562_382_000_000
    catalog = {}
    for i in range(n_ev):
        o = t0 + r.randrange(0, 3_600_000)
        if i % 25 == 0 and catalog:      # aynı origin (eşit skor → event_id / candidate_id sıralaması)
            o = next(iter(catalog.values()))["origin_ms"]
        catalog[f"ev{i:04d}"] = {"event_id": f"ev{i:04d}", "origin_ms": o, "lat": 34.5 + r.random() * 2.5,
                                 "lon": -119 + r.random() * 2.5}
    evs = list(catalog.values())
    cands = {}
    for i in range(n_c):
        e = r.choice(evs)
        t = e["origin_ms"] + r.choice([0, 30_000, 30_001, r.randrange(0, 40_000), -1])   # sınırlar dahil
        st = r.choice(["PRELIMINARY", "CONFIRMED", "PENDING_VALIDATION", "MATCHED", "DISCARDED"])
        stations = [] if i % 50 == 0 else [r.choice(list(sta) + ["XX"])]               # boş ve bilinmeyen istasyon
        cands[f"c{i:04d}"] = {"candidate_id": f"c{i:04d}", "state": st, "first_trigger_event_ms": t, "stations": stations}
    return cands, catalog, sta


@pytest.mark.parametrize("seed", range(6))
def test_indexed_matches_equal_the_course_scorer(seed):
    import score_fast
    cands, catalog, sta = synthetic(seed)
    want = score_fast.original_official_matches(cands, catalog, sta)
    got = score_fast.indexed_official_matches(cands, catalog, sta)
    assert got == want
    assert len(want) > 50
