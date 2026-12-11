"""Deney 1'in karşılaştırıcısı (py/reconcile.py): farkların sınıflandırması ve son aday durumları."""
import reconcile as rc

KEY, CHAN, T = ("seed_id", "kind", "trigger_event_ms"), "seed_id", "trigger_event_ms"


def trig(seed, t, ratio=5.0, wall=0):
    return {"run_id": "x", "seed_id": seed, "kind": "TRIGGER_ON", "trigger_event_ms": t, "peak_ratio": ratio,
            "emitted_wall_ms": wall}


def test_identical_ignores_wall_clock_file_order_and_run_id():
    live = [trig("A", 1, wall=111), trig("B", 2, wall=222)]
    bounded = [dict(trig("B", 2, wall=9), run_id="y"), dict(trig("A", 1, wall=8), run_id="y")]
    out = rc.compare(live, bounded, KEY, CHAN, T)
    assert out["verdict"] == "IDENTICAL" and out["identical"] == 2


def test_every_difference_is_classified():
    live = [trig("A", 10), trig("A", 20, ratio=6.0), trig("A", 30), trig("A", 50)]
    bounded = [trig("A", 10), trig("A", 20, ratio=6.5),       # aynı anahtar, farklı değer
               trig("A", 40),                                  # live'ın bu kanaldaki son zamanından (50) önce: açıklanamaz
               trig("A", 50),
               trig("A", 60),                                  # sonra: live'ın açık ucu (kuyruk)
               trig("C", 5)]                                   # live'da hiç olmayan kanal
    out = rc.compare(live, bounded, KEY, CHAN, T)
    assert [d["key"][2] for d in out["differing_values"]] == [20]
    assert out["only_live"] == [("A", "TRIGGER_ON", 30)]
    assert out["only_bounded_unexplained"] == [("A", "TRIGGER_ON", 40)]
    assert out["only_bounded_tail"] == [("A", "TRIGGER_ON", 60)]
    assert out["only_bounded_missing_channel"] == [("C", "TRIGGER_ON", 5)]
    assert out["max_tail_span"] == "10"
    assert out["verdict"] == "DIFFERENT"


def test_progress_moves_the_live_horizon():
    """Kanalın son health dakikası live'ın ilerlediğini gösterir: ondan önceki eksik satır kuyruk sayılmaz."""
    out = rc.compare([trig("A", 10)], [trig("A", 10), trig("A", 30)], KEY, CHAN, T, progress={"A": 100})
    assert out["only_bounded_unexplained"] == [("A", "TRIGGER_ON", 30)] and out["only_bounded_tail"] == []


def test_avro_map_equals_parquet_key_value_list_and_nan_equals_nan():
    key = ("__model", "entity_id", "event_ms")
    live = [{"__model": "m", "entity_id": "e", "event_ms": 1, "features": {"b": 2.0, "a": 1.0000000000001},
             "baseline": float("nan")}]
    bounded = [{"__model": "m", "entity_id": "e", "event_ms": 1, "features": [("a", 1.0), ("b", 2.0)],
                "baseline": float("nan")}]
    assert rc.compare(live, bounded, key, "MODEL_ENTITY", "event_ms")["verdict"] == "IDENTICAL"


def test_multiset_rows_with_the_same_key():
    """station_health'in düzeltme satırları aynı anahtarla gelebilir: çoklu küme olarak karşılaştırılır."""
    key = ("seed_id", "minute_event_ms")
    h = lambda c: {"seed_id": "A", "minute_event_ms": 0, "chunks": c}
    assert rc.compare([h(30), h(1)], [h(1), h(30)], key, "seed_id", "minute_event_ms")["verdict"] == "IDENTICAL"
    assert rc.compare([h(30), h(1)], [h(30)], key, "seed_id", "minute_event_ms")["verdict"] == "DIFFERENT"


def test_final_candidate_state_up_to_the_live_horizon():
    c = lambda cid, st, t, ev=None: {"candidate_id": cid, "state": st, "state_event_ms": t, "catalog_event_id": ev}
    live = [c("x", "PRELIMINARY", 1), c("x", "PENDING_VALIDATION", 15), c("y", "PRELIMINARY", 20),
            c("y", "MATCHED", 20, "e1")]                         # aynı zamanda: durum sırası belirler
    bounded = live + [c("x", "UNMATCHED", 90_000)]             # live ufkundan (20) sonra: sayılmaz
    out = rc.final_candidates(live, bounded)
    assert out["verdict"] == "IDENTICAL" and out["live_horizon_ms"] == 20
    out = rc.final_candidates(live, live[:-1] + [c("y", "MATCHED", 20, "e2")])
    assert out["verdict"] == "DIFFERENT" and out["differing"][0]["candidate_id"] == "y"
