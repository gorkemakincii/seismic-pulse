"""Kursun referans producer'larını başka bir topic'e çalıştırır (kurs kodu değişmez; SHA256SUMS geçerli kalır).

Kanonik replay set `seis.waveform.chunks` / `seis.catalog.feed`'de bir kez basılır ve saklanır (spec §3.3). Deney koşuları
(`--speed 1` gecikme pencereleri, jitter, katalog geçmişi) kanonik topic'i kirletmesin diye ayrı topic'lere yazılır;
mesaj biçimi, anahtarlar, timestamp'ler ve heartbeat'ler kursun producer'ıyla birebir aynıdır (aynı fonksiyon çalışır).
replay_log.jsonl satırına topic adı da eklenir (infra/run-job.sh replay_offset_ms'i buradan okur).

    python py/produce_to.py waveform seis.lat.m71.chunks --stations all --start ... --end ... --speed 1 --wall-zero MS
    python py/produce_to.py catalog  seis.catalog.history --start 2000-01-01T00:00:00Z --end 2020-01-15T00:00:00Z --speed max
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
PRODUCERS = os.path.join(HERE, "..", "course-assets-v1", "course-assets-v1", "producers")
sys.path.insert(0, PRODUCERS)


class TieBreakHeap:
    """Kurs producer'ının heap'i (send_ms, start_ms, seed, chunk) dörtlüleri tutar. Örtüşen (overlap) bir dosyada aynı
    istasyonun aynı başlangıçlı iki chunk'ı ilk üç alanda eşit olur ve Python dict'leri karşılaştırmaya çalışıp
    TypeError ile çöker (14 günlük tam tier, 2019-07-15 civarı). Eşitlik ekleme sırasıyla bozulur; gönderim sırası
    (send_ms, start_ms, seed) aynı kalır, ikizler eklendikleri sırayla gider (UC1 tekrarı sayar ve atar)."""

    def __init__(self):
        import heapq
        import itertools
        self._h, self._n = heapq, itertools.count()

    def heappush(self, heap, item):
        self._h.heappush(heap, _Entry(item, next(self._n)))

    def heappop(self, heap):
        return self._h.heappop(heap).item


class _Entry(tuple):
    """(send_ms, start_ms, seed, sıra) ile sıralanır; [0] erişimi (pending[0][0]) send_ms'i verir."""

    def __new__(cls, item, n):
        e = super().__new__(cls, (item[0], item[1], item[2], n))
        e.item = item
        return e


def main():
    if len(sys.argv) < 3 or sys.argv[1] not in ("waveform", "catalog"):
        raise SystemExit(__doc__)
    kind, topic = sys.argv[1], sys.argv[2]
    sys.argv = [f"{kind}_producer.py"] + sys.argv[3:]
    import replay
    mod = __import__(f"{kind}_producer")
    mod.TOPIC = topic
    if kind == "waveform":
        mod.heapq = TieBreakHeap()
    orig = replay.log_once

    def log_once(a, record):  # topic'i log satırına ekle
        orig(a, {**record, "topic": topic})

    mod.log_once = log_once
    mod.main()


if __name__ == "__main__":
    main()
