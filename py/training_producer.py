"""UC4 eğitim topic'i: kursun training window'larını (2010–2018, P − 60 s … P + 10 s) seis.waveform.chunks ile aynı
biçimde ayrı bir topic'e basar (spec §4 UC4: "replay each event's training windows ... through the same UC1 + UC2 code
as a small bounded run").

Mesaj biçimi ve sırası kursun waveform_producer'ıyla aynı (seismohelpers.miniseed_to_chunks, anahtar = SEED id,
Kafka timestamp = chunk başlangıcı, chunk bitişinde gönderilir, her event-saniyesinde her partition'a heartbeat,
aynı andaki heartbeat chunk'tan önce). Kursun replay.Sink'i kullanılır. Heartbeat'ler yalnız olayların etkin
aralıklarında (ilk pencere başı … son pencere sonu + kuyruk); zamanda örtüşen olaylar birleştirilir ve aynı kanalın
örtüşen pencerelerinden gelen aynı chunk bir kez basılır. Olaylar arası aylarca boşluk UC1'de sıfırlama + 30 s ısınma
olur; pencerelerin 60 s'lik ön payı bunu karşılar.

    python py/training_producer.py [--topic seis.training.chunks] [--bootstrap localhost:9092] [--out dry.jsonl]
"""
import argparse
import csv
import json
import os
import sys
import time
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
ASSETS = os.path.join(HERE, "..", "course-assets-v1", "course-assets-v1")
sys.path.insert(0, os.path.join(ASSETS, "seismohelpers", "python"))
sys.path.insert(0, os.path.join(ASSETS, "producers"))
import seismohelpers as sh  # noqa: E402
from replay import Sink  # noqa: E402

PARTITIONS = 12


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default="seis.training.chunks")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--out", help="Kafka yerine JSON satırları (deneme)")
    ap.add_argument("--tail-s", type=int, default=20, help="son pencereden sonra heartbeat süresi")
    ap.add_argument("--log", default=os.path.join(HERE, "..", "replay_log.jsonl"))
    a = ap.parse_args()

    rows = [r for r in csv.DictReader(open(os.path.join(ASSETS, "data", "training_windows", "index.csv")))
            if r["status"] == "ok"]
    by_event = defaultdict(list)
    for r in rows:
        by_event[r["event_id"]].append(r)
    spans = sorted((min(int(r["window_start_ms"]) for r in rs), max(int(r["window_end_ms"]) for r in rs), e)
                   for e, rs in by_event.items())
    clusters = []  # örtüşen olay aralıkları birleşir
    for lo, hi, e in spans:
        hi += a.tail_s * 1000
        if clusters and lo <= clusters[-1][1]:
            clusters[-1][1] = max(clusters[-1][1], hi)
            clusters[-1][2].append(e)
        else:
            clusters.append([lo, hi, [e]])

    sink = Sink(argparse.Namespace(bootstrap=a.bootstrap, out=a.out), a.topic, PARTITIONS)
    t_start = time.time()
    chunks = dup = 0
    for lo, hi, events in clusters:
        pending = {}
        for e in events:
            for r in by_event[e]:
                ws, we = int(r["window_start_ms"]), int(r["window_end_ms"])
                for c in sh.miniseed_to_chunks(os.path.join(ASSETS, "data", r["path"])):
                    if not (ws <= c["start_event_ms"] < we):
                        continue
                    k = (c["seed_id"], c["start_event_ms"])
                    if k in pending:
                        dup += 1
                        continue
                    end = c["start_event_ms"] + int(round(len(c["samples"]) * 1000 / c["sampling_rate"]))
                    pending[k] = (end, c["start_event_ms"], c["seed_id"], c)
        next_hb = (lo // 1000) * 1000 + 1000
        for end, start, seed, c in sorted(pending.values(), key=lambda x: x[:3]):
            while next_hb <= end:
                sink.heartbeat(next_hb)
                next_hb += 1000
            sink.send(seed, c, start)
            chunks += 1
        while next_hb <= hi:
            sink.heartbeat(next_hb)
            next_hb += 1000
    sink.close()
    log = {"producer": "training", "topic": a.topic, "events": len(by_event), "windows": len(rows),
           "clusters": len(clusters), "chunks": chunks, "duplicate_chunks_skipped": dup, "messages": sink.n,
           "seconds": round(time.time() - t_start, 1)}
    with open(a.log, "a") as f:
        f.write(json.dumps(log) + "\n")
    print(json.dumps(log))


if __name__ == "__main__":
    main()
