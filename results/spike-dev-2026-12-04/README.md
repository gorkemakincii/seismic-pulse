# Faz 0 spike — Dev tier uçtan uca deneme (2026-12-04)

Ortam: bulut konteyneri (4 CPU, 15 GB), `infra/compose.sh` ile Kafka 4.1 + HDFS 3.4.1 + Hive 4.0.1 + Flink 2.2.1
(JobManager + 1 TaskManager, 4 slot, parallelism 2). Kurs paketi `course-assets-v1` SHA256SUMS: 8020/8020 OK.

Ön testler: `mvn test` (SpikePipelineTest 1/1), `pytest seismohelpers/python/tests` (6/6), `scorer/test_scorer.py` (PASSED).

Girdi: Dev tier (CLC, JRC2, SLA, SRT, TOW2), 2019-07-06 03:00–03:20 UTC, `--speed 60`, jitter yok →
6000 chunk + 14 400 heartbeat (1200 s × 12 partition). Ayrıntı: `producer_replay_log.jsonl` (iki koşunun producer logu).

## Komutlar

```bash
bash infra/compose.sh up -d --build
docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 \
  --create --topic seis.waveform.chunks --partitions 12 --replication-factor 1 --config retention.ms=-1
OUT=hdfs://namenode:8020/seismic/spike/station_minute
infra/flink-run.sh -d -c edu.hpdp.seismicpulse.spike.SpikeJob --mode live --run-id spike-live-2 \
  --idle-ms 600000 --bootstrap kafka:19092 --out $OUT            # live önce başlar, topic boş
python course-assets-v1/course-assets-v1/producers/waveform_producer.py --stations dev \
  --start 2019-07-06T03:00:00Z --end 2019-07-06T03:20:00Z --speed 60 --wall-zero <şimdi+40 s>
infra/flink-run.sh -c edu.hpdp.seismicpulse.spike.SpikeJob --mode bounded --run-id spike-bounded-2 \
  --bootstrap kafka:19092 --out $OUT
docker exec seismic-namenode-1 hdfs dfs -get /seismic/spike /tmp/sx && docker cp seismic-namenode-1:/tmp/sx export/spike
python py/spike_compare.py export/spike/station_minute --live spike-live-2 --bounded spike-bounded-2
```

## Sonuçlar

| Spike maddesi | Sonuç |
|---|---|
| 1. Keyed state taşıyan job | `StationMinuteCounter` (keyBy seed_id) dakika başına chunks/samples üretti: 60 chunk / 6000 örnek (100 Hz). |
| 2. Sessiz partition'da event-time timer | 12 partition'ın 8'inde yalnızca heartbeat var (chunk'lar 3, 5, 8, 11'de; JRC2 ve TOW2 aynı partition'da); live koşu dakikaları kapattı (95 satır). |
| 3. Live = bounded | **Koşu 2 (`--idle-ms 600000`): IDENTICAL** (95/95 ortak satır aynı; 5 satır = live'da henüz kapanmamış son dakika). `compare_run2_idle600s.json` |
| 4a. Flink Avro → Hive | `infra/hive/spike.hql` + sorgu: `hive_query.txt` (dört run, toplamlar compare ile tutarlı). |
| 4b. Parquet TIMESTAMP → Hive 4 | **Denenmedi** — SpikeJob henüz Parquet yazmıyor. |

## Bulgu: varsayılan `--idle-ms 30000` ile live ≠ bounded (koşu 1)

Koşu 1'de live job, producer'dan ~25 s önce başladı. 30 s sonra 12 split'in hepsi idle işaretlendi
(`run1_split_idleness.log`, 16:03:34). Veri gelince split'ler 0,6 s içinde sırayla uyandı. 60× hızda bu
~34 s event-time demek: ilk uyanan partition'lar watermark'ı ilerletti, geç uyananların ilk ~3–4 dakikalık
chunk'ları (840 adet, 4 istasyon) `too late` yan çıkışına düştü. Sonuç: 14 satır yalnızca bounded'da
(`compare_run1_idle30s.json`, verdict DIFFERENT). Bounded'da bu olmaz, çünkü tüm veri baştan hazırdır.

Koşu 2 aynı senaryoyu (live önce, producer 40 s sonra) `--idle-ms 600000` ile tekrarladı: geç chunk yok,
çıktı birebir aynı. Yani fark tamamen idleness'tan geliyor.

Öneri: her partition saniyede bir heartbeat aldığı için idleness'a normal akışta gerek yok. Ya
kapatılmalı/çok büyük tutulmalı (emniyet supabı olarak, raporda belirtilerek), ya da daha sağlam yol
olarak too-late kararı global watermark yerine partition'ın kendi heartbeat'ine dayandırılmalı
(Faz 0 inceleme notu 1).
