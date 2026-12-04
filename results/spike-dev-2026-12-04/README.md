# Faz 0 spike — Dev tier uçtan uca deneme (2026-12-04)

Ortam: bulut konteyneri (4 CPU, 15 GB), `infra/compose.sh` ile Kafka 4.1 + HDFS 3.4.1 + Hive 4.0.1 + Flink 2.2.1
(JobManager + 1 TaskManager, 4 slot, parallelism 2). Kurs paketi `course-assets-v1` SHA256SUMS: 8020/8020 OK.

Ön testler:
- `mvn test`: SpikePipelineTest 2/2, CourseVectorTest 1/1 (kursun Java helper'ları test vektörlerini ve STP fixture'ını üretiyor: `ALL TEST VECTORS PASS`).
- `pytest seismohelpers/python/tests` 6/6, `scorer/test_scorer.py` PASSED.

Girdi: Dev tier (CLC, JRC2, SLA, SRT, TOW2), 2019-07-06 03:00–03:20 UTC, `--speed 60`. Her senaryoda live job
producer'dan ~40 s önce başlar (gerçek kullanım sırası). Producer logları: `producer_replay_log.jsonl`.

| Senaryo | Girdi | Live run_id | Bounded run_id |
|---|---|---|---|
| j0 | kanonik, `--jitter 0` | `spike-live-j0` | `spike-bounded-j0` |
| j5 | `--jitter 5` (L = 1 s) | `spike-live-j5` | `spike-bounded-j5` |

## Komutlar

```bash
bash infra/compose.sh up -d --build
docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 \
  --create --topic seis.waveform.chunks --partitions 12 --replication-factor 1 --config retention.ms=-1
OUT=hdfs://namenode:8020/seismic/spike
infra/flink-run.sh -d -c edu.hpdp.seismicpulse.spike.SpikeJob --mode live --run-id spike-live-j0 \
  --bootstrap kafka:19092 --out $OUT                      # Avro → $OUT/station_minute
python course-assets-v1/course-assets-v1/producers/waveform_producer.py --stations dev \
  --start 2019-07-06T03:00:00Z --end 2019-07-06T03:20:00Z --speed 60 --jitter 0 --wall-zero <şimdi+40 s>
infra/flink-run.sh -c edu.hpdp.seismicpulse.spike.SpikeJob --mode bounded --run-id spike-bounded-j0 \
  --bootstrap kafka:19092 --out $OUT                      # Parquet → $OUT/station_minute_pq
# live'ın bir checkpoint daha (60 s) tamamlamasını bekle, sonra iptal et
docker exec seismic-namenode-1 hdfs dfs -get /seismic/spike /tmp/sx && docker cp seismic-namenode-1:/tmp/sx export/spike
python py/spike_compare.py export/spike --live spike-live-j0 --bounded spike-bounded-j0
# Hive: infra/hive/spike.hql + hive_query.txt'teki sorgular
```

## Sonuçlar

| Spike maddesi | Sonuç |
|---|---|
| 1. Keyed state | `PartitionClock` (keyBy partition) ve `StationMinuteCounter` (keyBy seed_id) keyed state taşıyor; istasyon başına dakikada 6000 örnek (100 Hz). |
| 2. Sessiz partition'da event-time timer | 12 partition'ın 8'inde yalnızca heartbeat var (chunk'lar 3, 5, 8, 11'de; JRC2 ve TOW2 aynı partition'da). Dakika timer'ları bu partition'ların heartbeat'leriyle ilerleyen watermark'la ateşlendi. `withIdleness` varsayılan olarak kapalı (aşağıya bakın). |
| 3. Live = bounded | **j0: IDENTICAL** (95/95; 5 satır = live'da henüz kapanmamış son dakika). **j5: IDENTICAL** (100/100; geç kalan 4135 chunk'ın kümesi iki koşuda da aynı). `compare_j0.json`, `compare_j5.json` |
| 4a. Flink Avro → Hive | `spike_station_minute_avro` okunuyor (`hive_query.txt`). |
| 4b. Flink Parquet TIMESTAMP → Hive 4 | `spike_station_minute_pq.minute_ts` (Avro `timestamp-millis` → Parquet INT64 TIMESTAMP(MILLIS, UTC)) Hive'da `2019-07-06 03:00:00.0` olarak okunuyor. Hive'da live Avro ile bounded Parquet birleştirmesi: eşi olmayan live satırı 0. |

## Düzeltilen bulgu: live ≠ bounded (önceki sürüm, `before-fix/`)

İlk denemede "too late" kararı keyed operatörde global watermark'a (tüm partition'ların minimumu) göre
veriliyordu ve `withIdleness(30 s)` açıktı. Live job producer'dan ~25 s önce başladığı için 12 split'in hepsi
idle işaretlendi (`before-fix/run1_split_idleness.log`). Veri gelince split'ler 0,6 s içinde sırayla uyandı
(60× hızda ~34 s event-time). İlk uyananlar watermark'ı ilerletti, geç uyananların 840 chunk'ı geç sayıldı,
14 dakika satırı yalnızca bounded'da çıktı (`before-fix/compare_run1_idle30s.json`). `--idle-ms 600000` ile
fark kayboldu (`before-fix/compare_run2_idle600s.json`), yani fark tamamen idleness'tan geliyordu.

Aynı kök neden (global watermark'ın okuma hızına bağlı olması) jitter'li girdide idleness olmadan da
görülebilirdi: bounded koşuda partition'lar farklı hızlarda okunur.

Düzeltme (`flink-job/.../common/PartitionClock.java`):
- Geç kararı `keyBy(partition)` operatöründe, partition'ın **kendi** saatiyle verilir. Formül kaynaktaki
  watermark üreteciyle aynıdır: son heartbeat'te görülen en büyük zaman − L − 1. Karar yalnızca o partition'ın
  offset sırasına bağlıdır; diğer partition'ların hızı, parallelism ve live/bounded farkı etkilemez.
- Dakika timer'ı `dakika sonu + 2 s − 1`'de ateşlenir. Zamanında gelen bir chunk'ın bitişi watermark'tan
  büyüktür ve en fazla 2 s sürer, dolayısıyla dakikası açıktır. Bu yine de ihlal edilirse chunk
  `station_minute_closed/` yan çıkışına yazılır ve karşılaştırmada fark sayılır (iki senaryoda da 0).
- `withIdleness` varsayılan olarak kapalı (`--idle-ms 0`). Her partition saniyede bir heartbeat aldığı için
  sessiz partition'lar da watermark'ı taşır. Bayrak, heartbeat'i kesilen bir partition için emniyet supabı
  olarak duruyor. Duvar saatine bağlı olduğu için açıldığında belirleyiciliği bozabilir; raporda böyle anlatılmalı.

## Kurs paketine dair gözlemler

- `seismohelpers.miniseed_to_chunks` 2 s'lik chunk yerine **199 örnek + 1 örnek** üretiyor. Dev tier'in 5
  istasyonunun hepsinde örnekler 2 s ızgarasından 8 ms kaymış (ilk chunk'lar `+8 ms`, `+1998 ms`, `+2008 ms`…).
  `boundary − t = 2 ms < 10 ms` olduğu için tek örneklik bir parça çıkıyor. Mesaj sayısı spec'teki tahminin
  (~24 M) yaklaşık iki katı olur. Spike bu parçaları sorunsuz sayıyor. UC1'de parçalar bitişik olduğu için
  boşluk sayılmamalı (fixture testleri bunu da kapsamalı); sağlık sayımları ("chunks") ve gecikme bütçesi
  buna göre yorumlanmalı. Hocaya sorulmalı.
- Zip dosyaları `0600` izniyle saklıyor; Linux'ta Hive açılmıyor. `infra/compose.sh` izinleri düzeltiyor.
