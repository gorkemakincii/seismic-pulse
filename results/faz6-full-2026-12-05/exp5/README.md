# Deney 5 — performans (spec §5, Robustness)

Makine: tek Windows 11 dizüstü, Docker Desktop (20 çekirdek, 15,5 GB VM); Flink 1 TaskManager × 4 slot, Kafka tek
broker, HDFS tek datanode. Sayılar bu ortama aittir; küme ölçeklemesi değil, aynı makinede paralellik etkisi.

## 1. 14 günün bounded throughput'u, parallelism 1 / 2 / 4 (12 partition)

Girdi: kanonik `seis.waveform.chunks` (2019-07-04 → 07-18, tam tier 40 istasyon, 44 786 249 chunk + heartbeat =
**59 301 449 mesaj**) ve `seis.catalog.feed`; UC1–UC4 + ML platformu (forecast_m3_7d v1, eew_magnitude v1), Parquet çıktı.
Süre `experiment_runs.start_time → end_time` (job başlangıcından son commit'e; `exp1/experiment_runs.txt`).

```bash
PARALLELISM=1 bash infra/run-job.sh bounded f6-bounded14-p1 --uc 1,2,3,4 --model-versions forecast_m3_7d=v1,eew_magnitude=v1 \
     --start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z        # aynı biçimde p2, p4
```

| run_id | parallelism | süre | mesaj/s | chunk/s | gerçek zamanın katı |
|---|---|---|---|---|---|
| f6-bounded14-p1 | 1 | 318 s | 186 483 | 140 837 | 3 804× |
| f6-bounded14-p2 | 2 | 217 s | 273 279 | 206 388 | 5 574× |
| f6-bounded14-p4 | 4 | 188 s | 315 433 | 238 225 | 6 434× |

- **Ölçekleme alt-doğrusal:** p1 → p2 1,47×, p2 → p4 1,15×. Paralelleşen kısım UC1'dir (kaynak, partition saati,
  istasyon operatörü: `keyBy(partition)` / `keyBy(seed_id)`). UC2, UC3 ve UC4 tasarım gereği **tek anahtarlı, paralellik
  1** operatörlerdir (bütün istasyonların trigger'larını tek bir olay-zamanı ajandasında birleştirir) — Amdahl sınırı.
  p4'te ayrıca 4 slotun tamamı aynı TaskManager'da Kafka, HDFS ve Hive konteynerleriyle aynı CPU'yu paylaşır.
- **Paralellik sonucu değiştirmez:** üç koşu Hive'da birebir aynı (`exp1/hive_parallelism_equal.txt`): trigger
  841 176 / 841 176 / 841 176, aday durum satırı 182 908 × 3 (p1 ↔ p2 ve p4 ↔ p2 tam dış birleşim farkı 0), tahmin
  sayısı ve tahmin toplamı aynı (eew 50 561 / 133 464,162256; forecast 126 000 / 2 243,118603). UC2 geç girdi 0
  (`result.uc2_late_items`).
- Live 14 gün (`f6-live14b-v1`, `--speed max`) producer hızıyla sınırlıydı: producer 59,3 M mesajı ~96 dk'da yazdı
  (~10 240 mesaj/s, Python + JSON); job lag'i producer bittikten 36 s sonra 0'a indi (`../exp1/chain.log`; ara kontrollerin lag değerleri kaydedilmedi).

## 2. Gecikme, iki `--speed 1` penceresi

`../latency/README.md` (scorer + gecikme bütçesi). Özet, eew_magnitude v1, parallelism 1:

| run_id | scoring p50 / p95 (ms) | uçtan uca p50 / p95 (ms) | M ≥ 6 alarmı origin'den sonra |
|---|---|---|---|
| f6-lat-m64-L1000 | 97 / 116 | 1 163 / 2 165 | 13,1 s |
| f6-lat-m64-L5000 | 94 / 122 | 5 173 / 6 126 | 17,2 s |
| f6-lat-m71-L1000 | 102 / 122 | 1 162 / 2 137 | 8,2 s |
| f6-lat-m71-L5000 | 100 / 119 | 5 159 / 6 143 | 12,2 s |

## 3. Avro (live) ↔ Parquet (bounded): HDFS bayt ve bir sorgunun süresi

`bash scripts/exp5_formats.sh f6-live14b-v1 f6-bounded14-p2 3` (`run.log`, `run_bytes.txt`, `query_times.txt`).

**Aynı mantıksal veri, koşuya ait dosyalar** (Hive `INPUT__FILE__NAME` ile bulunan dosyaların `hdfs dfs -du` toplamı):

| Tablo | Avro (f6-live14b-v1) | Parquet (f6-bounded14-p2) | Parquet / Avro |
|---|---|---|---|
| station_health (≈ 800 k satır) | 35 737 950 B, 786 dosya, 799 651 satır | 4 983 899 B, 97 dosya, 799 731 satır | **0,14** (7,2× küçük) |
| triggers (841 176 satır) | 63 237 442 B, 764 dosya | 43 357 620 B, 96 dosya | **0,69** (1,46× küçük) |

station_health'in 80 satır farkı live'ın kapanmamış son dakikalarıdır (deney 1). station_health sayısal ve tekrarlı
(istasyon × dakika): Parquet'in kolon kodlaması (sözlük, delta) çok kazandırır; triggers'ta `trigger_id` gibi yüksek
kardinaliteli dizgiler kazancı sınırlar. Avro dosyaları ayrıca live'ın checkpoint başına dosya döndürmesi yüzünden çok
sayıda ve küçüktür.

**Sorgu** (UC1 sağlık özeti: `station_health` bir koşunun tamamı taranır, istasyon başına gruplanır, ilk 5):

| | deneme 1 | deneme 2 | deneme 3 | ortalama − taban |
|---|---|---|---|---|
| taban (`SELECT 1`, beeline + docker exec başlangıcı) | 2 974 ms | 2 633 ms | 2 580 ms | — |
| Avro `station_health_avro` | 30 378 ms | 29 032 ms | 29 351 ms | **≈ 26,9 s** |
| Parquet `station_health_bounded` | 8 714 ms | 9 229 ms | 8 902 ms | **≈ 6,2 s** |

**Bu ilk ölçüm biçimi veri hacmi ve dosya sayısıyla karıştırıyordu** (Doğrulama 2): `run_id` partition değil, iki sorgu
da tablonun bütün koşularını taradı (Avro tablosu 131 MB, Parquet tablosu 23,8 MB). Yerine geçen ölçüm aşağıda.

**Yalnız bu koşunun dosyaları** (`bash scripts/exp5_isolated.sh f6-live14b-v1 f6-bounded14-p2 3` → `isolated/`): yukarıdaki
dosya listeleri geçici dizinlere kopyalandı, her kopyaya ayrı external tablo; ek olarak aynı Avro satırları 97 reducer'la
yeniden yazıldı (Parquet'inkiyle aynı dosya sayısı) — biçim etkisi küçük dosya etkisinden ayrılsın diye. Her iki biçim
de **sıkıştırmasız** (Avro codec null, Parquet UNCOMPRESSED; Flink'in varsayılanları): bayt farkı yalnız kodlamadan.
HiveServer2'de başka sorgu yokken, 3 deneme, taban (`SELECT 1`) çıkarılmış ortalama:

| kopya | dosya | bayt | satır | sorgu (ort. − taban) |
|---|---|---|---|---|
| Avro, live'ın dosyaları | 786 | 35 737 950 | 799 651 | **7,52 s** |
| Avro, aynı satırlar 97 dosyada | 97 | 41 864 306 | 799 651 | 2,91 s |
| Parquet, bounded'ın dosyaları | 97 | 4 983 899 | 799 731 | **1,53 s** |

Parquet live Avro'dan **4,9×**, aynı dosya sayısındaki Avro'dan **1,9×** hızlı; live Avro'nun maliyetinin çoğu
(7,52 → 2,91 s) checkpoint başına dosya döndürmenin ürettiği küçük dosyalardan, kalanı satır biçiminden (her sorgu
bütün kolonları çözer; Parquet yalnız sorgunun 4 kolonunu okur). Taban ≈ 2,57 s (beeline + docker exec). (Sorgunun ilk denemesi
eşzamanlı bir başka Hive sorgusuyla bozuldu ve atıldı: Tez oturumu paylaşılıyor.)
