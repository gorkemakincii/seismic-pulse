# Faz 4 — UC3 bölge profilleri ve 7 günlük tahmin (2026-12-04)

Bitti kriteri (ROADMAP Faz 4): scorer UC3 + 2 grafik + fixture testleri. **Karşılandı.**

Girdi: kursun katalog feed'inin tamamı (2000-01-01 → 2020-01-15, 797 911 kayıt; heartbeat'lerle 11,3 M mesaj),
`catalog_producer.py --speed max`. UC3 yalnız katalogla çalışır (`--uc 3` waveform okumaz). rule_version v1,
feature_version f1. Kod: `6cb6380`.

## Akış

```bash
python py/uc3_static.py                                         # features/f1/cell_rates.csv (λ, haftalık ort., fault_km; 2000–2017)
infra/run-job.sh bounded uc3-features-1 --uc 3 --catalog-start 2000-01-01T00:00:00Z --uc3-live-from 2001-01-01T00:00:00Z
scripts/export.sh bounded:region_profiles_pq
python py/uc3_train.py export/seismic --run-id uc3-features-1 --version v1    # → models/forecast_m3_7d/v1.json
(cd flink-job && mvn -DskipTests package)                       # model jar'a gömülür
infra/run-job.sh bounded uc3-score-v1b --uc 3 --catalog-start 2017-01-01T00:00:00Z \
  --uc3-live-from 2018-01-01T00:00:00Z --model-versions forecast_m3_7d=v1 --checkpoint-ms 15000
infra/run-job.sh live    uc3-live-2    --uc 3 --model-versions forecast_m3_7d=v1   # katalog 2019-06-04'ten, warm-up 07-04'e kadar
infra/run-job.sh bounded uc3-bounded-2 --uc 3 --model-versions forecast_m3_7d=v1
python py/reconcile.py export/seismic --live uc3-live-2 --bounded uc3-bounded-2 \
  --tables region_profiles_pq,predictions_avro,labels_avro,evaluation_avro
scripts/load_catalog_csv.sh && scripts/hive.sh --hivevar run=uc3-live-2 --hivevar slot='2019-07-04 00:00:00' \
  -f infra/hive/uc3_acceptance.hql
python py/uc3_plots.py export/seismic --calibration-run uc3-score-v1b --cell-run uc3-live-2 --out results/faz4-dev-2026-12-04
```

## Kabul kontrolleri

| Kontrol | Sonuç |
|---|---|
| Revizyon fixture'ları (M2.9 → M3.1, hücre değiştiren olay, tekrar yayın) | `Uc3EngineTest`: kursun `catalog_fixtures_expected.json`'ının 9 kontrolü geçiyor |
| İlk live slotunda (2019-07-04 00:00) 3 hücrenin n_30d'si = bağımsız Hive sorgusu | 34.0_-117.0: 7 = 7, 35.5_-117.5: 2 = 2, 35.5_-118.0: 3 = 3 (`hive_uc3_n30d.txt`; Hive, katalog CSV'sinden Flink'siz hesaplar) |
| Brier ve Brier skill, 2018 ve 2019 (olgun etiketler) | aşağıda |
| 10 kutulu kalibrasyon, 2019 | `uc3_calibration_2019.png` |
| Ridgecrest hücresi 4–17 Temmuz, M6.4 ve M7.1 işaretli + paragraf | `uc3_ridgecrest_cell.png`, aşağıda |

### Brier (scorer 1.0.0, `uc3-score-v1b/scorer.json`)

| Yıl | n (hücre-slot) | Brier | Brier (base-rate) | Brier skill |
|---|---|---|---|---|
| 2018 (doğrulama) | 204 400 | 0,01126 | 0,01579 | **0,287** |
| 2019 (test) | 204 400 | 0,01656 | 0,02304 | **0,281** |
| 2019, live koşu (07-04 sonrası, `uc3-live-2`) | 101 360 | 0,01943 | 0,02904 | 0,331 |

Eğitim (2001–2017, 3,48 M satır) Brier skill 0,159 (`train_report.json`). Üç bağımsız hesap aynı sayıyı veriyor
(12. ondalığa kadar): Python eğitim raporu, kursun scorer'ı (son katalogla) ve Flink'in kendi gecikmeli etiket
birleştirmesi (`evaluation_avro`, etiketler t + 14 g'de o anki sürümlerle). Yani Java skorlaması Python eğitimiyle
aynı özellikleri ve formülü kullanıyor, ve t + 14 g'deki etiket son etiketle aynı.

### Ridgecrest hücresinde model ne gördü?

- **M6.4'ten önce (2019-07-04 12:00 slotu):** hücrede son 7 günde 1 olay (M1,6), son 30 günde 3, bir yılda M≥3 yok
  (hours_since_m3 = 8760). Tahmin 0,011, base-rate (0,050) altında. Model öncü bir sinyal görmedi; spec'in dediği gibi
  büyük depremin yeri ve zamanı öngörülemez.
- **M6.4 ile M7.1 arasında (07-04 18:00 – 07-06 00:00):** n_7d 54 → 1149, max_mag_7d 6,4; tahmin 0,95 → 1,0. Model
  "7 gün içinde M ≥ 3" demeyi doğru yaptı (M7.1 ve binlerce artçı geldi). Tahmin büyüklük söylemez: M7.1'in M6.4'ten
  büyük olacağını değil, yalnız M ≥ 3 olacağını söyler.
- **Zayıflık (v1 referans modeli):** 07-09 18:00 – 07-13 arasında, artçılar en yoğunken (n_7d > 5000), tahmin ~0'a
  düşüyor. Ham özelliklerle eğitilmiş lojistik regresyonda `rate_ratio_7d` katsayısı negatif (−0,036); oran eğitimde
  görülmemiş düzeye (~2700) çıkınca logit'e −97 ekliyor. Spec'in referans modeli olduğu için v1 olduğu gibi raporlanır;
  sayım özelliklerine log dönüşümü uygulayan bir v2, deney 3'ün (v2 ve yeniden işleme) doğal adayıdır.

## Live = bounded (`uc3-bounded-2/reconcile.json`): IDENTICAL

> Not (5 Ara): `uc3-bounded-1` başarısız bir denemeydi (live koşusu `uc3-live-1` hiç satır yazmamıştı; 126 000 satırın
> hepsi "only_bounded_missing_channel"). 27 MB'lık reconcile.json'u depodan çıkarıldı; geçerli karşılaştırma `uc3-bounded-2`.

| Tablo | Live | Bounded | Aynı |
|---|---|---|---|
| region_profiles_pq | 126 000 | 126 000 | 126 000 |
| predictions_avro | 126 000 | 126 000 | 126 000 |
| labels_avro | 118 160 | 118 160 | 118 160 |
| evaluation_avro | 118 160 | 118 160 | 118 160 |

UC3 kararları katalog topic'inin sırasına bağlı (tek partition, available_at sırası); okuma hızından bağımsız.

## Bulunan ve düzeltilen sorunlar

1. **Açık dosya sayısı sınırsızdı** (`6cb6380`). Tablolar dt=gün bölümlü; hızlı replay'de bir checkpoint aralığında
   yüzlerce gün geçiyor ve her gün için bir yazıcı checkpoint'e kadar açık kalıyordu.
   - **Bounded:** 4 Parquet tablosu ve 5 dk checkpoint → TaskManager OOM (`uc3-score-v1`, yarıda kaldı).
   - **Live:** açık HDFS dosyalarının her biri bir blok (128 MB) yer ayırdığı için datanode "dolu" görünüp yazmayı
     reddetti, job sürekli yeniden başladı (`uc3-live-1`, hiç commit olmadı).
   - **Düzeltme:** dosyalar checkpoint'te ve 5 s boşta kalınca kapanıyor (`CheckpointOrIdleRollingPolicy`); Flink'in
     HDFS blok boyutu 16 MB. Sonra live, 7 aylık katalogu 40 s'de işledi.
2. **Küçük dosyalar (spec §9):** özellik koşusu (20 yıl) 109 MB'ı 14 662 dosyaya yazdı (ortalama 7 KB). Faz 6 için
   not: compaction ya da daha kaba bir dt (rapor bölümü).
3. **reconcile.py:** pyarrow, Parquet map'ini liste olarak verir; karşılaştırma sırasız yapılıyor.

## Sınırlılıklar (rapora)

- Spec'in live warm-up'ı (2019-06-04'ten itibaren) 30 gün geçmiş verir; 30 gün ile 1 yıl önce M≥3 görmüş hücrelerde
  live'da hours_since_m3 üst sınırda (8760) kalır, eğitimde gerçek değerdir. Ridgecrest'te fark yok (bir yılda M≥3 yok).
- Uzun vadeli oranlar (λ, haftalık ortalama) eğitim dönemiyle aynı yıllardan (2000–2017); test yılları kullanılmadı.
- Etiketler t + 14 g'de bir kez karar verilir; sürümler en geç 7 gün sonra kesinleştiği için sonradan değişmez
  (doğrulandı: Flink değerlendirmesi = scorer).
