# Faz 5 — UC4 erken büyüklük tahmini + ortak ML platformu (2026-12-04)

Bitti kriteri (ROADMAP Faz 5): MAE 2018 + 2019, hit/miss/false alarm, gecikme p50/p95, şehir başına lead time + kör
bölge, L = 1 s / 5 s gecikme bütçesi, büyük depremlerin küçümsenmesi.

**Durum:** kod, eğitim, ML platformu, MAE (2018 doğrulama + 2019 Dev tier günü), hit/miss/false alarm, küçümseme ve
live = bounded **bitti**. Gecikme p50/p95, lead time ve gecikme bütçesi yalnız iki `--speed 1` penceresinde anlamlı
(spec §4 UC4); bunlar tam tier ile **Faz 6**'da koşulacak. Bu klasördeki gecikme sayıları `--speed max` koşusundan ve
anlamsızdır.

Kod: `f165c80` (eğitim ve Dev tier koşuları), rule_version v1, model `eew_magnitude` v1.

## Akış

```bash
# 1) Eğitim topic'i: kursun training window'ları (2010–2018, P − 60 s … P + 10 s), waveform topic'iyle aynı biçim
python py/training_producer.py                      # seis.training.chunks: 491 olay, 7 962 pencere, 1 167 889 mesaj
# 2) Aynı UC1 + UC2 + UC4 kodu, bounded, katalogsuz (eşleştirme yok; etiket index.csv'den)
infra/run-job.sh bounded uc4-train-features-3 --uc 1,2,4 --chunks-topic seis.training.chunks --catalog-topic none
scripts/export.sh bounded:uc4_features_avro
# 3) Eğitim (Python): P pick ±1 s doğrulaması, dışlananlar raporu, train 2010–2017 / val 2018
python py/uc4_train.py export/seismic --run-id uc4-train-features-3 --version v1 \
  --report results/faz5-dev-2026-12-04/uc4_train_report.json        # → models/eew_magnitude/v1.json
scripts/publish_ml.sh                                                # training_sets + model_registry → HDFS + Hive
(cd flink-job && mvn -DskipTests package)                            # model jar'a gömülür
# 4) Dev tier 2019-07-06 (5 istasyon, --speed max), live → bounded, scorer, reconciliation, Hive
python course-assets-v1/course-assets-v1/producers/waveform_producer.py --stations dev \
  --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z --speed max
infra/run-job.sh live    dev-uc4b-live    --uc 1,2,4 --lateness-ms 1000 --model-versions eew_magnitude=v1
infra/run-job.sh bounded dev-uc4b-bounded --uc 1,2,4 --lateness-ms 1000 --model-versions eew_magnitude=v1
scripts/score.sh dev-uc4b-live --uc 1,2,4 ; scripts/score.sh dev-uc4b-bounded --uc 1,2,4
python py/reconcile.py export/seismic --live dev-uc4b-live --bounded dev-uc4b-bounded \
  --tables triggers_avro,station_health_avro,candidates_avro,uc4_features_avro,predictions_avro,labels_avro,evaluation_avro
scripts/hive.sh --hivevar run=dev-uc4b-bounded --hivevar t=bounded -f infra/hive/uc4_acceptance.hql
```

## Akış içinde UC4 (Flink, Java)

- **UC1 istasyon operatörü** (`uc1/Uc1.java`): her trigger'da 3 s'lik bir P penceresi açar; pencere, sonraki chunk'ların
  örnekleriyle dolar (state küçük: istasyon başına açık pencereler). Dolunca kursun `Dsp.pdTauc`'u (counts → m/s,
  `stations.csv` sensitivity) → `PwaveFeature(seed, trigger_ms, pd, τc, son chunk'ın varış saati)`. Boşluk/reset açık
  pencereleri siler.
- **UC2** PRELIMINARY'de ilk 3 istasyonu ve trigger zamanlarını yan çıktıya verir.
- **UC4 operatörü** (`uc4/Uc4Engine.java`, tek anahtar, event-time): PRELIMINARY + 3 istasyonun P özellikleri →
  `mean_log_pd`, `mean_tauc`, `mean_log_dist` (ilk istasyondan diğer ikisine log10(1 + km)). Eksik özellik 60 s içinde
  gelmezse INCOMPLETE; Pd ≤ 0 ya da τc tanımsızsa INVALID. Her aday için bir `uc4_features_avro` satırı.
- **Skorlama:** ortak `ml/Model` (JSON, Python `ml_platform.score` ile aynı formül) → `predictions_avro`
  (M̂, alerted = M̂ ≥ 4,0, `third_chunk_arrival_wall_ms`, `features_ready_wall_ms`, `alert_emitted_wall_ms`).
- **Etiket:** UC2 eşleştirmesi → eşleşen olayın katalog büyüklüğü (`labels_avro`, `label_version` olay ya da büyüklük
  değiştikçe artar). Ortak `DelayedLabelJoin` her (tahmin, etiket sürümü) için bir `evaluation_avro` satırı.

## Eğitim (`uc4_train_report.json`)

| | Değer |
|---|---|
| Eğitim koşusu | `uc4-train-features-3` (bounded, `seis.training.chunks`, katalogsuz) |
| Kurs training window'ları | 491 olay, 7 962 istasyon penceresi (`status = ok`) |
| uc4_features satırı | 901 (COMPLETE 814, INCOMPLETE 87) |
| Eğitim satırı (olay başına en erken doğrulanmış aday) | **427** (train 2010–2017: 399, val 2018: 28) |
| Dışlanan: ilk trigger'dan 0–30 s önce olay yok | 169 |
| Dışlanan: ilk 3 istasyondan biri resmi P pick'ine ±1 s değil | 123 (istasyon dağılımı raporda) |
| Dışlanan: INCOMPLETE | 87 |
| Dışlanan: aynı olayın sonraki adayı | 95 |
| Eğitim satırı olmayan olaylar | M2.5 45/321 · M3.0 11/117 · M3.5 6/40 · M4.0 2/13 |

Model (`models/eew_magnitude/v1.json`, en küçük kareler):
**M̂ = 4,914 + 0,581·mean_log_pd + 0,0717·mean_tauc + 0,940·mean_log_dist**

| Bölme | n | MAE | Bias | MAE (M ≥ 4) | Bias (M ≥ 4) |
|---|---|---|---|---|---|
| Eğitim 2010–2017 | 399 | 0,214 | 0,000 | 0,437 (n = 10) | **−0,437** |
| Doğrulama 2018 | 28 | **0,242** | −0,031 | 0,626 (n = 1) | **−0,626** |

## Ortak ML platformu (spec §4.5)

| Tablo | Nerede | Bu fazdaki içerik |
|---|---|---|
| `training_sets` | `/seismic/bounded/training_sets/model_name=…/model_version=…/` (Hive) | eew_magnitude v1: 427 satır (train 399, val_2018 28) |
| `model_registry` | `/seismic/bounded/model_registry/` (Hive) | eew_magnitude v1, linear, kaynak koşu `uc4-train-features-3`, 427 satır, metrikler, commit `1296deb73e5c` |
| `predictions_avro` | sözleşme, `model_name=…/model_version=…/dt=…` | UC3 ve UC4 aynı tablo |
| `labels_avro`, `evaluation_avro` | `model_name=…/model_version=…/dt=…` | UC3 (t + 14 g) ve UC4 (UC2 eşleşmesi) aynı gecikmeli etiket join'i |

Model JSON biçimi, skorlama (Java `ml/Model` = Python `py/ml_platform.py`), sürümün üzerine yazmama ve sha256
(`experiment_runs.models_sha256`) iki model için ortak.

## Dev tier 2019-07-06 (5 istasyon, `--speed max`)

Scorer 1.0.0 (`dev-uc4b-bounded/scorer.json`; live'ın sayıları aynı):

| Ölçüt | Değer |
|---|---|
| UC1 precision / recall | 0,401 / 0,384 (Faz 2 ile aynı) |
| UC2 matched rate | 0,902; uyum: live 0,977, bounded 0,997 (REVISED eşitliği, hocaya soru) |
| UC4 tahmin | 1 021 (her aday bir) |
| **UC4 MAE (2019, Dev tier günü)** | **0,443** |
| Hits / misses / false alarms (katalog M ≥ 4) | **12 / 60 / 6** |
| Gecikme p50 / p95 | anlamsız (`--speed max`); Faz 6'da `--speed 1` pencerelerinde |

Hits/misses ayrıntısı: günde 72 katalog olayı M ≥ 4. Bunların 22'si bir adayla eşleşti; 12'si alarm verdi, 10'unda
M̂ < 4 (küçümseme). Kalan 50 olayın Dev tier'de (5 istasyon, M7.1 artçılarında üst üste binen dalgalar) eşleşen adayı
yok; tam tier'de (40 istasyon) tekrar ölçülecek. 18 alarmın 6'sı yanlış: 3'ü M < 4 olaylarda, 3'ü eşleşmeyen
adaylarda.

### Büyük depremler küçümseniyor mu? Evet (`hive_uc4_acceptance.txt`)

Son etiket sürümüyle, katalog büyüklüğü aralıklarına göre:

| Katalog M | n | MAE | Bias | M̂ aralığı |
|---|---|---|---|---|
| M < 3 | 469 | 0,539 | +0,535 | 1,92 – 3,90 |
| 3 ≤ M < 4 | 160 | 0,143 | −0,051 | 2,69 – 4,33 |
| 4 ≤ M < 5 | 20 | 0,456 | −0,451 | 3,39 – 4,42 |
| M ≥ 5 | 2 | 1,732 | −1,732 | 4,42 – 4,72 |

| Olay (ilk trigger, UTC) | Katalog M | M̂ | Alarm | mean log10 Pd | mean τc |
|---|---|---|---|---|---|
| 2019-07-06 03:19:54 (Ridgecrest ana şoku) | **7,1** | **4,72** | ✔ | −2,57 | 1,58 |
| 2019-07-06 03:47:53 | 5,5 | 4,42 | ✔ | −3,12 | 1,00 |
| 2019-07-06 03:16:34 | 4,97 | 4,42 | ✔ | −3,03 | 1,17 |
| 2019-07-06 09:28:31 | 4,89 | 4,33 | ✔ | −3,35 | 0,90 |
| 2019-07-06 03:23:53 | 4,84 | 4,21 | ✔ | −3,32 | 0,61 |

Yorum: 3 s'lik P penceresi büyük bir kırılmanın yalnız başını görür (M7.1'in kırılması onlarca saniye sürer); Pd ve
τc doyar. Doğrusal model ayrıca eğitim dağılımının ortasına çeker (eğitimde M ≥ 4 yalnız 10 satır): küçükleri
büyütür (M < 3: +0,54), büyükleri küçültür. M7.1 yine de alarm verdi (M̂ 4,72 ≥ 4), ama büyüklük 2,4 birim düşük.
Bu, spec'in beklediği "3 s pencereler büyük depremleri küçümser" sonucudur. v2 için (deney 3) aday: daha uzun pencere
ile güncellenen tahmin ya da büyük olaylara ağırlık; yalnız zaman kalırsa.

## Live = bounded (`dev-uc4b-bounded/reconcile.json`): IDENTICAL

| Tablo | Live | Bounded | Aynı | Bounded kuyruğu |
|---|---|---|---|---|
| triggers_avro | 11 454 | 11 454 | 11 454 | 0 |
| station_health_avro | 7 190 | 7 200 | 7 190 | 10 (son 2 dakika) |
| candidates_avro | 3 615 | 3 706 | 3 615 | 91 (77 UNMATCHED 24 h kararı, 7 MATCHED, 7 REVISED) |
| candidates_final | 1 021 | 1 021 | 1 021 | — |
| uc4_features_avro | 1 021 | 1 021 | 1 021 | 0 |
| predictions_avro | 1 021 | 1 021 | 1 021 | 0 |
| labels_avro | 1 156 | 1 557 | 1 156 | 401 |
| evaluation_avro | 1 156 | 1 557 | 1 156 | 401 |

Farkların hepsi "bounded kuyruğu": bounded koşu kaynak bitince watermark'ı sonsuza çeker ve bekleyen zamanlayıcılar
(UNMATCHED kontrolü, REVISED debounce, etiket kararları) çalışır; live koşu iptal edildiği an bunlar henüz gelmemişti.
Kuyruk sınıfı `py/reconcile.py`'de her tablo için ayrı kurala bağlı (kanal ilerlemesi, `decided_event_ms`, etiket/
tahmin kuyruğu); açıklanamayan fark 0. `*_wall_ms` alanları karşılaştırmaya girmez (duvar saati).

## Notlar

- **Geçersiz koşu:** `dev-uc4-live` / `dev-uc4-bounded` (ilk deneme) topic sıfırlanmadan koşuldu (iki günün verisi,
  2 937 648 mesaj): komut zincirinde `grep ERROR` eşleşme bulamayınca 1 döndü ve `&&` ile bağlı topic silme adımı
  atlandı. Sonuçları kullanılmadı; `dev-uc4b-*` doğru sıfırlanmış topic'le tekrar koşuldu.
- **Gecikme ve UC2 ajanda payı:** PRELIMINARY, UC2 ajandası watermark'ın 10 s gerisinde (`uc2.agenda_slack_s`,
  jitter > L için) çalıştığından bu kadar gecikir. `--speed 1` pencerelerinde end-to-end gecikmenin büyük kısmı bu pay
  olacak; Faz 6'da ölçülüp gecikme bütçesinde ayrı kalem olarak raporlanacak (jitter'siz pencerelerde küçük bir payla
  ayrı koşu seçeneği değerlendirilecek).
- **Eğitim/doğrulama sınırı:** training window'ları olay başına ayrı; 2017 sonu ile 2018 başı arasında bir purge/embargo
  yok (pencereler 70 s, çakışma yok). UC3'te 7 günlük etiket ufku nedeniyle purge v2'de eklenecek.
- **REVISED → null etiket:** bir aday eşleşmesini kaybedip eşleşmesiz kalırsa önceki etiket sürümü geri çekilmiyor
  (yeni etiket satırı yazılmıyor). Dev tier'de görülmedi; raporda sınır olarak yazılacak.
