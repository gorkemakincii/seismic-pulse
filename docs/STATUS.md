# Seismic Pulse — Durum ve eksikler

> Bu dosya her çalışma oturumunun sonunda güncellenir. Yeni oturum buradan başlar.
> Plan: `docs/ROADMAP.md` · Spec: `Seismic_Pulse_Term_Project.pdf` · Teslim + sunum: **30 Aralık 2026**.

**Son güncelleme:** 6 Aralık 2026 (akşam) · Branch: `uc2-adimli-katalog` (fork `mertcoder/seismic-pulse`, main'e PR açılacak) · Önceki iş PR #2 ve #3 ile main'de.

## 1. Fazlar

| Faz | Plan | Durum | Kanıt |
|---|---|---|---|
| 0 — Kurulum + spike | 3–6 Ara | ✅ Bitti (2 küçük eksik, §3) | `results/spike-dev-2026-12-04/` |
| 1 — Ortak altyapı | 7–8 Ara | ✅ Bitti (erken) | `results/faz1-dev-2026-12-04/` |
| 2 — UC1 istasyon trigger'ları | 9–12 Ara | ✅ Kod + Dev tier (resmi sonuç tam tier'de) | `results/faz2-dev-2026-12-04/` |
| 3 — UC2 adaylar + eşleştirme | 13–15 Ara | ✅ Kod + Dev tier (resmi sonuç tam tier'de) | `results/faz3-dev-2026-12-04/` |
| İnceleme 1 (Faz 0–3) | — | ✅ Bulgular düzeltildi | `results/review-fixes-2026-12-04/` |
| 4 — UC3 bölge profilleri + tahmin | 16–18 Ara | ✅ Bitti; mevcut kodla tekrar koşulmalı (S4) | `results/faz4-dev-2026-12-04/` |
| İnceleme 2 (Faz 0–4, ayrı ajan) | — | ✅ Kritik bulgu yok; düzeltmeler `206696f` | §3 "İnceleme 2" |
| 5 — UC4 erken büyüklük + ML platformu | 19–21 Ara | ✅ Kod + Dev tier; eksikler S1–S6 | `results/faz5-dev-2026-12-04/` |
| 6 — Tam veri + 5 deney | 22–26 Ara | ✅ Bitti (5–6 Ara); Doğrulama 2 bekliyor | `results/faz6-full-2026-12-05/README.md` |
| 7 — Rapor, paket, demo | 27–29 Ara | ⏳ Rapor parçaları yazıldı (`docs/report/part_*.md`), `scripts/package.sh`, `scripts/demo.sh` | — |

## 2. Neler var (kod)

| Parça | Dosya | Not |
|---|---|---|
| Launcher (live/bounded tek giriş) | `flink-job/.../Launcher.java`, `RunConfig.java` | Offset'ler başta sabitlenir; bounded kaydedilen son offset'te durur; `--start/--end` Kafka timestamp'i; run_id benzersiz; `--resume` yalnız savepoint/checkpoint ile |
| Tek pipeline grafiği | `Pipeline.java` | `--uc 1,2,3,4` (UC2 için UC1, UC4 için UC2 zorunlu); `--uc 3` tek başına waveform okumaz |
| UC1 | `uc1/Uc1.java`, `Uc1Operator.java`, `StationState.java`, `Uc1Params.java`, `TriggerEvent.java`, `PwaveFeature.java` | Kursun `reference_uc1`'i birebir; keyBy(partition); triggers + station_health + late_chunks; trigger başına 3 s P penceresi → Pd/τc |
| UC2 | `uc2/Uc2Engine.java`, `Uc2Operator.java`, `Uc2Params.java`, `CatalogMsg.java`, `CatalogDeserializer.java`, `PreliminaryEvent.java` | Tek anahtarlı event-time ajandası (watermark − pay; kanonik girdide pay 0, `--agenda-slack-ms`); association + scorer'la aynı eşleştirme; REVISED 600 s debounce; UC4'e PRELIMINARY ve etiket yan çıktıları |
| Katalog kaynağı | `Launcher.java` | Paralellik 1; başlangıç `uc3.warmup_from` (2019-06-04, spec) ya da `--catalog-start`; `--catalog-topic none` → katalogsuz (eğitim koşusu) |
| UC3 | `uc3/Uc3Engine.java`, `Uc3Operator.java`, `Cells.java`, `Uc3Params.java`; `features/f1/cell_rates.csv` (`py/uc3_static.py`) | Son sürüm haritası, slot başına 140 hücre × 8 özellik, tahmin + base-rate, t + 14 g etiket |
| UC4 | `uc4/Uc4Engine.java`, `Uc4Operator.java`, `Uc4Params.java` | PRELIMINARY + ilk 3 istasyonun P özellikleri → mean_log_pd / mean_tauc / mean_log_dist → M̂, alert ≥ 4,0, üç wall-clock alanı; COMPLETE / INCOMPLETE (60 s) / INVALID |
| Ortak ML platformu | `ml/Model.java`, `DelayedLabelJoin.java`, `MlRecords.java`, `PredictionEvent.java`, `LabelEvent.java`; `py/ml_platform.py`, `scripts/publish_ml.sh` | Tek JSON biçimi ve skorlama (Java = Python); predictions / labels / evaluation (model_name partition); training_sets + model_registry (Python yazar, HDFS + Hive) |
| Eğitim | `py/uc3_train.py`, `py/uc4_train.py`, `py/training_producer.py`; `models/forecast_m3_7d/v1.json`, `models/eew_magnitude/v1.json` | Modeller jar'a gömülür; sürümün üzerine yazılmaz; sha256 experiment_runs'ta |
| Reconciliation | `py/reconcile.py` | Tüm sözleşme tabloları (UC1–UC4 + ML); deterministik anahtarlar; farklar sınıflandırılır (kuyruk / açıklanamayan) — deney 1'in aracı |
| Watermark | `common/HeartbeatWatermarks.java`, `PartitionClock.java` | Heartbeat güdümlü, L + 2 s geride; withIdleness kapalı |
| Kurallar | `rules/v1.yaml`, `common/Rules.java` | Spec eşikleri; jar'a gömülü; sha256 experiment_runs'ta |
| Sözleşme sink'leri | `common/Contract.java`, `ContractSink.java`, `CheckpointOrIdleRollingPolicy.java` | Live → Avro; bounded → Parquet (aynı kolonlar + `*_ts`); checkpoint'te ve 5 s boşta dosya kapanır |
| experiment_runs | `common/ExperimentRuns.java` | Koşu başına tek Parquet; job'dan önce yazılır, bounded bitişte yalnız end_time |
| Hive | `infra/hive/contract.hql`, `repair.hql`, `uc2_acceptance.hql`, `uc3_acceptance.hql`, `uc4_acceptance.hql`, `spike.hql` | Live Avro + `*_bounded` Parquet ikizleri; kabul sorguları |
| Script'ler | `infra/compose.sh`, `run-job.sh`, `flink-run.sh`, `recover.sh`; `scripts/score.sh`, `hive.sh`, `export.sh`, `load_catalog_csv.sh`, `publish_ml.sh`, `prefetch_waveforms.py` | |
| Testler | `mvn test` (43+ test; bkz. results README'leri) | Spike, kurs test vektörleri, kurallar + sözleşme, sink'ler, UC1 fixture'ları (10 vaka × saf + Flink), health boşlukları, P penceresi, UC2 motoru (8), UC3 (4), model skorlama, gecikmeli etiket join'i (2), UC4 motoru (3) |

## 3. Eksikler — spec'e göre kontrol listesi

### Spec denetimi (Faz 0–5, ROADMAP'e değil doğrudan PDF'e göre; 4 Ara)
Önemli: spec "Dev tier (develop here; **results on the full tier**)" diyor. UC1, UC2, UC4'ün kabul sayılarının hepsi
şu an Dev tier'den; resmi sonuçlar henüz yok. "✅ Bitti" = kod + Dev tier doğrulaması.

| # | Spec | Durum | Öneri |
|---|---|---|---|
| S1 | §5 "live run … writing Avro **and Kafka topics**"; §3 diyagramı: seis.triggers, seis.candidates, seis.catalog.events, seis.predictions | ❌ Kafka çıktısı yok (yalnız HDFS). Alarm, dosya checkpoint'te kapanınca (60 s) görünür; `emitted_wall_ms` yayın anı değil. Demo'da "triggers and candidates arriving" için de lazım | Live modda KafkaSink: seis.triggers, seis.candidates, seis.predictions (AT_LEAST_ONCE, düşük gecikme; garanti deney 4'te tartışılır) |
| S2 | §5.6 "every run writes one row to experiment_runs"; §7 "every row carries a run_id"; §4.5 eğitim bir bounded job | ❌ Python eğitimlerinin run_id'si ve experiment_runs satırı yok; training_sets / model_registry'de `run_id` kolonu yok (source_run_id / training_run_id var) | Eğitim run_id'si (run_kind = train), aynı şemayla experiment_runs satırı, iki tabloya run_id |
| S3 | §4.5 training sets + registry (iki model) | ❌ forecast_m3_7d v1 kaydı yok | Özellik koşusunu tekrarla, kaydet (model JSON sha256 aynı kalmalı) |
| S4 | §2.3 "fixed": UC3 warm-up 2019-06-04 | ⚠ Sapma: `uc3.warmup_from` 2018-07-04. Ayrıca Faz 4 kanıtları (`uc3-live-2`) eski ayarla (2019-06-04) üretildi; `206696f` (warm-up + live slot_start BIGINT) sonrası UC3 hiç koşulmadı | Karar: resmi koşular spec'teki 2019-06-04 ile, 1 yıl `--catalog-start` ile ek varyant (etkisi ölçülür) — ya da sapma korunur. Her iki durumda UC3 live + bounded + scorer tekrar |
| S5 | UC4 kabul: "MAE on 2018"; §8.3 resmi metrikler kurs scorer'ından | ⚠ 2018 MAE yalnız Python doğrulama bölmesinden (28 satır, P pick süzgeçli) | Eğitim topic'inin 2018 kısmını katalog + model v1 ile bounded koş → scorer `--start 2018 --end 2019` (MAE, hits/misses) |
| S6 | UC4 "report excluded events by magnitude and station" | ⚠ Kısmi (neden sayıları, kaçan olaylar büyüklüğe göre, P uyuşmazlığı istasyona göre) | Olay bazında tablo: büyüklük × neden, istasyon |
| S7 | §3.2 iki producer aynı `--wall-zero` ile adımlı; §3.3 replay set proje boyunca Kafka'da | ⚠ Dev koşularında katalog `--speed max`, topic'ler her koşuda silinip yeniden basılıyor | Tek `seis.catalog.feed`: `--start 2000-01-01 --align-at 2019-07-04 --pace-until 2019-07-18` (geçmiş hızlı, 14 gün adımlı); 14 günlük kanonik waveform topic'i bir kez basılıp saklanır; deney koşuları (speed 1, jitter 5) ayrı topic'lerde |
| S8 | §3.3 "measure on the Dev tier first" | ✅ (4 Ara) | Dev tier günü Kafka'da 188,6 MB (5 istasyon) → tam set ≈ 21 GB (spec ~19 GB); katalog topic'i 196 MB |
| S9 | UC4 bütçesi "3 s window, up to 2 s chunking, L, processing" | ⚠ Risk: PRELIMINARY, UC2 ajandası watermark − 10 s ve watermark L + 2 s geride olduğu için en erken ilk trigger'lar + L + 12 s'de; "processing" ~10 s, lead time'ı ~10 s kısaltır | `--speed 1` öncesi kısa ölçüm; jitter ≤ L koşularında ajanda payını küçültme seçeneği |
| S10 | §6 "heartbeats plus your engine's setting (withIdleness)" | Rapor notu: withIdleness kapalı (live = bounded'ı bozuyordu), her partition saniyede heartbeat alıyor | Raporda gerekçe |
| S11 | §8.2 zip: "Avro schemas", "cluster and topic setup" | ⚠ Ek tabloların şemaları yalnız Java'da; topic kurulum scripti yok (producer'lar kuruyor) | `.avsc` dosyaları (testle Java'yla eşit tutulur) + `infra/topics.sh` |

#### S1–S11 düzeltme durumu (5 Ara; kanıtlar `results/fixes-2026-12-05/README.md`)
| # | Durum |
|---|---|
| S1 | ✅ `common/KafkaOut.java`: live → `seis.triggers` / `seis.candidates` / `seis.predictions` (JSON, AT_LEAST_ONCE, linger 0); M7.1 alarmı Kafka'da ms içinde |
| S2 | ✅ Eğitimler `experiment_runs` satırı yazar (`run_kind=train`); `training_sets` / `model_registry`'de `run_id` |
| S3 | ✅ forecast_m3_7d v1 (`uc3-features-2`) ve eew_magnitude v1 (`uc4-train-features-4`) yeni kodla birebir üretildi (`--register-only`) ve kaydedildi |
| S4 | ✅ `uc3.warmup_from` spec'e döndü (2019-06-04). UC3 yeni kodla: live = bounded IDENTICAL (`uc3-live-3`/`uc3-bounded-3`), Brier skill 2019-07-04 → 12-31 (warm-up dışı) 0,331; 2018-07-04 varyantı 0,3335 (fark +0,0025 → sapmaya gerek yok) |
| S5 | ✅ 2018 MAE kurs scorer'ından 0,253 (`uc4-eval-2018`, eğitim topic'i + katalog + model v1; 59 tahmin) |
| S6 | ✅ `uc4_train.py` raporu: olay bazında büyüklük × sonuç; istasyon bazında P uyuşmazlığı |
| S7 | ✅ (karar; 14 günlük tam tier basımı Faz 6'da) Kanonik topic'ler bir kez basılır (`seis.waveform.chunks` 14 gün tam tier, `seis.catalog.feed`); deney koşuları ayrı topic'lerde (`py/produce_to.py`); eğitim/geçmiş için `seis.catalog.history`. 14 günlük live `--speed max` (iki producer adımlanmaz; UC2 kararları event-time'a bağlı, gecikmeler yalnız `--speed 1` pencerelerinde ölçülür) |
| S8 | ✅ (önceden) |
| S9 | ✅ Ajanda payı kanonik girdide 0 (`--agenda-slack-ms` jitter'li koşularda). Pay 0 ↔ 10 s kararlar aynı; scoring latency 8,7 s → 0,07 s, lead time her şehirde +9,1 s (Dev tier speed-1) |
| S10 | ✅ `docs/report_notes.md` (withIdleness kapalı gerekçesi ve diğer sınırlar) |
| S11 | ✅ `schemas/*.avsc` (+ `AvscFilesTest`), `infra/topics.sh` |
| Ek | ✅ `arrivalWallMs` kaynakta; Windows'ta script'ler (`pwd -W`, venv python, CR); `ContractSinkTest` URI; geçersiz reconcile.json çıkarıldı |

### Hocaya sorulacaklar
- [ ] Kurs chunker'ı (`seismohelpers.miniseed_to_chunks`) 8 ms ızgara kayması yüzünden 2 s yerine 199 + 1 örneklik chunk
      üretiyor (Dev tier'in 5 istasyonunun hepsinde; mesaj sayısı ~2×). Bilinen/kabul edilen bir durum mu?
- [ ] Scorer `final_candidates` aynı rütbedeki satırlar (ör. iki REVISED) arasında zamana bakmıyor; eşitlikte dosya sırası
      belirliyor. REVISED satırlarını 600 s toplayarak etkiyi 2/651 eşleşmeye indirdik; kalanı scorer'ın yorumu.

### Faz 0'dan kalan
- [ ] Hive ekran görüntüleri (rapor için; şimdilik sorgu çıktıları metin).
- [ ] 14 gün × 40 istasyon miniSEED indirmesi (`scripts/prefetch_waveforms.py`, ~6–10 GB). Kalıcı bir makinede yapılmalı; bulut oturumu geçici.

### UC1 (15 puan) — Faz 2 ✅
- [x] Reorder buffer (L = 1 s / 5 s), dedupe, too-late, heartbeat sinyale girmez; band-pass + STA/LTA state'i; reset + 30 s warm-up
- [x] Dakikalık station_health; late_chunks
- [x] Kabul: 10/10 fixture vakası; Dev tier 2019-07-06 precision 0,401 / recall 0,384, trigger − pick medyan 100 ms; live = bounded
- [ ] Rapor için: L = 5 s ile aynı gün, tam tier koşusu ve scorer'ı (Faz 6); Hive ekran görüntüsü
- [ ] İsteğe bağlı: precision/recall iyileştirmesi — yalnız zaman kalırsa, v1 her zaman raporlanır

### UC2 (15 puan) — Faz 3 ✅
- [x] Associator, matcher (scorer kuralı), REVISED / UNMATCHED / geç katalog; iki girdi event-time ajandasında (live = bounded)
- [x] Kabul (Dev tier): matched rate 0,902, false/day 71, DISCARDED 0,293, time-to-match medyan 374 s; örnekler; yoğun saat live = bounded
- [ ] Tam tier ve 14 gün koşusu (Faz 6); katalog recall orada (Dev tier'de 0,27); Hive ekran görüntüleri

### UC3 (15 puan) — Faz 4 ✅
- [x] Son sürüm haritası, 140 hücre × 8 özellik, is_warmup, hücre oranları (f1), lojistik regresyon, base-rate, t + 14 g etiket
- [x] Kabul: revizyon fixture'ları 9/9; n_30d = Hive; Brier skill 2018 0,287 / 2019 0,281; kalibrasyon + Ridgecrest grafikleri; live = bounded
- [ ] v2 (deney 3): `rate_ratio_7d` ekstrapolasyonu yüzünden v1 en yoğun artçı günlerinde ~0 veriyor → log dönüşümlü özellikler
- [x] UC3 v1'in training_sets / model_registry kaydı (S3: `uc3-features-2`, `--register-only`, 5 Ara)
- [ ] Hive ekran görüntüleri

### UC4 (10 puan) — Faz 5 ✅ (gecikme kısmı Faz 6)
- [x] Trigger'dan sonraki 3 s'de Pd/τc (UC1 istasyon operatöründe); PRELIMINARY'de 3 istasyon + mean_log_dist; M̂; alert ≥ 4,0; üç wall-clock alanı
- [x] Eğitim: training window'ları aynı UC1 + UC2 + UC4 koduyla bounded (`uc4-train-features-3`); P pick ±1 s; dışlananlar raporu; 427 satır
- [x] MAE 2018 (doğrulama) 0,242; 2019 Dev tier günü 0,443; hits / misses / false alarms 12 / 60 / 6
- [x] Büyük depremler küçümseniyor: M7.1 → M̂ 4,72 (alarm verdi), M5.5 → 4,42; M ≥ 4 bias −0,45, M ≥ 5 −1,73
- [x] Live = bounded (uc4_features, predictions, labels, evaluation IDENTICAL)
- [ ] İki `--speed 1` penceresi (tam tier): 07-04 17:00–18:00 (M6.4), 07-06 02:45–03:45 (M7.1) → gecikme p50/p95, şehir başına lead time + kör bölge
- [ ] Gecikme bütçesi L = 1 s / 5 s (3 s pencere + ≤ 2 s chunk + L + işlem; ajanda payı kanonik girdide 0 — S9)
- [ ] 2019 MAE'si tam tier 14 günlük live penceresinde (Faz 6)

### Ortak ML platformu (§4.5) — Faz 4–5 ✅
- [x] Model JSON + tek skorlama (Java = Python); predictions / labels / evaluation (model_name partition); gecikmeli etiket join'i (UC3 + UC4)
- [x] training_sets ve model_registry (HDFS + Hive) — eew_magnitude v1 kayıtlı
- [x] forecast_m3_7d v1 kaydı (S3, 5 Ara)

### Kappa (15 puan)
- [x] Spike (4 madde) — `results/spike-dev-2026-12-04/`
- [x] Provenance: experiment_runs (rules_sha256, models_sha256, code_commit + dirty, replay bilgisi), run_id benzersiz
- [x] Reconciliation aracı tüm tablolar için (Dev tier'de UC1–UC4 IDENTICAL)
- [x] Deney 1 — reconciliation: 14 gün live → bounded, tam tier, her fark sınıflandırılmış (`exp1/`: ufka kadar 0 fark)
- [x] Deney 3 — v2 (`exp3_v2/`): `rules/v2.yaml` (on 3.5) + bir modelin v2'si (yeni, default'lu alan); yeni consumer group; Hive'da v1/v2; Avro schema evolution; switch/rollback

### Robustness (20 puan) — Faz 6
- [x] Deney 2 — geç veri (`exp2/`): 1 gün × jitter 0/5 × L 1/5 s (Dev tier ön sonuçları `results/review-fixes-2026-12-04/`)
- [x] Deney 4 — fault tolerance (`exp4/`, TaskManager SIGKILL → otomatik checkpoint restore): Hive ile kayıp/tekrar yok; garanti adı; recovery süresi
- [x] Deney 5 — performans (`exp5/`, `latency/`): 14 gün `--speed max`, parallelism 1/2/4; iki `--speed 1` penceresinde latency; Avro vs Parquet bayt + sorgu süresi

### Rapor + demo (10 puan) — Faz 7
- [x] Rapor (isim/numara yer tutucusu kullanıcıda): isim/numara, track gerekçesi, spike, deployment diyagramı, nasıl çalıştırılır, her kabul kontrolü ve deney için bölüm (run_id + scorer JSON + Hive ekran görüntüsü), zor veri problemleri, diğer track'ler, dürüst sınırlar, SCEDC/SCSN DOI
- [x] Demo: kısa pencere replay → trigger/aday akışı → Hive sorgusu (prova `results/demo-demo-prova2/`; yedek video kullanıcıda)
- [ ] Teslim .zip: kod, config, DDL, Avro şemaları, kural ve model JSON'ları

### İnceleme 2 (ayrı ajan, Faz 0–4) — bulgular ve durum
| Bulgu | Durum |
|---|---|
| reconcile: trigger kuyruğu live'ın son satırına göre; takılan kanal "kuyruk" görünebilir | ✅ kanal ilerlemesi (son health dakikası + 60 s) |
| Provenance: dirty kontrolü models/features'ı kapsamıyordu; model hash'i yok; feature_version elle | ✅ `206696f` |
| `--resume` checkpoint'siz başlayabiliyordu; bounded bitiş satırı offset'leri eziyordu | ✅ yalnız savepoint ile; bitişte yalnız end_time |
| §7: live region_profiles'ta slot_start BIGINT olmalı | ✅ |
| UC3 warm-up 30 gün: hours_since_m3 eğitimden farklı (ilk live slotunda 27 hücre) | ✅ Spec'teki 2019-06-04'e dönüldü (S4); 2018-07-04 ek varyant, fark +0,0025 Brier skill |
| REVISED çok satırlı (2/651) | ✅ revizyon patlamasında tek REVISED satırı (`revision_debounce_s` 600 s, rapor §5.2) |
| Live katalog adımlama: katalog topic'i `--speed max` basıldığı için live'da katalog dalga formundan önce gelir | ✅ iki gecikme penceresi adımlı ölçüldü (`results/latency-instep-2026-12-06/`); 14 günlük koşular önceden yazılmış katalogla (rapor §10, sınır) |
| UC3 v1 ekstrapolasyonu | ✅ v2 log özellikleri (rapor §6.3) |
| Eğitim/doğrulama arasında 7 g purge yok (UC3) | ✅ v2'de `--purge-days 7` (rapor §6.3, §8); v1'de yok |
| REVISED → eşleşmesiz kalan adayın etiketi geri çekilmiyor | ✅ (8 Ara, `2d75ac1`) RETRACTED etiket sürümü; eski ↔ yeni kod tam tier 07-06: 7 geri çekme, diğer bütün satırlar aynı (`results/retraction-2026-12-08/`) |

## 4. Açık riskler ve ortam notları

- **Ortam:** bulut oturumu geçici (container geri alınabilir). 14 günlük tam koşu ve deneyler kalıcı bir makinede yapılmalı. Her iş commit + push ile korunur.
- **Docker yeniden başlarsa:** `infra/recover.sh`. Kursun compose'unda HDFS ve metastore için volume yok: HDFS içeriği ve Hive tabloları silinir, Kafka topic'leri kalır. Uzun koşuların sonuçları hemen `scripts/score.sh` / `scripts/export.sh` ile dışarı alınmalı. Bu bulut ortamında `dockerd` izlenen bir arka plan görevi olarak başlatılmalı (2 saat sınırı).
- **Live katalog planı (Faz 6):** spec'teki gibi katalog canlı adımlı basılmalı: `seis.catalog.feed` 2018-07-04'ten *(5 Ara: yerine S7 kararı — kanonik `seis.catalog.feed` 2000–2020 tam, warm-up job'da `uc3.warmup_from`'dan okunur)*
  (`--align-at 2019-07-04 --pace-until 2019-07-18`, waveform'la aynı `--wall-zero`). Eğitim/bounded tarih için ayrı
  `seis.catalog.history` (kursun producer'ı topic'i sabit tutuyor → `catalog_producer.TOPIC`'i değiştiren küçük bir sarmalayıcı).
  Dev tier koşularında katalog `--speed max` basıldı; UC2 kararları event-time ajandasıyla aynı kalır, yalnız gecikme ölçümleri etkilenir.
- **UC2 ajanda payı ve gecikme:** ajanda watermark'ın 10 s gerisinde çalışıyor (jitter > L için). `--speed 1` pencerelerinde UC4 end-to-end gecikmesinin çoğu bu pay olacak; gecikme bütçesinde ayrı kalem. Jitter'siz pencereler için bir override (`--agenda-slack-ms`, experiment_runs.args'a yazılır) değerlendirilecek. *(5 Ara: yapıldı — S9, pay 0, `--agenda-slack-ms`)*
- **Komut zincirleri:** `grep ERROR` eşleşme bulamazsa 1 döner; `&&` zincirinde sonraki adımı (ör. topic silme) atlar. İlk `dev-uc4` koşusu bu yüzden iki günün verisiyle koştu ve geçersiz sayıldı.
- **Live koşu sırası:** experiment_runs satırı job gönderilirken yazılır. `replay_offset_ms` (UC4 lead time için şart) dolsun diye producer önce başlatılır (`--wall-zero` ileri bir an), log satırı yazılınca live job gönderilir.
- **Jitter > L:** jitter 5 s / L 1 s'de chunk'ların üçte biri geç, UC1 günde 2 trigger üretiyor (referans kuralın sonucu; deney 2'nin bulgusu).
- **REVISED satırları:** 600 s toplanır (`uc2.revision_debounce_s`); gerçek son kararlar `py/reconcile.py` → `candidates_final`.
- **Açık dosya / bellek:** FileSink dosyaları checkpoint'te ve 5 s boşta kapanır; Flink HDFS bloğu 16 MB (Faz 4'teki OOM ve "0 of 1 minReplication" hatalarının çözümü).
- **Küçük dosyalar:** 20 yıllık UC3 özellik koşusu 14 662 dosya (ort. 7 KB). Faz 6'da 14 günlük koşuda ölçülecek; gerekirse compaction.
- **Hive:** `scripts/hive.sh` beeline'ı `--force=true` ile çalıştırır. Şema değişince ilgili tabloyu DROP edip `contract.hql` + `repair.hql`.
- **Tek partition'lı topic'ler:** kaynağı paralellik 1 ile oku; split almayan alt görev live'da watermark'ı tutar.
- **Disk:** miniSEED cache ~10 GB, Kafka ~10–15 GB (ölçülecek; mesaj sayısı chunker yüzünden ~2×).

## 5. Kaldığın yerden devam

```bash
bash infra/compose.sh up -d --build          # Kafka, HDFS, Hive, Flink (Docker yeniden başladıysa: infra/recover.sh)
(cd flink-job && mvn test && mvn -DskipTests package)
python3 -m venv .venv && . .venv/bin/activate && pip install "obspy>=1.4" fastavro pyarrow confluent-kafka pytest numpy scikit-learn matplotlib
python course-assets-v1/course-assets-v1/producers/waveform_producer.py --stations dev \
    --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z --speed max     # replay_log.jsonl'e yazar
python course-assets-v1/course-assets-v1/producers/catalog_producer.py --speed max   # UC2/UC3 için
infra/run-job.sh live    <run_id> --uc 1,2,4 --lateness-ms 1000 --model-versions eew_magnitude=v1
infra/run-job.sh bounded <run_id> --uc 1,2,4 --lateness-ms 1000 --model-versions eew_magnitude=v1
scripts/hive.sh -f infra/hive/repair.hql && scripts/score.sh <run_id> --uc 1,2,4
python py/reconcile.py export/seismic --live <live> --bounded <bounded> --tables <reconcile.py UC4 listesi>
```

### Doğrulama 2 (ayrı ajan, Faz 6 ↔ spec §5; 6 Ara) — bulgular ve durum
| Bulgu | Durum |
|---|---|
| Deney 4: alarm kaybı/fazlalığı sorgulanmamıştı | ✅ `exp4_faults.hql` §4; ufka kadar 76 = 76, 0 / 0 |
| Deney 5: Avro/Parquet sorgu süresi bütün tabloyu tarıyordu (hacim + dosya sayısı karışık) | ✅ `scripts/exp5_isolated.sh`: koşunun dosyaları; 7,52 / 2,91 (97 dosya Avro) / 1,53 s |
| UC4 "2019 live window" MAE'si yalnız iki saatlik pencereden | ✅ 14 gün scorer: MAE 0,941, 29 / 78 / 155 (`exp1/scorer_*.json`) |
| Gecikme bütçesi: M6.4'ün 6,70 s'si "fizik" değil | ✅ 3,13 s P + 3,57 s ilişkilendirme kaybı (`latency/hive_m64_first_trigger.txt`) |
| Provenance: bütün kolonlar dökülmemişti; live end_time NULL | ✅ `experiment_runs_all.txt` (34 koşu); `stop-live.sh` → `py/set_end_time.py`, geriye dönük doldurma |
| "L 5 tam 4,1 s" | ✅ 4,0–4,1 s (M6.4 4,11, M7.1 3,99) |
| Deney 2 anahtar düzeyi eşitlik kanıtsız | ✅ `exp2_keys.hql` 0 / 0 / 0 / 0 |
| Deney 4 forecast kontrolünün kapsamı; `--speed 10`; hata modeli | ✅ README + rapor |
| Deney 4 tarih yazım hatası | ✅ 2019-06-04 |
| Deney 3 v2 paralel live (catch-up değil); scorer yer tutucusu | ✅ README'de açık; v2 scorer'ı |
| Deney 1 son durum ufukla sınırlı; satır = anahtar gösterilmemişti; topic silme; paralellik sorgusu repoda yok | ✅ `exp1_extra.hql` (2 062 aday, hepsi kuyruk; satır = anahtar), `canonical_topic_offsets.txt`, `exp5_parallelism.hql` (trigger anahtarı + değer) |
| 44,8 M chunk ↔ spec ~24 M | ✅ 199 + 1 chunker × 2, + 14 515 200 heartbeat (rapor §6.5) |
| Kanıtsız ifadeler (lag 0,6 M, yanlış alarm dökümü, L1/L5 aday-tahmin farkı) | ✅ lag yumuşatıldı; `py/uc4_alarm_breakdown.py`; `lat_L1_vs_L5.hql` |
| İfade: "7,2× küçük" yalnız station_health; throughput bounded; gecikmelere run_id | ✅ |

### Doğrulama 3 (ayrı ajan, rapor + paket ↔ spec §8; 6 Ara) — bulgular ve durum
BLOCKER yok; 4 MAJOR, 15 MINOR.
| Bulgu | Durum |
|---|---|
| M1 UC1/UC2 başlık sonuçları Dev tier | ✅ tam tier resmi (§5.1/5.2 tabloları, özet tablo); UC2 örnekleri tam tierde (`results/faz6-full-2026-12-05/acceptance/`: REVISED `002a13753cf00ef3`, geç eşleşme `00380368f50805ca`, en yoğun saat 07-06 05:00 240 aday fark 0); UC3 n_30d f6-live14b-v1'de 7/2/3 eşit |
| M2 katalog dalga formuyla adımlı değil (UC2 min watermark) | ✅ açıklandı (§5.4, §10, report_notes, latency README); kod düzeltmesi yapılmadı — kullanıcı kararı |
| M3 §4 ön koşullar + eğitim/değerlendirme komutları | ✅ §4 + `requirements.txt` |
| M4 iç belgeler zip'te | ✅ `package.sh` ROADMAP/STATUS'u dışlar; AI kullanımı beyanı / grup tanımı kullanıcı kararı |
| MINOR: v2 skill Hive etiketi, spike/kalibrasyon/Ridgecrest run_id'leri, -dirty commit açıklaması, görsellerin term_png kaynağı, exp5 + spike görselleri, time-to-match ayrımı, tam tier UC1 dürüst sınırlarda, station health tekrar/boşluk, exp2 slack ifadesi, UC1 gecikme yorumu, report_notes İngilizce, demo.sh "üç sorgu" + kontrol listesi, fixture yolu, n_7d tarihi, loglarda kullanıcı yolu | ✅ |

**Kalan (kullanıcı):** isim/numara yer tutucusu → `python py/report_pdf.py docs/report/report.md docs/report/report.pdf` → commit
→ `bash scripts/package.sh`; origin'e push; M2 kod düzeltmesi isteniyor mu (Faz 6 koşularını yeniden gerektirir); v2 scorer.

### Denetim 4 (3 ayrı ajan, tüm iş ↔ spec PDF; 6 Ara) — bulgular ve durum
BLOCKER yok. Ayrıntı: `results/denetim4-2026-12-06/README.md`.
| Bulgu | Durum |
|---|---|
| contract.hql'de 6 tablo iki kez (eski kolonlar) | ✅ tek blok, 21 tablo |
| §5.5 registry'de v2 iddiası | ✅ yerel parquet 3 satır, `img/ml_registry.png` |
| UC3 "14 gün" etiketi; Brier değerleri yok | ✅ 2019-07-04 → 12-31; Brier / base-rate / skill tablosu |
| Spec §7 depolama bölümü; Parquet `*_ms` + `*_ts` sapması | ✅ rapor §3.1, §3.2 |
| UC4 dışlanan olaylar büyüklük × istasyon | ✅ §5.4 tablo |
| Sunum slaytları | ✅ `docs/presentation/seismic-pulse-trackC.pptx` (11 slayt) |
| Deney 2 scorer'ı | ✅ `results/denetim4-2026-12-06/exp2_scorer/` |
| Deney 4 scorer'ı, exp3 catch-up, katalog adımlı, checkpoint boyutu, STREAMING açıkça | ⏸ Docker gerekir; rapor §10'da "ölçülmedi" |
| Zayıf ifadeler (state, run_id'ler, REVISED zamanları, demo gerekçesi, kaynaklar, İngilizce çıktılar/grafikler) | ✅ |

**Kalan (kullanıcı):** isim/numara yer tutucusu (rapor + slayt 1); AI kullanımı beyanı kararı. Docker Desktop kapalı:
HDFS'in volume'u yok, yeniden başlatmadan önce `export/` yedeğinin güncel olduğundan emin ol.

### 6 Ara akşam — UC2 bölünmesi, katalog adımlı ölçüm, Denetim 4'ün kalanları, bağımsız rapor denetimi (branch `uc2-adimli-katalog`)
| Konu | Durum | Kanıt |
|---|---|---|
| M2: UC2 katalog watermark'ını bekliyordu | ✅ UC2 ikiye bölündü (association: trigger watermark'ı; matching: + katalog), aynı motor. `Uc2SplitTest` (20 senaryo × pay 10 s / 0); Dev günü eski ↔ yeni kod 8 tabloda satır satır aynı (eq-old-2 / eq-new-2) | `results/uc2-split-2026-12-06/` |
| Katalog adımlı ölçüm (Denetim 4 "yapılmadı") | ✅ İki pencere tam tier, katalog aynı `--wall-zero` ile: bölünmüş UC2'yle scorer kararları ve gecikme f6-lat-* ile aynı, lead time farkı ≤ 0,1 s; eski kodla puanlama gecikmesi p95 25 s, en çok 44 s, son ~30 s karara bağlanmadı | `results/latency-instep-2026-12-06/` |
| Deney 4 scorer'ı (Denetim 4 "yapılmadı") | ✅ Yeni kodla tekrar f6-exp4e: kayıp 0 / tekrar 0, ilk çıktı 29,7 s; scorer live = referans (farklar ufuktan sonraki kuyruk) | `results/exp4-f6-exp4e/` |
| Checkpoint / durum boyutu (Denetim 4 "yapılmadı") | ✅ 0,32–0,63 MB (UC1+2+4, 1 saat, 40 istasyon), 24,8 MB (UC1–UC4, UC3 katalog haritasıyla) | aynı klasörler |
| STREAMING modu açıkça | ✅ `Launcher`: `RuntimeExecutionMode.STREAMING` | kod |
| Linux'ta script'ler | ✅ demo/exp2/exp4/package venv'i buluyor; `report_pdf.py` Chromium'u buluyor | — |
| (7 Ara) Son kontrol: demo Linux'ta | ✅ Demo durdurma adımında `Permission denied` veriyordu (10 `.sh` git'te 100644; demo.sh stop-live.sh'yi doğrudan çağırıyor): bütün `.sh` 100755, `package.sh` zip'e git modunu yazıyor. Yeniden prova bölünmüş UC2'yle uçtan uca geçti, akış ve Hive satırları prova2'yle aynı | `results/demo-demo-uc2split-2/` |
| (7 Ara) Son kontrol: rapor PDF'i | ✅ Kod blokları sağda kesiliyordu (`pre` içindeki `code` 8,6 pt'yi koruyordu): `pre code { font-size: inherit }`, 6,3 pt; §3 şemasında 4 satırın sağ kenarı hizalandı; PDF 30 sayfa, yeniden üretildi. Slaytlar LibreOffice'te kontrol edildi, taşma yok | `py/report_pdf.py`, `docs/report/report.pdf` |
| (7 Ara) Son kontrol: zip kendi içinde | ✅ Zip açılınca raporun gösterdiği her yol var, `mvn -o test` 50/50, rapor testleri 183 geçti / 5 atlandı (kurs paketi açılmamışken kursun dosyalarına giden yollar ve git kontrolü atlanıyor; önce 2 test kırmızıydı) | `tests/report/` |
| (7 Ara) Son kontrol: spec §4.5 "again when the label changes" | ✅ Kodda vardı, raporda açık değildi: §5.5'e ölçüm (76 değerlendirme, 8'i revizyondan sonra yeniden), `py/label_versions.py`, yeni test | `results/latency-instep-2026-12-06/evaluation_label_versions.txt` |
| (7 Ara) Son kontrol: sözleşme DDL'i, Hive görüntüleri | ✅ 6 sözleşme tablosu kursun DDL'iyle aynı (kolon, bölüm, format); her kabul kontrolü ve deney bölümünde Hive görüntüsü var; deney 5 gecikme cümlesi scorer'a bağlandı | — |
| (8 Ara) Kod testleri (ayrı ajanın kapsam bulguları; spec şartı değil) | ✅ Java 50 → 68 test, Python `tests/py` 17 test. Eklenenler: `RunConfigTest`, `LauncherTest`, `CheckpointOrIdleRollingPolicyTest`, `DeserializersTest` (kursun producer biçimi); `Uc2PipelineTest` (Pipeline.uc2'nin iki Flink operatörü MiniCluster'da = tek motor; bilerek bozulan kodu yakaladığı denendi); `Uc1RestoreTest` … `Uc4RestoreTest` (girdi ortasında snapshot → yeni operatöre restore → çıktı kesintisiz koşuyla aynı); `ModelVectorsTest` + `tests/py/test_ml_platform.py` (gerçek koşulardan 36 tahmin, Java ve Python 1e-12'ye kadar aynı); `test_reconcile.py` (deney 1 karşılaştırıcısı), `test_score_fast.py` (indeksli eşleştirme = kursun scorer'ı). Testsiz kalan: Kafka/HDFS isteyen kısımlar (`SourceOffsets.resolve`, Launcher.main) ve shell script'leri; CI yok | `flink-job/src/test/`, `tests/py/`, `tests/vectors/` |
| (8 Ara) Testsiz kalanlar tamamlandı | ✅ UC4 etiketi geri çekme (yukarıda); Kafka entegrasyon testleri (`KafkaIntegrationTest`: offset çözümleme, bounded koşu başta kaydedilen son offset'te durur, `Launcher.main` uçtan uca; Kafka yoksa atlanır; `Launcher.chunkSource` ayrıldı, davranış aynı); script testleri (`tests/py/test_scripts.py`: shebang, `set -e`, `bash -n`, çalıştırma biti, shellcheck hata düzeyi, başvurulan dosyalar, Python araçlarının derlenmesi); uçtan uca `scripts/smoke_test.sh` (live + bounded, stop-live, Hive, export, reconcile, scorer: PASS); CI `.github/workflows/ci.yml` (Python her zaman; Java + Kafka servis konteyneri `COURSE_ASSETS_URL` secret'ı varsa; Kafka servis ayarı burada aynı imajla denendi). Java 74, Python 276 test geçiyor | `results/retraction-2026-12-08/`, `results/smoke-20261208a/` |
| Bağımsız rapor denetimi (ayrı ajan) | ✅ `docs/audit/report_audit_requirements.md` (127 şart), `tests/report/` (188 test; PDF tazeliği dışında hepsi geçiyor) — bulguları düzeltildi: Ridgecrest max_mag_7d, §5.5 run_id'leri, pencere/bölme yazımı, gecikme koşularının eşzamanlılığı, provenance boşlukları §7'de açık | `tests/report/` |
| Tam tier Hive görüntüleri | ✅ `img/hive_uc1_full.png`, `img/hive_uc4_full.png` (f6-instep-m71-L1000); Dev görüntüleri kaldırıldı | `results/latency-instep-2026-12-06/hive_*.txt` |
| Slaytlar | ✅ slayt 3, 7, 10 güncellendi (pptx ve `build_deck.js`) | — |
| Deney 3 catch-up, v2 scorer'ı | ✅ (7 Ara) bir gün ölçeğinde: log yazıldıktan sonra başlatılan v2 tam tier günü 49 s'de yakaladı; kursun scorer'ı v1/v2 (v1 = exp2-j0-L1000 birebir; v2 forecast skill 0,4105). 14 gün ölçeği yapılmadı (raporda sınır) | `results/exp3-catchup-exp3cu-v2/` |


### 10 Ara — eksik provenance satırları (branch `provenance-ekleri`)
`uc3-features-2`, `uc4-train-features-4`, `uc3-bounded-w18`, `a1-lat-s0-live`, `a1-lat-s10000-live` satırları yerel `export/seismic`'ten `py/dump_experiment_runs.py` ile `results/provenance-2026-12-06/experiment_runs_extra.txt`'e eklendi (17 satır); rapor §7 cümlesi kısaltıldı, arşivde satırı olmayan yalnız `uc3-features-1`.

### 10 Ara — teslim hazırlığı
İsim / öğrenci no rapor satır 3 ve slayt 1'de (Görkem Ege Akıncı — 05220000315, Mert Akyıldız — 05220000358); AI kullanımı beyan edilmiyor (grup kararı). PDF ve slaytlar yeniden üretildi, zip `bash scripts/package.sh` ile. Rapor testleri 187 geçti; 2 kırmızı yalnız Windows ortamından (test_a1: kurs paketi `course-assets-v1/course-assets-v1/` iç içe; test_a4: pdftotext çıktısı cp1252 okunuyor, UTF-8 ile içerik kontrolü geçti).

### 27 Ara — ikinci son inceleme ve düzeltmeler (branch `review2-duzeltmeleri`)
Bütün iş spec'e göre yeniden okundu, kritik koşular tekrarlandı (kill testi 0 / 0; sayılar raporla aynı). Düzeltilenler: zip'ten
(git'siz) job ve eğitim başlatma (`COMMIT` dosyası), iki betikte eksik `--cache`, rapor §4'ün adımları (`.venv`, `unzip -d`,
`export.sh`, `--register-only`). Raporda matched rate'in açıklaması, 35/40 istasyon, 78 kaçırma ve 155 yanlış alarmın dökümü,
deney 2'nin istasyon ayrımı, 45 olay, uzaklıklar; yeni Ek A (scorer JSON'ları, `py/report_appendix.py`). Yeni sayıların kanıtı:
`results/review-2026-12-27/`. Resmi koşular, kurallar ve modeller değişmedi.
