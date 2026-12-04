# Seismic Pulse — Durum ve eksikler

> Bu dosya her çalışma oturumunun sonunda güncellenir. Yeni oturum buradan başlar.
> Plan: `docs/ROADMAP.md` · Spec: `Seismic_Pulse_Term_Project.pdf` · Teslim + sunum: **30 Aralık 2026**.

**Son güncelleme:** 4 Aralık 2026 · Branch: `faz0-dogrulama` (fork `mertcoder/seismic-pulse`) · Asıl repoya henüz PR açılmadı.

## 1. Fazlar

| Faz | Plan | Durum | Kanıt |
|---|---|---|---|
| 0 — Kurulum + spike | 3–6 Ara | ✅ Bitti (2 küçük eksik, §3) | `results/spike-dev-2026-12-04/` |
| 1 — Ortak altyapı | 7–8 Ara | ✅ Bitti (erken) | `results/faz1-dev-2026-12-04/` |
| 2 — UC1 istasyon trigger'ları | 9–12 Ara | ✅ Bitti (erken) | `results/faz2-dev-2026-12-04/` |
| 3 — UC2 adaylar + eşleştirme | 13–15 Ara | ✅ Bitti (erken) | `results/faz3-dev-2026-12-04/` |
| İnceleme (Faz 0–3) | — | ✅ Bulgular düzeltildi | `results/review-fixes-2026-12-04/` |
| 4 — UC3 bölge profilleri + tahmin | 16–18 Ara | ✅ Bitti (erken) | `results/faz4-dev-2026-12-04/` |
| 5 — UC4 erken büyüklük + ML platformu | 19–21 Ara | ⏳ Sıradaki | — |
| 6 — Tam veri + 5 deney | 22–26 Ara | ☐ | — |
| 7 — Rapor, paket, demo | 27–29 Ara | ☐ | — |

## 2. Neler var (kod)

| Parça | Dosya | Not |
|---|---|---|
| Launcher (live/bounded tek giriş) | `flink-job/.../Launcher.java`, `RunConfig.java` | Offset'ler başta sabitlenir; bounded kaydedilen son offset'te durur; `--start/--end` Kafka timestamp'i; run_id benzersiz |
| Tek pipeline grafiği | `Pipeline.java` | `--uc 1,2,3` hazır; 4 "henüz uygulanmadı" hatası verir; `--uc 3` tek başına waveform okumaz |
| UC3 | `uc3/Uc3Engine.java`, `Uc3Operator.java`, `Cells.java`, `Uc3Params.java`; `features/f1/cell_rates.csv` (`py/uc3_static.py`) | Son sürüm haritası, slot başına 140 hücre × 8 özellik, tahmin + base-rate, t + 14 g etiket ve değerlendirme; topic sırasıyla (live = bounded) |
| Ortak ML platformu (kısmen) | `ml/Model.java`, `py/ml_platform.py`, `py/uc3_train.py`, `models/forecast_m3_7d/v1.json` | Tek JSON biçimi ve skorlama (linear/logistic) Java = Python; labels_avro, evaluation_avro tabloları |
| UC2 | `uc2/Uc2Engine.java`, `Uc2Operator.java`, `Uc2Params.java`, `CatalogMsg.java`, `CatalogDeserializer.java` | Tek anahtarlı event-time ajandası; association + scorer'la aynı eşleştirme kuralı; candidates_avro (+ ek kolon `state_event_ms`) |
| Katalog kaynağı | `Launcher.java` | Live ve bounded 2019-06-04'ten (`uc3.warmup_from`); paralellik 1; bounded son offset'i başta kaydedilir |
| UC1 | `uc1/Uc1.java`, `Uc1Operator.java`, `StationState.java`, `Uc1Params.java`, `TriggerEvent.java`, `common/Stations.java` | Kursun `reference_uc1`'i birebir; keyBy(partition), kararlar partition sırasına bağlı; triggers_avro + station_health_avro |
| Reconciliation | `py/reconcile.py` | Sözleşme tablolarını deterministik anahtarlarla karşılaştırır; farkları sınıflandırır (deney 1'in aracı) |
| Partition saati | `common/PartitionClock.java`, `HeartbeatWatermarks.java` | Spike/UC'siz koşu için; UC1 kendi partition saatini tutar. Kaynak watermark'ı L + 2 s geride (UC2'ye giden trigger'lar geç kalmasın) |
| Kurallar | `rules/v1.yaml`, `common/Rules.java` | Spec eşikleri; jar'a gömülü; sha256 experiment_runs'ta |
| Sözleşme sink'leri | `common/Contract.java`, `ContractSink.java` | Live → Avro (kursun şeması); bounded → Parquet (aynı kolonlar + `*_ts` TIMESTAMP); dizin `/seismic/<mode>/<tablo>/…/dt=` |
| experiment_runs | `common/ExperimentRuns.java` | Koşu başına tek Parquet dosyası; live başta, bounded bitişte yazar |
| Hive | `infra/hive/contract.hql`, `repair.hql`, `uc2_acceptance.hql`, `spike.hql` | Live Avro + `*_bounded` Parquet ikizleri; UC2 kabul sorguları |
| Script'ler | `infra/compose.sh`, `infra/run-job.sh`, `infra/flink-run.sh`, `infra/recover.sh`, `scripts/score.sh`, `scripts/hive.sh`, `scripts/export.sh`, `scripts/load_catalog_csv.sh` | |
| Spike (Faz 0) | `flink-job/.../spike/`, `py/spike_compare.py` | Tarihsel kanıt; yeni kod `Launcher` üzerinden |
| Testler | `mvn test` (31 test) | Spike pipeline, partition saati, kurs test vektörleri, kurallar, sözleşme sink'leri, experiment_runs, UC1 fixture'ları (10 vaka × saf + Flink), UC1 health boşlukları, UC2 motoru (7), UC3 (kurs revizyon fixture'ları, pencereler, etiketler), model skorlama |

## 3. Eksikler — spec'e göre kontrol listesi

### Hocaya sorulacaklar
- [ ] Kurs chunker'ı 2 s yerine 199 + 1 örneklik chunk üretiyor (aşağıda).
- [ ] Scorer `final_candidates` aynı rütbedeki satırlar (ör. iki REVISED) arasında zamana bakmıyor; eşitlikte dosya sırası
      belirliyor. REVISED satırlarını 600 s toplayarak etkiyi 2/651 eşleşmeye indirdik; kalanı scorer'ın yorumu.

### Faz 0'dan kalan
- [ ] Hive ekran görüntüleri (rapor için; şimdilik sorgu çıktıları metin).
- [ ] 14 gün × 40 istasyon miniSEED indirmesi (`scripts/prefetch_waveforms.py`, ~6–10 GB). Kalıcı bir makinede yapılmalı; bulut oturumu geçici.
- [ ] **Hocaya sor:** kurs chunker'ı (`seismohelpers.miniseed_to_chunks`) 8 ms ızgara kayması yüzünden 2 s yerine 199 + 1 örneklik chunk üretiyor (Dev tier'in 5 istasyonunun hepsinde). Mesaj sayısı ~2×. Bilinen/kabul edilen bir durum mu?

### UC1 (15 puan) — Faz 2 ✅
- [x] Reorder buffer (L = 1 s / 5 s), dedupe (seed_id + start), too-late (boşluk sayılır), heartbeat sinyale girmez
- [x] Band-pass + recursive STA/LTA state'i chunk'tan chunk'a (kursun `Dsp` helper'ı)
- [x] TRIGGER_ON > 4.0 / OFF < 1.5 (eşikler kural dosyasından); > 1 s boşlukta reset + 30 s warm-up; 1 örneklik bitişik chunk boşluk değil
- [x] Dakikalık station_health (chunks, duplicates, chunks_too_late, gap_seconds, mean_delay_ms)
- [x] Kabul: 10/10 fixture vakası birebir; Dev tier 2019-07-06 scorer: precision 0,401, recall 0,384, trigger − pick medyan 100 ms / p95 1639 ms (`dev-uc1-bounded-2`); live = bounded
- [ ] Rapor için: L = 5 s ile aynı gün, tam tier (40 istasyon) koşusu ve scorer'ı (Faz 6); Hive ekran görüntüsü
- [ ] İsteğe bağlı: precision/recall iyileştirmesi (ör. açık trigger sırasında yeni varış) — yalnız zaman kalırsa, v1 her zaman raporlanır

### UC2 (15 puan) — Faz 3 ✅
- [x] Associator 15 s / 150 km; PRELIMINARY (3.) / CONFIRMED (4.) / DISCARDED; deterministik candidate_id
- [x] Matcher: scorer'la aynı skor, greedy 1-1, eşitlik kuralı; ±60 s yeniden eşleştirme (REVISED); 24 h → UNMATCHED; geç katalog → MATCHED; PENDING_VALIDATION
- [x] İki girdili mantık state'te tamponlanıp event-time sırasıyla (live = bounded)
- [x] Kabul (Dev tier 07-06, `dev-uc2-bounded-2`): matched rate 0,902, false/day 71, DISCARDED 0,293, time-to-match medyan 374 s; REVISED örneği `00955bf5e478b9ee`; UNMATCHED→MATCHED `6d90f2d35b370f81`; yoğun saat 19:00 UTC 51 aday, live = bounded 0 fark, 1-1
- [ ] Tam tier (40 istasyon) ve 14 gün koşusu (Faz 6); katalog recall orada ölçülecek (Dev tier'de 0,27); Hive ekran görüntüleri
- [ ] İsteğe bağlı: daha iyi association/matcher — yalnız zaman kalırsa

### UC3 (15 puan) — Faz 4 ✅
- [x] Katalog topic'i (feed'in tamamı 2000→2020; live koşu 2019-06-04'ten, job içinde süzülür)
- [x] event_id → son sürüm haritası; slot tick'te 140 hücre × 8 özellik (point-in-time, origin_time ile, revizyon hücre değiştirebilir); is_warmup
- [x] Uzun vadeli hücre oranları 2000–2017 (`features/f1`); bounded 2000→2020 = eğitim seti; lojistik regresyon JSON; base-rate
- [x] Etiketler + gecikmeli etiket join'i (t + 14 g; öncesi PENDING_LABEL, satır yok) → labels_avro, evaluation_avro
- [x] region_profiles_pq sink'i (live Avro / bounded Parquet, slot_start TIMESTAMP)
- [x] Kabul: revizyon fixture'ları (9/9); ilk live slotunda 3 hücre n_30d = Hive (7/2/3); Brier skill 2018 0,287, 2019 0,281; kalibrasyon ve Ridgecrest grafikleri + paragraf (`results/faz4-dev-2026-12-04/README.md`); live = bounded
- [ ] v2 (deney 3): `rate_ratio_7d` ekstrapolasyonu yüzünden v1, en yoğun artçı günlerinde ~0 veriyor → log dönüşümlü özellikler (model JSON'una dönüşüm alanı, Java + Python) + yeni default'lu tahmin alanı
- [ ] Hive ekran görüntüleri

### UC4 (10 puan) — Faz 5
- [ ] Trigger'dan sonraki 3 s'de Pd/τc; PRELIMINARY'de 3 istasyon özellikleri + mean_log_dist; M̂; alert ≥ 4.0; üç wall-clock alanı
- [ ] Eğitim: training window'larını aynı UC1+UC2 koduyla bounded koş; P pick ±1 s; dışlananlar raporu
- [ ] İki `--speed 1` penceresi: 07-04 17:00–18:00 (M6.4), 07-06 02:45–03:45 (M7.1)
- [ ] Kabul: MAE 2018/2019, hit/miss/false alarm, latency p50/p95, şehir başına lead time + kör bölge, L 1/5 s gecikme bütçesi, büyük depremleri küçümseme

### Ortak ML platformu (§4.5) — Faz 4–5
- [x] Model JSON biçimi + tek skorlama fonksiyonu (Java `ml/Model`, Python `py/ml_platform.py`, aynı test vektörü)
- [x] predictions (sözleşme), labels ve evaluation tabloları (model_name kolonlu); gecikmeli etiket join'i (UC3)
- [ ] training_sets ve model_registry tabloları (HDFS + Hive); UC4 de aynı platformu kullanacak
- [ ] UC4 eğitimi (training window'ları aynı UC1+UC2 koduyla bounded)

### Kappa (15 puan)
- [x] Spike (4 madde) — `results/spike-dev-2026-12-04/`
- [x] Provenance altyapısı: experiment_runs satırı, run_id benzersizliği (her rapor sayısı bir run_id'ye bağlanmalı)
- [ ] Deney 1 — reconciliation: 14 gün live → bounded, deterministik anahtarlarla diff (`*_wall_ms` ve `mean_delay_ms` hariç), her fark sınıflandırılmış
- [ ] Deney 3 — v2: `rules/v2.yaml` (on 3.5) + bir modelin v2'si (yeni, default'lu alan); yeni consumer group; Hive'da v1/v2; Avro schema evolution; switch/rollback

### Robustness (20 puan) — Faz 6
- [ ] Deney 2 — geç veri: 1 gün × jitter 0/5 × L 1/5 s; trigger/aday sayıları + too-late
- [ ] Deney 4 — fault tolerance: M7.1 saatinde kill → restart; Hive ile kayıp/tekrar yok; garanti adı; recovery süresi
- [ ] Deney 5 — performans: 14 gün `--speed max`, parallelism 1/2/4; iki `--speed 1` penceresinde latency; Avro vs Parquet bayt + sorgu süresi

### Rapor + demo (10 puan) — Faz 7
- [ ] Rapor: isim/numara, track gerekçesi, spike, deployment diyagramı, nasıl çalıştırılır, her kabul kontrolü ve deney için bölüm (run_id + scorer JSON + Hive ekran görüntüsü), zor veri problemleri, diğer track'ler, dürüst sınırlar, SCEDC/SCSN DOI
- [ ] Demo: kısa pencere replay → trigger/aday akışı → Hive sorgusu (prova + yedek video)
- [ ] Teslim .zip: kod, config, DDL, Avro şemaları, kural ve model JSON'ları

## 4. Açık riskler ve ortam notları

- **Ortam:** bulut oturumu geçici (container geri alınabilir). 14 günlük tam koşu ve deneyler kalıcı bir makinede yapılmalı. Her iş commit + push ile korunur.
- **Docker yeniden başlarsa:** `infra/recover.sh` çalıştırılır. Kursun compose'unda HDFS ve metastore için volume yok: HDFS içeriği ve Hive tabloları silinir, Kafka topic'leri kalır. Uzun koşuların sonuçları hemen `scripts/score.sh` ile dışarı alınmalı.
- **Live koşu sırası:** experiment_runs satırı job gönderilirken yazılır. `replay_offset_ms` (UC4 lead time için şart) dolsun diye producer önce başlatılır (`--wall-zero` ileri bir an), log satırı yazılınca live job gönderilir.
- **Jitter > L:** jitter 5 s / L 1 s'de chunk'ların üçte biri geç, UC1 günde 2 trigger üretiyor (referans kuralın sonucu; deney 2'nin bulgusu). UC2 ajandası watermark'ın 10 s gerisinde çalışır.
- **REVISED satırları:** 600 s toplanır (`uc2.revision_debounce_s`); kalan çok satırlı vakalar raporda açıklanır. Gerçek son kararlar `py/reconcile.py` → `candidates_final`.
- **Açık dosya / bellek:** FileSink dosyaları checkpoint'te ve 5 s boşta kalınca kapanır; Flink HDFS bloğu 16 MB. Bu olmadan hızlı replay'de dt=gün bucket'ları OOM'a ve datanode'un "0 of 1 minReplication" hatasına yol açtı (Faz 4).
- **Küçük dosyalar:** 20 yıllık UC3 özellik koşusu 14 662 dosya (ort. 7 KB). Faz 6'da 14 günlük koşuda ölçülecek; gerekirse compaction.
- **Hive:** `scripts/hive.sh` beeline'ı `--force=true` ile çalıştırır (bir ifade hata verse de devam). Şema değişince ilgili tabloyu DROP edip `contract.hql` + `repair.hql`.
- **Tek partition'lı topic'ler:** kaynağı paralellik 1 ile oku; split almayan alt görev live'da watermark'ı tutar (Faz 3'te ölçüldü).
- **Bu bulut ortamında:** elle başlatılan `dockerd` iki kez sonlandı; daemon'u izlenen bir arka plan görevi olarak başlatmak gerekiyor.
- **Küçük dosyalar:** checkpoint 60 s; 14 günlük live koşuda dosya sayısı ölçülecek, gerekirse compaction (ROADMAP Faz 1 notu).
- **Disk:** miniSEED cache ~10 GB, Kafka ~10–15 GB (ölçülecek; mesaj sayısı chunker yüzünden ~2× olabilir).

## 5. Kaldığın yerden devam

```bash
bash infra/compose.sh up -d --build          # Kafka, HDFS, Hive, Flink (Docker yeniden başladıysa: infra/recover.sh)
(cd flink-job && mvn test && mvn -DskipTests package)
python3 -m venv .venv && . .venv/bin/activate && pip install "obspy>=1.4" fastavro pyarrow confluent-kafka pytest
python course-assets-v1/course-assets-v1/producers/waveform_producer.py --stations dev \
    --start 2019-07-06T03:00:00Z --end 2019-07-06T04:00:00Z --speed 60       # replay_log.jsonl'e yazar
infra/run-job.sh live  <run_id> --uc 1 --lateness-ms 1000
infra/run-job.sh bounded <run_id> --uc 1 --lateness-ms 1000
scripts/hive.sh -f infra/hive/repair.hql && scripts/score.sh <run_id> --uc 1
```

**Sıradaki iş (Faz 5, UC4):** trigger'dan sonraki 3 s'de Pd/τc (counts → m/s, kursun `Dsp.pdTauc`), PRELIMINARY'de ilk 3 istasyonun özellikleri + mean_log_dist → M̂ (linear model JSON), M̂ ≥ 4 → alert; üç wall-clock alanı. Eğitim: training window'larını (2010–2018) bir training topic'ine bas, aynı UC1+UC2 kodunu bounded koş, P pick ±1 s doğrulaması, dışlananlar raporu; train 2010–17 / val 2018. Ortak ML tabloları (training_sets, model_registry). İki `--speed 1` gecikme penceresi Faz 6'ya kalabilir.
