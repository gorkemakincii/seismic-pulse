# Seismic Pulse — Durum ve eksikler

> Bu dosya her çalışma oturumunun sonunda güncellenir. Yeni oturum buradan başlar.
> Plan: `docs/ROADMAP.md` · Spec: `Seismic_Pulse_Term_Project.pdf` · Teslim + sunum: **30 Aralık 2026**.

**Son güncelleme:** 4 Aralık 2026 · Branch: `faz0-dogrulama` (fork `mertcoder/seismic-pulse`) · Asıl repoya henüz PR açılmadı.

## 1. Fazlar

| Faz | Plan | Durum | Kanıt |
|---|---|---|---|
| 0 — Kurulum + spike | 3–6 Ara | ✅ Bitti (2 küçük eksik, §3) | `results/spike-dev-2026-12-04/` |
| 1 — Ortak altyapı | 7–8 Ara | ✅ Bitti (erken) | `results/faz1-dev-2026-12-04/` |
| 2 — UC1 istasyon trigger'ları | 9–12 Ara | ⏳ Sıradaki | — |
| 3 — UC2 adaylar + eşleştirme | 13–15 Ara | ☐ | — |
| 4 — UC3 bölge profilleri + tahmin | 16–18 Ara | ☐ | — |
| 5 — UC4 erken büyüklük + ML platformu | 19–21 Ara | ☐ | — |
| 6 — Tam veri + 5 deney | 22–26 Ara | ☐ | — |
| 7 — Rapor, paket, demo | 27–29 Ara | ☐ | — |

## 2. Neler var (kod)

| Parça | Dosya | Not |
|---|---|---|
| Launcher (live/bounded tek giriş) | `flink-job/.../Launcher.java`, `RunConfig.java` | Offset'ler başta sabitlenir; bounded kaydedilen son offset'te durur; `--start/--end` Kafka timestamp'i; run_id benzersiz |
| Tek pipeline grafiği | `Pipeline.java` | Şimdilik yalnız `PartitionClock`; `--uc` verilirse "henüz uygulanmadı" hatası |
| Partition saati ("too late") | `common/PartitionClock.java`, `HeartbeatWatermarks.java` | Kararı partition'ın kendi heartbeat saati verir: live = bounded |
| Kurallar | `rules/v1.yaml`, `common/Rules.java` | Spec eşikleri; jar'a gömülü; sha256 experiment_runs'ta |
| Sözleşme sink'leri | `common/Contract.java`, `ContractSink.java` | Live → Avro (kursun şeması); bounded → Parquet (aynı kolonlar + `*_ts` TIMESTAMP); dizin `/seismic/<mode>/<tablo>/…/dt=` |
| experiment_runs | `common/ExperimentRuns.java` | Koşu başına tek Parquet dosyası; live başta, bounded bitişte yazar |
| Hive | `infra/hive/contract.hql`, `repair.hql`, `spike.hql` | Live Avro + `*_bounded` Parquet ikizleri |
| Script'ler | `infra/compose.sh`, `infra/run-job.sh`, `infra/flink-run.sh`, `infra/recover.sh`, `scripts/score.sh`, `scripts/hive.sh` | |
| Spike (Faz 0) | `flink-job/.../spike/`, `py/spike_compare.py` | Tarihsel kanıt; yeni kod `Launcher` üzerinden |
| Testler | `mvn test` (8 test) | Spike pipeline, partition saati, kurs test vektörleri, kurallar, sözleşme sink'leri, experiment_runs |

## 3. Eksikler — spec'e göre kontrol listesi

### Faz 0'dan kalan
- [ ] Hive ekran görüntüleri (rapor için; şimdilik sorgu çıktıları metin).
- [ ] 14 gün × 40 istasyon miniSEED indirmesi (`scripts/prefetch_waveforms.py`, ~6–10 GB). Kalıcı bir makinede yapılmalı; bulut oturumu geçici.
- [ ] **Hocaya sor:** kurs chunker'ı (`seismohelpers.miniseed_to_chunks`) 8 ms ızgara kayması yüzünden 2 s yerine 199 + 1 örneklik chunk üretiyor (Dev tier'in 5 istasyonunun hepsinde). Mesaj sayısı ~2×. Bilinen/kabul edilen bir durum mu?

### UC1 (15 puan) — Faz 2
- [ ] Reorder buffer (L = 1 s / 5 s), dedupe (seed_id + start), too-late yan çıkışı (boşluk sayılır), heartbeat sinyale girmez
- [ ] Band-pass + recursive STA/LTA state'i chunk'tan chunk'a (kursun `Dsp` helper'ı)
- [ ] TRIGGER_ON > 4.0 / OFF < 1.5; > 1 s boşlukta reset + 30 s warm-up; 1 örneklik bitişik chunk boşluk değil
- [ ] Dakikalık station_health (chunks, duplicates, chunks_too_late, gap_seconds, mean_delay_ms)
- [ ] Kabul: 5 sıralama fixture'ı × L 1/5 s = `ordering_expected.json`; scorer UC1 precision/recall/latency

### UC2 (15 puan) — Faz 3
- [ ] Associator 15 s / 150 km; PRELIMINARY (3.) / CONFIRMED (4.) / DISCARDED; deterministik candidate_id
- [ ] Matcher: skor, greedy 1-1, eşitlik kuralı; revizyonda ±60 s yeniden eşleştir (REVISED); 24 h → UNMATCHED; geç katalog → MATCHED; PENDING_VALIDATION
- [ ] İki girdili mantık state'te tamponlanıp event-time timer'ıyla (yoksa live ≠ bounded)
- [ ] Kabul: matched rate, false/day, DISCARDED payı, time-to-match; 1 REVISED + 1 UNMATCHED→MATCHED örneği; yoğun artçı saati replay sonrası aynı (Hive)

### UC3 (15 puan) — Faz 4
- [ ] Katalog topic'i (catalog producer) + live koşu 2019-06-04'ten (`OffsetsInitializer.timestamp`)
- [ ] event_id → son versiyon haritası; slot tick'te 140 hücre × 8 özellik (`available_at ≤ t`, origin_time ile sayım); is_warmup
- [ ] Uzun vadeli oranlar 2000–2017 (statik); bounded 2000→2019 = eğitim seti; lojistik regresyon JSON; base-rate
- [ ] Etiketler + gecikmeli etiket join'i (PENDING_LABEL ≠ 0, label_cutoff = t + 14 gün)
- [ ] `region_profiles_pq` sink'i (sözleşmesi Parquet + `slot_start` TIMESTAMP; Avro şeması kursta yok, yazılacak)
- [ ] Kabul: 3 hücre n_30d = bağımsız Hive sorgusu; revizyon fixture'ları; Brier + skill 2018/2019; 10 kutulu kalibrasyon; Ridgecrest grafiği + paragraf

### UC4 (10 puan) — Faz 5
- [ ] Trigger'dan sonraki 3 s'de Pd/τc; PRELIMINARY'de 3 istasyon özellikleri + mean_log_dist; M̂; alert ≥ 4.0; üç wall-clock alanı
- [ ] Eğitim: training window'larını aynı UC1+UC2 koduyla bounded koş; P pick ±1 s; dışlananlar raporu
- [ ] İki `--speed 1` penceresi: 07-04 17:00–18:00 (M6.4), 07-06 02:45–03:45 (M7.1)
- [ ] Kabul: MAE 2018/2019, hit/miss/false alarm, latency p50/p95, şehir başına lead time + kör bölge, L 1/5 s gecikme bütçesi, büyük depremleri küçümseme

### Ortak ML platformu (§4.5) — Faz 4–5
- [ ] Model JSON formatı + tek skorlama fonksiyonu (linear/logistic); training_sets, model_registry, predictions, labels, evaluation tabloları; aynı özellik fonksiyonları eğitimde ve live'da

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
- **Bu bulut ortamında:** elle başlatılan `dockerd` iki kez sonlandı; daemon'u izlenen bir arka plan görevi olarak başlatmak gerekiyor.
- **Küçük dosyalar:** checkpoint 60 s; 14 günlük live koşuda dosya sayısı ölçülecek, gerekirse compaction (ROADMAP Faz 1 notu).
- **Disk:** miniSEED cache ~10 GB, Kafka ~10–15 GB (ölçülecek; mesaj sayısı chunker yüzünden ~2× olabilir).
- **Karar bekleyen:** `.gitignore` hâlâ `Seismic_Pulse_Term_Project.pdf` satırını içeriyor; dosya commit'li olduğu için etkisiz. Silinmesi kullanıcının onayına bağlı.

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

**Sıradaki iş (Faz 2):** UC1'i önce saf Java sınıfı + fixture testleri olarak yaz (`fixtures/ordering_*.jsonl` → `ordering_expected.json`, 10 vaka), sonra `Pipeline`'a bağla, Dev tier'de koş ve scorer UC1 çıktısını kaydet.
