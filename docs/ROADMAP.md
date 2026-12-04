# Seismic Pulse — Roadmap (tek kişi + Claude Code)

Başlangıç: 3 Aralık 2026 · Teslim + sunum: 30 Aralık 2026 · Kalan: ~27 gün
Tek otorite: `Seismic_Pulse_Term_Project.pdf`. **Güncel durum ve eksikler: `docs/STATUS.md`.** Paket: `course-assets-v1/course-assets-v1/` (SHA-256 doğrulandı).

## 1. Amaç ve öncelik sırası

Notlandırma "veri sistemini" tartıyor: doğruluk, yeniden oynatılabilirlik, ölçülmüş davranış.
"Temiz ve tekrar üretilebilir bir pipeline'daki mütevazı model, kimsenin tekrar üretemediği iyi sayıdan iyidir."
Bu yüzden:

- **Hedef:** 4 UC'yi referans yöntemlerle (baseline) eksiksiz çalıştırmak, 6 deneyi koşmak, her sayıyı bir `run_id`'ye bağlamak.
- **Hedef değil:** Referans yöntemi geçen akıllı association / matcher / model. Sadece zaman kalırsa.
- **Başarısızlık sayılır (çalışsa bile):** live ve bounded farklı kod yolu kullanıyorsa; sayılar run_id'siz ise; scorer contract tablolarını okuyamıyorsa.

## 2. Track seçimi: **Track C — Flink 2.x DataStream, Java**

| | Spark (A) | Kafka Streams (B) | **Flink (C)** |
|---|---|---|---|
| Bounded run | AvailableNow; mikro-batch sınırları watermark'ı ve "too late" kararlarını değiştirir → live/bounded farkı | Kendimiz yazmalıyız (end offset'te dur) | Bounded KafkaSource, STREAMING modu: live ile aynı semantik |
| HDFS yazımı | File sink var | Yok (Connect lisansı / kendi sink'imiz) | FileSink + Avro/Parquet writer hazır |
| Keyed state + timer | transformWithStateInPandas (yeni, Python↔JVM maliyetli) | Processor API | KeyedProcessFunction + event-time timer — UC1/UC2 için birebir |
| 24M mesaj throughput | Python state işlemi yavaş | İyi | İyi |
| Eğitim | MLlib zorunlu | Python | Python (scikit-learn) |
| Hazır helper | Python | Java | Java (`edu.hpdp.seismo.Dsp`, test vektörleriyle) |

Gerekçe: Kappa (live = bounded) ve fault-tolerance deneyleri puanın büyük kısmı; Flink bunları
en az özel kodla veriyor. Java 21 makinede kurulu, Flink Docker'da (Linux) çalışacağı için
Windows'taki Hadoop/winutils sorunları yok. Bedeli: 1.x → 2.x API değişikliği; spike bunu erken yakalar.

Dil dağılımı: **Java** = Flink job'ları + model skorlama · **Python** = producer'lar (hazır), eğitim,
scorer, diff/rapor scriptleri, grafikler.

## 3. Mimari (taslak)

```
 waveform_producer.py ──► seis.waveform.chunks (12p, key=seed_id) ─┐
 catalog_producer.py  ──► seis.catalog.feed    (1p, key=event_id) ─┤
                                                                    ▼
                         ┌─────────────── Flink job "seismic-pulse" (--mode live|bounded) ───────────────┐
  chunks ─► Station (keyBy seed_id): reorder(L), dedupe, too-late side output, gap→reset+30s warm-up,     │
            bandpass + STA/LTA state, TRIGGER_ON/OFF, 3 s P-penceresi → Pd/τc, dakikalık health          │
  triggers + pwave feats ─► Associator (tek key): 15 s / 150 km, PRELIMINARY/CONFIRMED/DISCARDED          │
                             └─► UC4 skorlama (3. istasyon penceresi tamamlanınca) → prediction + alert   │
  candidates + catalog ─► Matcher (tek key): skor eşleştirme, revizyon ±60 s, 24 h → UNMATCHED            │
  catalog ─► RegionProfiles (tek key): event_id→son versiyon haritası, slot tick → 140 hücre özelliği     │
             └─► forecast_m3_7d + base-rate skorlama                                                      │
                         └────────────────────────────────────────────────────────────────────────────────┘
  Çıkış: live → Avro FileSink (/seismic/live/...) + Kafka (seis.triggers, seis.candidates, seis.alerts)
         bounded → Parquet FileSink (/seismic/bounded/...)
  Hive: EXTERNAL tablolar, partition dizinleri rule_version=/dt= veya model_name=/model_version=/dt=, MSCK REPAIR
```

Tasarım kuralları:
- Tek job, `--uc` bayrağıyla parça seçimi (UC4 eğitiminde aynı UC1+UC2 kodu training topic'inde koşar).
- Tüm eşikler `rules/v1.yaml` (`rule_version`), modeller `models/<name>/<version>.json`; tek skorlama fonksiyonu (linear | logistic).
- Deterministik id'ler: `trigger_id = hash(seed_id, kind, trigger_event_ms)`, `candidate_id = hash(first_trigger_ms, first_station)`.
- Durum değişiklikleri append-only satır olarak yazılır (scorer en "ileri" state'i seçiyor).
- FileSink dosyalarına `.avro` / `.parquet` uzantısı verilmeli — scorer `*.avro` / `*.parquet` glob'luyor.
- Scorer kuralları: UC3 → `predictions_avro`, `model_name=forecast_m3_7d`, `entity_id=<hücre id>` (örn. `35.5_-118.0`, güneybatı köşesi); UC4 → `model_name=eew_magnitude`, `entity_id=candidate_id`; lead time için `experiment_runs.replay_offset_ms` + `replay_speed=1`.

## 4. Fazlar

Her faz: hedef → işler → **bitti kriteri**. Her fazı ayrı bir Claude Code oturumunda başlatıp
önce o fazın ayrıntılı planını yazdırmak, sonra uygulamak önerilir.

### Faz 0 — Kurulum ve teknoloji spike'ı (3–6 Ara)
- Proje iskeleti: git repo, `course-assets/` (paketin kendisi, değiştirilmez), `flink-job/` (Maven), `py/` (eğitim/script), `infra/`, `rules/`, `models/`, `docs/`.
- Python venv: obspy, fastavro, pyarrow, confluent-kafka, pytest, scikit-learn, matplotlib. `pytest seismohelpers`, `scorer/test_scorer.py` geçsin.
- Java helper'ları: `VectorTest` test vektörlerini üretsin.
- docker-compose: kursun compose'u + kendi override'ımız (Flink JobManager + TaskManager, Hadoop/Avro/Parquet jar'ları, checkpoint dizini HDFS'te).
- Dev tier (5 istasyon, 2019-07-06) S3'ten indir; 1 saati Kafka'ya bas.
- **Spike** (raporda ayrı bölüm, Kappa puanı içinde):
  1. keyed state taşıyan bir job,
  2. sessiz partition'da event-time timer'ın ateşlemesi (heartbeat + `withIdleness`),
  3. aynı stateful job'ın live ve bounded koşusunda birebir aynı çıktı,
  4. Flink'in yazdığı Avro'yu Hive tablosunun okuması (+ Parquet TIMESTAMP'i Hive 4'ün okuması).
- **Arka plan işi:** 14 gün × 40 istasyon miniSEED indirmesini başlat (~6–10 GB).
- **Bitti:** 4 spike maddesi kanıtlı (komut + çıktı + Hive sorgusu ekran görüntüsü), sürüm matrisi sabit (Flink 2.1/2.2 + uyumlu Kafka connector).
- **Durum (4 Ara):** spike'ın 4 maddesi Dev tier'de kanıtlandı → `results/spike-dev-2026-12-04/` (jitter 0 ve 5 ile live = bounded,
  Avro + Parquet TIMESTAMP Hive'da okunuyor). `mvn test` kursun Java test vektörlerini de çalıştırıyor. Eksik: Hive ekran görüntüleri
  (sorgu çıktısı metin olarak var), 14 günlük miniSEED indirmesi (kalıcı bir makinede yapılmalı; bulut oturumu geçici).
- **Faz 0'dan çıkan tasarım kararları (sonraki fazlar buna uyar):**
  - "Too late" kararı global watermark'la değil, `PartitionClock` (keyBy partition) ile partition'ın kendi saatine göre verilir.
    Global watermark tüm partition'ların minimumudur ve okuma hızına bağlıdır; bounded'da farklı karar verir.
  - Event-time timer'lar en uzun chunk süresi (2 s) kadar geç kurulur; dakikası kapanmışken gelen zamanında chunk ayrı yan çıkışa gider (beklenen 0).
  - `withIdleness` varsayılan olarak kapalı; heartbeat'ler sessiz partition'ları taşır. Job producer'dan önce başlayınca
    idleness tüm split'leri idle sayıp watermark'ı ilk uyanan partition'a göre ilerletiyordu (ölçüldü, `before-fix/`).
  - Kurs chunker'ı 2 s yerine 199 + 1 örneklik parçalar üretiyor (8 ms ızgara kayması): UC1 bunu boşluk saymamalı. Hocaya soruldu mu: ☐

### Faz 1 — Ortak altyapı (7–8 Ara)
- Launcher: `--mode live|bounded --run-id --rule-version --lateness-ms --uc --start --end`; bounded = başlangıçta kaydedilen end offset'lerde (veya timestamp aralığında) dur.
- Avro şemaları (contract + kendi tablolarımız), partition'lı `BucketAssigner`, rolling policy (küçük dosya tuzağı).
  Bulk format'lar yalnızca checkpoint'te kapanır: dosya sayısı ≈ (koşu süresi / checkpoint aralığı) × alt görev × dt bucket'ı.
  Varsayılan checkpoint 60 s (spike'ta 10 s idi). 14 günlük live koşuda dosya sayısı ölçülsün; fazlaysa `FileSink.enableCompact`
  (Avro için kayıt bazlı compactor) ya da daha uzun aralık. Recovery süresi (deney 4) bu aralıkla birlikte raporlanır.
- Job gönderimi `infra/flink-run.sh` ile (HADOOP_CLASSPATH'i istemciye verir).
- `experiment_runs` satırı her koşuda (track, run_kind, assets_version, git commit, source_offsets, speed, replay_offset_ms, L, versiyonlar, zaman).
- Hive DDL: contract tabloları + bounded Parquet ikizleri + kendi tablolarımız; `MSCK REPAIR` scripti.
- `score.sh`: HDFS export → scorer → JSON'u `results/<run_id>/` altına koy.
- **Bitti:** Boş bir job live+bounded koşup experiment_runs'a yazıyor, scorer hata vermeden okuyor.
- **Durum (4 Ara):** bitti → `results/faz1-dev-2026-12-04/`. Bounded Parquet tabloları sözleşme adıyla `/seismic/bounded/<tablo>/`
  altında (kursun DDL düzeni; scorer tabloyu dizin adıyla buluyor), sözleşme kolonları ms + ek `*_ts` TIMESTAMP kolonları.
  `region_profiles_pq` sink'i Faz 4'te. Güncel durum ve eksik listesi: `docs/STATUS.md`.

### Faz 2 — UC1 İstasyon trigger'ları (9–12 Ara)
- Station operatörü: reorder buffer (chunk sonu + L geçince bırak), dedupe (seed_id+start), too-late side output (gap sayılır), >1 s boşlukta reset + 30 s sessiz warm-up, bandpass + recursive STA/LTA state'i chunk'tan chunk'a, ON > 4.0 / OFF < 1.5.
  Too-late kararı spike'taki `PartitionClock`'tan gelir (partition'ın kendi saati); 1 örneklik bitişik chunk'lar boşluk değildir.
- Dakikalık station health (chunks, duplicates, too_late, gap_seconds, mean_delay_ms).
- **Fixture testi önce:** 5 sıralama fixture'ı × L=1 s/5 s → `ordering_expected.json` (trigger zamanları, duplicates, too_late, resets) birebir.
- Dev tier koşusu + scorer UC1 (precision, recall, trigger latency).
- **Bitti:** 10/10 fixture vakası geçiyor; dev tier scorer JSON'u kayıtlı.
- **Durum (4 Ara):** bitti → `results/faz2-dev-2026-12-04/` (10/10 fixture; Dev tier 2019-07-06 precision 0,401 / recall 0,384; live = bounded).
  UC1, keyBy(partition) tek operatörde: kursun `reference_uc1`'i gibi kararlar partition'ın mesaj sırasına bağlı.

### Faz 3 — UC2 Adaylar ve katalog eşleştirme (13–15 Ara)
- Associator: 15 s / 150 km, 3. istasyonda PRELIMINARY, 4.'de CONFIRMED, timer ile DISCARDED.
- Yaşam döngüsü spec §4 UC2'deki gibi eksiksiz: PRELIMINARY → CONFIRMED → **PENDING_VALIDATION** → MATCHED | UNMATCHED; MATCHED → REVISED; UNMATCHED → MATCHED.
- Matcher ve UC3'teki iki girdili operatörler: Flink iki input'u event-time sırasıyla birleştirmez; bounded koşuda katalog topic'i
  (1 partition, az veri) adaylardan çok önce okunur. Cross-stream mantık doğrudan `processElement`'te değil, girdiler state'te
  tamponlanıp event-time timer'ında (watermark sırasıyla) uygulanmalı; gerekirse `withWatermarkAlignment`. Aksi halde live ≠ bounded.
- Matcher: referans skor (|Δt|/30 s + d/150 km), greedy 1-1, eşitlikte event_id → candidate_id; revizyonda ±60 s yeniden eşleştir (eski eşleşmeyi geri çek → REVISED); 24 h → UNMATCHED; geç katalog → MATCHED.
- Kabul: matched rate, false/day, DISCARDED payı, time-to-match; 1 REVISED + 1 UNMATCHED→MATCHED örneği; yoğun bir artçı saatinin replay sonrası aynı olduğu Hive sorgusu.
- **Bitti:** scorer UC2 çıktısı + 3 örnek sorgu kayıtlı.
- **Durum (4 Ara):** bitti → `results/faz3-dev-2026-12-04/` (matched rate 0,902; REVISED ve UNMATCHED→MATCHED örnekleri;
  yoğun saat live = bounded, 1-1). Sorgular: `infra/hive/uc2_acceptance.hql`.

### Faz 4 — UC3 Bölge profilleri ve tahmin (16–18 Ara)
- Tüm katalog feed'i (2000→2020) bir kez Kafka'ya; live run 2019-06-04'ten (warm-up) okur: `OffsetsInitializer.timestamp(2019-06-04)`.
  Spec (§3.2) "catalog producer 2019-06-04'ten başlar" diyor; topic'te 2000'den itibaren veri olması UC3 eğitiminin bounded koşusu
  için. Live koşunun gördüğü girdi spec'tekiyle aynıdır; bu sapma raporda açıkça anlatılır.
- RegionProfiles: event_id → son versiyon (hücre değiştirebilir), slot tick'te 140 hücre × 8 özellik, yalnız `available_at ≤ t`, origin_time ile sayım; `is_warmup`.
- Uzun vadeli hücre oranları (λ, haftalık ortalama) 2000–2017'den statik dosya (feature_version).
- Bounded run 2000→2019 → `region_profiles_pq` = point-in-time eğitim seti; Python lojistik regresyon (train 2000–17 / val 2018 / test 2019) → JSON model; base-rate `1 − exp(−7λ)`.
- Etiketler + gecikmeli etiket join'i (PENDING_LABEL ≠ 0, label_cutoff = t + 14 gün).
- Kabul: 3 hücre n_30d = bağımsız Hive sorgusu; revizyon fixture'ları; Brier + skill 2018/2019; kalibrasyon grafiği; Ridgecrest hücresi grafiği + paragraf.
- **Bitti:** scorer UC3 + 2 grafik + fixture testleri.
- **Durum (4 Ara):** bitti → `results/faz4-dev-2026-12-04/` (Brier skill 2018 0,287 / 2019 0,281; n_30d = Hive; live = bounded).
  v1'in yoğun artçı günlerindeki ekstrapolasyon sorunu deney 3'ün v2'sine aday.

### Faz 5 — UC4 Erken büyüklük + ortak ML platformu (19–21 Ara)
- Station operatörü trigger'dan sonraki 3 s'de Pd/τc hesaplar (counts → m/s, `stations.csv` sensitivity), state küçük kalır.
- Associator PRELIMINARY'de ilk 3 istasyonun özellikleri + mean_log_dist → M̂ = a + b·log Pd + c·τc + d·mean_log_dist; M̂ ≥ 4.0 → alert; üç wall-clock alanı.
- Eğitim: training window'larını (2010–2018) bir training topic'ine bas, aynı UC1+UC2 kodunu bounded koş → aday başına satır; P pick ±1 s doğrulaması; dışlananların raporu; train 2010–17 / val 2018.
- Ortak ML tabloları: training_sets, model_registry, predictions, labels, evaluation (model_name kolonu).
- İki `--speed 1` latency penceresi (spec §2.3): 2019-07-04 17:00–18:00 (M6.4) ve 2019-07-06 02:45–03:45 (M7.1), her biri 1 saat gerçek zaman.
- **Bitti:** MAE 2018 + 2019, hit/miss/false alarm, latency p50/p95, şehir başına lead time + kör bölge, L=1 s/5 s latency bütçesi (3 s pencere + ≤2 s chunk + L + işlem), modelin büyük depremleri küçümseyip küçümsemediği (M6.4/M7.1).
- **Durum (4 Ara):** bitti → `results/faz5-dev-2026-12-04/` (427 eğitim satırı; MAE val 2018 0,242, Dev tier 07-06 0,443;
  hits/misses/false alarms 12/60/6; M7.1 → M̂ 4,72, küçümseme; training_sets + model_registry Hive'da; UC1–UC4 live = bounded).
  `--speed 1` pencereleri (gecikme, lead time, kör bölge, bütçe) tam tier ile Faz 6'ya; bütçeye UC2 ajanda payı (10 s) ayrı kalem.

### Faz 6 — Tam veri ve deneyler (22–26 Ara)
1. Reconciliation: 14 gün live (`--speed max`) → bounded; deterministik anahtarlarla diff scripti, her farkın sınıflandırılması.
   Diff'ten hariç: tüm `*_wall_ms` alanları ve `mean_delay_ms` (duvar saatine bağlı), dosya sırası. Parquet TIMESTAMP ↔ Avro ms dönüşümü
   (`py/spike_compare.py` kalıbı). Live'ın kapanmamış kuyruğu ayrı sınıf.
2. Geç veri: 1 gün × jitter 0/5 × L 1/5 s.
3. v2: on-threshold 3.5 + bir modelin v2'si (yeni, default'lu alan); yeni consumer group ile en baştan; Hive'da v1/v2 karşılaştırma; Avro schema evolution; switch/rollback anlatımı.
4. Fault tolerance: M7.1 saatinde job'ı öldür → checkpoint'ten devam; Hive ile kayıp/tekrar yok kanıtı; garanti adı (exactly-once: checkpoint + FileSink commit + Kafka transactional); recovery süresi.
5. Performans: parallelism 1/2/4 throughput; latency; Avro vs Parquet byte ve sorgu süresi.
- Ön adımlar (Faz 5'ten): iki `--speed 1` penceresi (UC4 gecikme/lead time); live katalog için canlı adımlı `seis.catalog.feed`
  + eğitim/bounded tarih için `seis.catalog.history` (STATUS §4); UC3 v1'in training_sets/model_registry kaydı.
- **Bitti:** her deney için run_id + tablo/grafik + scorer çıktısı.

### Faz 7 — Rapor, paket, demo (27–29 Ara) · 30 Ara teslim
- Rapor: isim/numara, track gerekçesi, spike, deployment diyagramı, nasıl çalıştırılır, her kabul kontrolü ve deney için bölüm (run_id + scorer JSON + Hive ekran görüntüsü), zor veri problemleri, diğer track'ler ne yapardı, dürüst sınırlar. SCEDC ve SCSN DOI atıfları.
- Demo scripti: kısa pencere replay → trigger/aday akışı → Hive sorgusu (prova edilmiş, yedek kayıtlı video).
- .zip: kod, config, DDL, Avro şemaları, kural ve model JSON'ları.

## 5. Riskler ve kesilecekler listesi

| Risk | Önlem |
|---|---|
| Flink 2.x + Kafka connector / Hadoop jar uyumsuzluğu | Faz 0 spike'ında sabitle; sorun olursa Flink 2.0/2.1 LTS'ye in |
| Disk (C: 92 GB boş; Docker VHDX küçülmez) | miniSEED cache ~10 GB, Kafka lz4 ~10–15 GB; Faz 6 öncesi ölç, gerekirse eski run'ları temizle |
| Replay set kaybı (spec §3.3: her sonuç replay set'ten yeniden üretilebilmeli) | Topic'ler `retention.ms=-1`; `kafka-data` volume'u proje boyunca silinmez (`compose down -v` yok). Yedek: chunk'ları orijinal timestamp'leriyle HDFS'e arşivleyip geri basan script |
| 14 günlük live koşu süresi | `--speed max`; önce 1 gün ile ölç |
| UC1 fixture semantiği (resets, too_late sayıları) | Saf Java sınıfı + birim test, Flink'ten bağımsız |
| Takvim kayması | Aşağıdaki sırayla kes |

Gecikme olursa kesme sırası (önce kesilen ilk): model iyileştirmeleri (v2 sadece zorunlu minimum) →
performans deneyinde parallelism 4 → UC3 grafik süsleri → Kafka çıkış topic'leri (yalnız demo için olanlar).
**Asla kesilmeyecek:** UC1 fixture'ları, live=bounded reconciliation, fault tolerance, run_id provenance.
