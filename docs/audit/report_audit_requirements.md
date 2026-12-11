# Rapor denetimi: spec'ten türetilmiş şartlar (Seismic Pulse, Track C)

Denetim tarihi: 6 Aralık 2026 · Dal: `uc2-adimli-katalog` · Denetlenen: `docs/report/report.md` (852 satır) ve `results/**` kanıtları.
Spec: `Seismic_Pulse_Term_Project.pdf` (v4, 15 sayfa). Şartlar spec metninden bağımsız türetildi; önceki denetimlerin
(`docs/STATUS.md` Doğrulama 2/3, Denetim 4) kararlarına güvenilmedi, her satır kanıt dosyasından yeniden kontrol edildi.

**Yöntem.** Tamamen çevrimdışı: rapor ve kanıt dosyaları okundu; sayısal iddialar `tests/report/test_report_audit.py` ile
(rapordaki ifade ↔ kaynak JSON/TXT) makineyle karşılaştırıldı; Hive/Docker/Flink/Kafka çalıştırılmadı, Java testleri (Maven)
yeniden koşulmadı. Görsellerden `uc3_ridgecrest_cell.png`, `uc3_calibration_2019.png`, `hive_uc1.png`, `hive_uc2.png`,
`hive_uc4.png` gözle incelendi.

**Durum sözlüğü.**
- **PASS**: şart raporda var ve kanıt dosyası ile tutuyor.
- **PARTIAL**: şart büyük ölçüde karşılanmış ama bir parça eksik, farklı yorumlanmış, yalnız Dev tier'de ya da raporda açıklanmış bir sapma var.
- **FAIL**: şart karşılanmamış ya da rapor/kanıt çelişiyor.
- **NOT-VERIFIABLE-OFFLINE**: doğrulamak Docker/Hive/Java/zip/canlı sunum gerektiriyor; çevrimdışı doğrulanamadı.

Test kısaltmaları: `T:C05` = `tests/report/test_report_audit.py::ClaimTests::test_C05_*`; diğer testler adlarıyla (`T:b2` = `test_b2_*`).
Çalıştırma: `/home/user/seismic-pulse/.venv/bin/python -m pytest tests/report -q -rs` (ya da `python -m unittest discover -s tests/report`).

Sonuç (bu denetim sırasında): 188 test, 181 geçti, 5 başarısız (bulgu), 2 skip (kullanıcıya kalan iş). Ayrıntı en altta.

---

## 1. Sabit veri pencereleri ve veri (§2.2, §2.3)

| Kimlik | Spec § ve alıntı | Raporun göstermesi gereken | Raporda | Kanıt | Durum | Gerekçe |
|---|---|---|---|---|---|---|
| R-WIN-1 | §2.3 "Live replay, ~40 HHZ stations … 2019-07-04 00:00 → 2019-07-18 00:00 (14 days)" | 14 gün, 40 istasyon, mesaj sayısı | §3.2, §6.1, §6.5: 40 istasyon, 59 301 449 mesaj | `exp1/canonical_topic_offsets.txt`, `scorer_f6-live14b-v1_uc1.json` (`window` 07-04 → 07-18) | PASS | Pencere scorer JSON'unda ve topic offset toplamında (59 301 449 = 44 786 249 + 14 515 200, T:h1) doğrulandı. |
| R-WIN-2 | §2.3 "Dev tier … CLC, TOW2, SRT, JRC2, SLA; 2019-07-06 only" | Dev günü ve 5 istasyon | §5 giriş, §5.1/5.2 "Dev baseline, 5 stations, 07-06" | `results/spike-dev-2026-12-04/README.md` (istasyon listesi), `faz2-dev…/dev-uc1-bounded-2/scorer.json` | PASS | İstasyon adları raporda yok (yalnız "5 stations"), kanıt README'sinde var; spec adlandırmayı şart koşmuyor. |
| R-WIN-3 | §2.3 "Real-speed latency windows 2019-07-04 17:00–18:00 (M6.4); 2019-07-06 02:45–03:45 (M7.1)" | İki pencerenin zamanı, `--speed 1` | §5.4: dört koşu adı (`f6-lat-m64/m71-L1000/L5000`), `--speed 1` | `latency/*/scorer.json` (`window` doğru), `experiment_runs_all.txt` (`replay_speed 1`), `latency/README.md` | PARTIAL | Koşular ve pencereler doğru (T:b4) ama rapor metni 17:00–18:00 ve 02:45–03:45'i hiçbir yerde yazmıyor (yalnız `latency/README.md`'de). T:e3 başarısız. |
| R-WIN-4 | §2.3 "Catalog feed; UC3 warm-up 2000-01-01 → 2020-01-15; warm-up from 2019-06-04" | Katalog aralığı, warm-up tarihi | §4 komutları, §5.3 tablosu ("warm-up from 2019-06-04"), §5.3 yöntem | `rules/v1.yaml` `uc3.warmup_from`, `uc3-live-3/scorer.json` | PASS | T:e10 (warmup_from), T:e3 (2020-01-15). |
| R-WIN-5 | §2.3 "UC3 model: train / validate / test 2000–2017 / 2018 / all of 2019" | Zaman bölmesi | §8 madde 5, §5.3 tablosu (2018 validation, 2019 test) | `models/forecast_m3_7d/v1.json` `training` | PASS | T:e4; v2 için 7 günlük purge ayrıca belirtilmiş. |
| R-WIN-6 | §2.3 "UC4 model: train / validate 2010–2017 / 2018" | Zaman bölmesi | §5.4: "2018 validation" ima ediliyor, "2010–2017" yazmıyor | `models/eew_magnitude/v1.json` (`train 2010-2017`, `validate 2018`) | PARTIAL | Model doğru bölünmüş ama rapor UC4 eğitim aralığını (2010–2017) açıkça yazmıyor (T:e3). |
| R-DATA-1 | §2.2 "Cite SCEDC (doi:10.7909/C3WD3xH1)" | DOI atfı | References | `report.md` satır 840 | PASS | T:d8. |
| R-DATA-2 | §2.2 "… and SCSN (doi:10.7914/SN/CI)" | DOI atfı | References | `report.md` satır 841–842 | PASS | T:d8. |
| R-DATA-3 | §2.2/§8.3 "course scorer … computes every official metric … the same way for every group" | Resmi skorlar kurs scorer'ından | §5 giriş: scorer 1.0.0; 14 günlük skorlarda `py/score_fast.py` | `exp1/score_fast_selftest.txt` (3 blok aynı), `scorer_*.json` (`scorer_version 1.0.0`) | PARTIAL | UC1 live koşusu değiştirilmemiş scorer ile; UC2 eşleştirmesi için indeksli kopya kullanıldı. Eşdeğerlik 3 örnek blokta gösterilmiş, tam doğrulama yok. Raporda açıkça belirtilmiş. |
| R-DATA-4 | §2.1 "You read D1 and D4 directly from S3" | Veri kaynakları | §3.2: istasyon bilgisi kursun `stations.csv`'inden, StationXML okunmadı | `course-assets-v1/…/data/stations.csv` | PARTIAL | D4 doğrudan okunmadı (kurs dosyası kullanıldı); sapma raporda açıkça yazılı, sonuç etkisi yok. |

## 2. Mimari ve zaman kuralları (§3)

| Kimlik | Spec § ve alıntı | Raporun göstermesi gereken | Raporda | Kanıt | Durum | Gerekçe |
|---|---|---|---|---|---|---|
| R-ARCH-1 | §0/§5 "one replayable event log (Kafka) and one code base, run in two ways" | Aynı kod live ve bounded | §1, §6.1 | `exp1/hive_exp1_reconcile.txt`, `experiment_runs_all.txt` | PASS | Aynı jar, aynı argümanlar; T:C43–C52, T:h5, T:h18 (kod `f1cc45d..8ebf376` aynı). |
| R-ARCH-2 | §3.1 "seis.waveform.chunks … 12 partitions", key SEED id; "seis.catalog.feed" | Topic'ler, anahtar, partition | §3 diyagram, §3.2 | `infra/topics.sh` | PASS | T:e7: 12 / 1 partition, `retention.ms=-1`. |
| R-ARCH-3 | §3.2 "reference producers … fix the message format; … --speed 1\|60\|max and --jitter" | Kurs producer'ı değiştirilmeden | §3, §4 (`py/produce_to.py` yalnız topic adı + heap tie-break) | `results/faz6…/README.md` (heap eşitliği düzeltmesi) | PASS | Biçim korunmuş; chunker'ın 199+1 örneklik artefaktı §3.2/§8'de açıklanmış. |
| R-ARCH-4 | §3.2 "give both the same --wall-zero to keep the topics in step" | Katalog ve waveform producer'ı adımlı | §5.4 "These latencies assume the catalog topic is ahead…", §10 | `latency/README.md` (satır 97), `exp4/README.md` | PARTIAL | Hiçbir koşuda katalog waveform ile adımlı değil (topic önceden basılı). Rapor bunu açıkça yazıyor ve gecikmenin ≤60 s uzayacağını türetiyor, ölçmüyor. UC4 gecikme/lead time sonuçları yalnız bu kurulum için geçerli. Not: çalışma ağacında yeni `results/latency-instep-2026-12-06/` var (başka oturum), bu denetim onu değerlendirmedi. |
| R-ARCH-5 | §3.2 "waveform producer writes a heartbeat … once per event-second … catalog producer once per event-minute" | Heartbeat'ler | §3.2 (14 515 200 heartbeat) | `canonical_topic_offsets.txt` | PASS | 12 × 1 209 600 = 14 515 200 (T:h1). Katalog heartbeat'i kurs producer'ında. |
| R-ARCH-6 | §3.2 "Two clocks … Never subtract one from the other, except through the replay offset in UC4" | İki saat ayrımı, ofset | §5.4 lead time açıklaması | `experiment_runs_all.txt` `replay_offset_ms` | PASS | Dört `--speed 1` koşusunda `replay_offset_ms` dolu (T:b4). |
| R-ARCH-7 | §3.2 "A forecast at time t may use only versions with available_at ≤ t" | Zamansal doğruluk | §5.3 yöntem; n_30d kontrolü | `acceptance/hive_uc3_n30d_full.txt`, `reconcile.json` | PASS | n_30d Flink = bağımsız Hive (T:C18); gecikmeli etiket t+14 g. |
| R-ARCH-8 | §3.3 "Keep both source topics in Kafka for the whole project" | Kaynak topic'ler saklı | §4 "retention -1", §6.1 | `infra/topics.sh`, `exp1/canonical_topic_offsets.txt` | PASS | Kanonik topic bir kez basılmış, retention sonsuz. |
| R-ARCH-9 | §3.3 "24 million messages, ~19 GB … measure on the Dev tier first" | Dev tier ölçümü, boyut | §3.2: 59.3 M mesaj, chunker açıklaması; bayt boyutu yok | `docs/STATUS.md` S8 (Dev günü 188,6 MB → ≈21 GB), `cache` 6,4 GB (rapor §4) | PARTIAL | Mesaj sayısı farkı iyi açıklanmış; Kafka/HDFS boyutu (≈21 GB) raporda yok, yalnız dahili STATUS'ta. |
| R-ARCH-10 | §3.1 "Derived topics are your design" | Türetilmiş topic'ler | §3 diyagram: seis.triggers, seis.candidates, seis.predictions | `infra/topics.sh` | PASS | |

## 3. UC1: istasyon trigger'ları (§4, 15 puan)

| Kimlik | Spec § ve alıntı | Raporun göstermesi gereken | Raporda | Kanıt | Durum | Gerekçe |
|---|---|---|---|---|---|---|
| R-UC1-1 | "Reorder per channel … allowed lateness L (compare 1 s and 5 s)" | L = 1 s ve 5 s karşılaştırması | §5.1 yöntem; §6.2 tablosu | `exp2/hive_exp2.txt`, `denetim4…/exp2_scorer/*.json` | PASS | Her iki L için trigger sayıları ve scorer P/R var (T:C53–C55). |
| R-UC1-2 | "Drop and count duplicates … count too-late chunks, side output … Heartbeats … never enter the signal" | Duplicate, too-late sayıları | §5.1: 14 duplicate (CI.CLC 07-15), 0 too-late; §6.2: 1 006 601 too-late | `scorer_f6-live14b-v1_uc1.json` `station_health` | PASS | T:C04, T:C53. `late_chunks_avro` yan çıkışı şemada (T:g). |
| R-UC1-3 | "Filter and STA/LTA with the provided functions, carrying their state" | Yöntem, küçük durum | §5.1 yöntem (kurs `Dsp`) | `flink-job/…/uc1/Uc1Operator.java` | PASS | Durum boyutu ölçülmemiş (bkz. R-TRK-6). |
| R-UC1-4 | "TRIGGER_ON when STA/LTA > 4.0 … below 1.5 … After a gap longer than 1 s, reset … 30 s warm-up" | Sabit değerler | §5.1 yöntem | `rules/v1.yaml` | PASS | T:e10 (on, off, gap_reset_s, warmup_s, sta_s, lta_s), T:e2. |
| R-UC1-5 | "Every minute, emit station health: chunks, duplicates, too-late, gap seconds, mean delay" | Tablo ve sayılar | §3.1, §5.1 | `schemas/station_health_avro.avsc`, `infra/hive/contract.hql` | PASS | T:g (7 sözleşme kolonu); 799 651 satır (T:C04). |
| R-UC1-6 | "Acceptance: the ordering fixtures give the expected triggers" | 5 fixture × L 1/5 s = 10 vaka geçiyor | §5.1 "10 / 10 cases" | `faz2-dev…/README.md` (10/10), `OrderingFixturesTest.java`, `fixtures/ordering_expected.json` | NOT-VERIFIABLE-OFFLINE | Java testi çevrimdışı koşulamadı; fixture yapısı (5 vaka × `L=1s`/`L=5s`) ve test kodu doğrulandı (T:h15). |
| R-UC1-7 | "report precision, recall and trigger latency" (±2 s, bire bir) | P, R, medyan/p95 | §5.1 tablosu, özet satırı | `exp1/scorer_f6-live14b-v1_uc1.json`, `dev-uc1-bounded-2/scorer.json` | PASS | T:C01–C03: 0,244 / 0,474 / 120 ms (tam tier); 0,401 / 0,384 / 100 ms (Dev). |
| R-UC1-8 | §8.2 "Hive screenshots" (UC1) | Hive çıktısı | `img/hive_uc1.png` | `docs/report/img/hive_uc1.png` | PARTIAL | Görsel metin render'ı (terminal tarzı) ve Dev tier koşuları (`dev-uc1-live-2/bounded-2`) gösteriyor; resmi tam tier f6 koşusunun Hive görüntüsü yok. |
| R-UC1-9 | §8.2 "each with its run_id, the scorer's output" | run_id + scorer çıktısı | §5.1 | `exp1/scorer_*.json` | PASS | T:d6. |

## 4. UC2: adaylar ve katalog eşleştirme (§4, 15 puan)

| Kimlik | Spec § ve alıntı | Raporun göstermesi gereken | Raporda | Kanıt | Durum | Gerekçe |
|---|---|---|---|---|---|---|
| R-UC2-1 | "within 15 s of each other and within 150 km of the first triggered station … 3rd PRELIMINARY … 4th CONFIRMED … DISCARDED; candidate_id = hash" | Association kuralı, id determinizmi | §5.2 yöntem | `rules/v1.yaml`, `hive_exp3_states.txt` (tüm durumlar) | PARTIAL | Sabitler doğru (T:e10, T:e2). "15 s of each other" aday'ın ilk trigger'ından ölçülmüş (yorum, raporda belirtilmiş); M6.4'te 3,57 s kayba yol açtığı raporda ölçülmüş. id determinizmi: live = bounded (T:C43–C46). |
| R-UC2-2 | "assign greedily … one-to-one … On a revision, re-match all pairs within ±60 s" | Eşleştirme kuralı, ±60 s | §5.2 yöntem | `scorer_f6-live14b-v1_uc234.json` (`group_matches_agreeing_with_official` 0,9959 / 0,9985) | PARTIAL | Yeniden eşleştirme yerel (±60 s, zincirleme yok); tam tier'de grup eşleşmelerinin %99,6'sı scorer ile aynı. Sapma raporda açık (§5.2, §10). |
| R-UC2-3 | "Lifecycle PRELIMINARY → CONFIRMED → PENDING_VALIDATION → MATCHED \| UNMATCHED …; REVISED; UNMATCHED → MATCHED" | Tüm durumlar | §5.2, §6.3 durum tablosu | `exp3_v2/hive_exp3_states.txt`, `hive_uc2.png` | PASS | Her durum Hive'da görülüyor. |
| R-UC2-4 | "Acceptance: matched rate, false candidates per day, share of DISCARDED, time-to-match" | Dört metrik | §5.2 tablosu, özet | `scorer_*_uc234.json` | PASS | T:C05–C10: 0,372 / 1 793 / 0,209 / 359,8 s. Düşük matched rate dürüstçe açıklanmış. |
| R-UC2-5 | "one REVISED … example" | Bir REVISED örneği | §5.2 (`002a13753cf00ef3`) | `acceptance/hive_uc2_full.txt`, `img/hive_uc2.png` | PASS | Satırlar rapordaki zamanlarla (00:05:08, 00:21:24, 16:25:46) aynı. |
| R-UC2-6 | "one late UNMATCHED → MATCHED example" | Örnek | §5.2 (`00380368f50805ca`) | `acceptance/hive_uc2_full.txt` | PASS | UNMATCHED 07-08 05:29:54 → MATCHED 07-10 02:49:57. |
| R-UC2-7 | "one busy aftershock hour that is one-to-one and identical after a replay" | Yoğun saat, fark 0, bire bir | §5.2 (07-06 05:00, 240 aday) | `acceptance/hive_uc2_full_busiest.txt` | PASS | 240 aday, live↔bounded fark 0, iki kez eşleşen olay yok. 119 eşleşen yalnız README/görselde. |
| R-UC2-8 | §8.2 Hive ekran görüntüsü (UC2) | Hive çıktısı | `img/hive_uc2.png` | görsel incelendi | PASS | Resmi tam tier koşuları (f6-live14b-v1 / f6-bounded14-p2) gösteriliyor; metin render'ı olduğu §4'te belirtilmiş. |

## 5. UC3: bölge profilleri ve tahmin (§4, 15 puan)

| Kimlik | Spec § ve alıntı | Raporun göstermesi gereken | Raporda | Kanıt | Durum | Gerekçe |
|---|---|---|---|---|---|---|
| R-UC3-1 | "Latest-version map … event_id → latest version … a revision replaces its entry" | Yöntem | §5.3 yöntem, §8 madde 4 | `Uc3Engine.java`, fixture testi | PASS | Davranış fixture ve n_30d ile gösteriliyor. |
| R-UC3-2 | "Features at each slot tick … quiet ones included … available_at ≤ t … origin_time" | 8 özellik, 140 hücre × slot | §5.3 | `schemas/region_profiles_pq.avsc`, `hive_exp1_reconcile.txt` (126 000 satır) | PASS | T:g (8 özellik + slot_start); 900 × 140 = 126 000 (T:h2). |
| R-UC3-3 | "Score with … forecast_m3_7d … store beside it the base-rate forecast … never rewritten" | Referans model + base rate | §5.3, §5.5 | `models/forecast_m3_7d/v1.json`, `schemas/predictions_avro.avsc` (`baseline`) | PASS | T:e6 (8 özellik, logistic). |
| R-UC3-4 | "Labels … decided at label_cutoff = t + 14 days … PENDING_LABEL, never 0" | Etiket kuralı | §5.3 | scorer `pending_label 0` | PASS | T:h8: dört skor satırında `pending_label = 0`. |
| R-UC3-5 | "Warm-up. Slots before 2019-07-04 00:00 only build state; tag is_warmup; leave out of live metrics" | is_warmup, dışlama | §5.3 | `rules/v1.yaml` `live_from` | PASS | T:e10. |
| R-UC3-6 | "n_30d of three cells at the first live slot equals an independent Hive query" | 3 hücre, Flink = Hive | §5.3 tablosu, `img/hive_uc3_n30d.png` | `acceptance/hive_uc3_n30d_full.txt` | PASS | T:C18: 7 = 7, 3 = 3, 2 = 2; kaynak kurs katalog CSV'si (bağımsız). |
| R-UC3-7 | "the revision fixtures (M2.9 → M3.1; an event moving between cells) keep the counts right" | Fixture sonucu | §5.3 "Uc3EngineTest: 9 checks" | `catalog_fixtures_expected.json`, `Uc3EngineTest.java` | NOT-VERIFIABLE-OFFLINE | Java testi koşulamadı; beklenen dosyada 9 yaprak değer var (T:h16). |
| R-UC3-8 | "Brier and Brier skill scores for 2018 and 2019 (mature labels only)" | Brier, base-rate Brier, skill, n | §5.3 tablosu, özet | `uc3-score-v1c/scorer.json`, `uc3-live-3/scorer.json` | PASS | T:C12–C17: 2018 0,287 / 2019 0,281; live 07-04→12-31 0,331. |
| R-UC3-9 | "a 10-bin calibration plot for 2019" | Grafik | §5.3 görsel | `fixes-2026-12-05/uc3_calibration_2019.png`, `uc3_plots.json` | PASS | Görsel incelendi: 10 bin, n etiketli; veri scorer ile aynı (T:h7). |
| R-UC3-10 | "a plot of the Ridgecrest cell for 4–17 July 2019 with the M6.4 and M7.1 marked" | Grafik, işaretli | §5.3 görsel | `uc3_ridgecrest_cell.png` | PASS | Görsel incelendi: hücre 35.5_-118.0, M6.4/M7.1 dikey çizgi, warm-up gölgeli (aralık 06-27→07-18'e uzatılmış). |
| R-UC3-11 | "plus a paragraph on what the model saw before each" | M6.4 ve M7.1 öncesi paragraf | §5.3 "What the model saw…" | `uc3_plots.json` | PARTIAL | M6.4 öncesi sayılar tutuyor (0,011 < 0,050; n_7d 1; T:C19–C20). Ancak "max_mag_7d 6.4" M6.4–M7.1 arası ilk iki slotta yanlış (4,61 ve 4,87; T:h6). M7.1 öncesi ayrı değerlendirme yok (tahmin zaten doygun). |
| R-UC3-12 | §8.2 Hive ekran görüntüsü (UC3) | n_30d görüntüsü | `img/hive_uc3_n30d.png` | görsel mevcut | PASS | |

## 6. UC4: erken büyüklük ve alarm gecikmesi (§4, 10 puan)

| Kimlik | Spec § ve alıntı | Raporun göstermesi gereken | Raporda | Kanıt | Durum | Gerekçe |
|---|---|---|---|---|---|---|
| R-UC4-1 | "When: on each PRELIMINARY candidate, once the 3 s window of its 3rd station is complete" | Tetikleme kuralı | §5.4 yöntem | `Uc4Operator.java` | PASS | 50 561 tahmin / 50 575 aday; INCOMPLETE/INVALID açıklanmış. |
| R-UC4-2 | "Features: log10(Pd) and τc averaged over the first 3 stations …, mean_log_dist" | Özellikler | §5.4 | `models/eew_magnitude/v1.json` | PASS | T:C37; T:e5. |
| R-UC4-3 | "M̂ = a + b·… ; alert if M̂ ≥ 4.0" | Referans model | §5.4 denklem | `rules/v1.yaml` `uc4.alert_min_mag` | PASS | T:C37 (4,914 / 0,581 / 0,0717 / 0,940), T:e10. |
| R-UC4-4 | "Training rows … replay … training windows … Picks only confirm the P wave (±1 s); report excluded events by magnitude and station" | Dışlananlar | §5.4 iki tablo | `fixes-2026-12-05/uc4_train_v1_register.json` | PASS | T:C38–C40 (satır satır eşleşiyor; 152/32/123). Eğitim pencerelerinin istasyon kapsamı (medyan %62) §10'da açık. |
| R-UC4-5 | "Timing: record third_chunk_arrival_wall_ms, ready_wall_ms, alert_emitted_wall_ms" | Alanlar | §3.1/§5.4 | `schemas/predictions_avro.avsc` | PASS | T:g. |
| R-UC4-6 | "Lead time … replay_offset_ms … alert_event_ms … lead_time_s" | Yöntem | §5.4 | `experiment_runs_all.txt` | PASS | T:b4. |
| R-UC4-7 | "Acceptance: magnitude error (MAE) on 2018" | 2018 MAE | §5.4 tablosu | `fixes-2026-12-05/uc4-eval-2018/scorer.json` | PASS | T:C25: 0,253 (59 tahmin; yalnız bir M ≥ 4 olay). Örneklem kurs eğitim pencereleri, sürekli 2018 değil. |
| R-UC4-8 | "… and on the 2019 live window" | MAE 14 gün | §5.4 tablosu | `scorer_f6-live14b-v1_uc234.json` | PASS | T:C26: 0,941 (50 561). |
| R-UC4-9 | "hits, misses and false alarms against catalog events of M ≥ 4 (alerts on DISCARDED candidates are false)" | Üç sayı | §5.4 tablosu | scorer JSON'lar, `alarm_breakdown_*.json` | PASS | T:C23–C24, T:C28, T:C41–C42: 29 / 78 / 155; M7.1 saati 14 / 26 / 47. Rapor "within 100 km" diyor (scorer tanımı). |
| R-UC4-10 | "median and 95th-percentile latencies" | Scoring ve uçtan uca | §5.4 tablosu | `latency/*/scorer.json` | PASS | T:C29–C31. 14 günlük koşunun gecikmeleri anlamsız olduğundan raporlanmamış. |
| R-UC4-11 | "lead time per city for the M6.4 and M7.1, naming blind-zone cities" | 8 şehir × 2 olay, kör bölge | §5.4 tablosu | `latency/f6-lat-m64/m71-L1000/scorer.json` | PASS | T:C32: 16 değerin hepsi scorer'la aynı; Ridgecrest ve Trona negatif. |
| R-UC4-12 | "a latency budget (3 s window, up to 2 s chunking, L, processing) for L = 1 s and 5 s" | Bütçe tablosu | §5.4 bütçe tablosu | `latency/budget.json` | PASS | T:C34–C35 (28 hücre), T:h3 (bileşenler toplamı). L=5 s farkı 4,11 / 3,99 s (T:C33). |
| R-UC4-13 | "whether your model underestimated the large earthquakes" | Evet/hayır + kanıt | §5.4 "Underestimation: yes" | `latency/budget.json` (M̂ 4,32 / 4,72), `faz5…/hive_uc4_acceptance.txt` | PASS | T:C36. |
| R-UC4-14 | §3.2 adımlı katalog ile uyumlu gecikme | Ölçüm koşulu | §5.4 uyarı paragrafı, §10 | `latency/README.md` | PARTIAL | Bkz. R-ARCH-4: ölçülmemiş ≤60 s ek gecikme riski. |
| R-UC4-15 | §8.2 Hive ekran görüntüsü (UC4) | Resmi koşunun Hive çıktısı | `img/hive_uc4.png` | görsel incelendi | PARTIAL | Görsel `dev-uc4b-bounded` (Dev tier) içeriyor; rapor bunu Dev-tier sapma bulgusu için kullanıyor. Tam tier f6-lat koşularının Hive görüntüsü yok (metin `hive_L1_vs_L5.txt`, `kafka_seis_predictions_f6lat.txt` var). |
| R-UC4-16 | §4 "Other features or regressors are welcome … report the reference model too" | Referans model raporlanmış | §5.4 | | PASS | Yalnız referans v1; ek model yok (spec isteğe bağlı). |

## 7. Ortak ML platformu (§4.5)

| Kimlik | Spec § ve alıntı | Raporun göstermesi gereken | Raporda | Kanıt | Durum | Gerekçe |
|---|---|---|---|---|---|---|
| R-ML-1 | "One model format — … model_name, model_version, type, feature_version, features, coefficients — and one scoring function" | JSON biçimi, tek skorlama | §5.5 | `models/*/*.json` | PASS | T:e5 (3 model dosyası biçim ve katsayı tam). Java = Python test vektörü çalıştırılmadı (NOT-VERIFIABLE-OFFLINE, yan bilgi). |
| R-ML-2 | "Shared tables with a model_name column (training sets, registry, predictions, labels, evaluation)" | Tablolar | §5.5 | `infra/hive/contract.hql`, `schemas/*.avsc` | PASS | |
| R-ML-3 | "one delayed-label join … evaluates … when its label arrives and again when the label changes" | Join | §5.5, §8 madde 4 | `labels_avro.avsc` (`label_version`) | PASS | UC4 REVISED'ın etiketi geri çekmemesi §10'da sınır olarak yazılı. Java testi koşulamadı. |
| R-ML-4 | "same feature functions in training and live, point-in-time training sets" | Aynı kod | §4 eğitim komutları, §5.5 | `py/uc3_train.py`, `py/uc4_train.py` | PASS | Eğitim satırları Java operatörleriyle üretilmiş. |
| R-ML-5 | "Training is a bounded job … Python (NumPy or scikit-learn) in … C" | Bounded eğitim | §4, §5.5 | `train-*` satırları (`run_kind=train`) | PASS | T:b3. |
| R-ML-6 | "v2 and reprocessing for one model of your choice" | v2 | §6.3 | `models/forecast_m3_7d/v2.json` | PASS | |
| R-ML-7 | §8.2 Hive/registry görüntüsü | Registry | `img/ml_registry.png` | `denetim4…/model_registry_rows.txt` | PASS | Registry görseli yerel Parquet'ten (3 satır); eski Hive çıktısı v2'den önce olduğu için raporda ayrıca açıklanmış. |

## 8. Deneyler (§5)

| Kimlik | Spec § ve alıntı | Raporun göstermesi gereken | Raporda | Kanıt | Durum | Gerekçe |
|---|---|---|---|---|---|---|
| R-EXP1-1 | "Run the 14 days live, then bounded, on the canonical input (no jitter, same configuration and initial state)" | İki koşu, aynı girdi | §6.1 | `experiment_runs_all.txt` (`f6-live14b-v1`, `f6-bounded14-p2`) | PASS | Live `--speed max`, `savepoint` ile durdurulmuş; katalog önceden basılı (R-ARCH-4). |
| R-EXP1-2 | "Compare the logical final state by deterministic keys (triggers, final candidate states, matches, slot features, forecasts)" | Tablo | §6.1 tablosu | `exp1/hive_exp1_reconcile.txt` | PASS | T:C43–C52 (10 satır, sayılar birebir), T:h5 (live = bounded). Karşılaştırma Hive'da (Python aracı belleğe sığmadı), raporda açık. |
| R-EXP1-3 | "classify every difference" | Fark sınıfları | §6.1 | `hive_exp1_extra.txt` | PASS | Tek sınıf (kesinleşmemiş kuyruk), 0 açıklanamayan; 2 062 aday dökümü. |
| R-EXP2-1 | "Replay one day with --jitter 0 and --jitter 5, and with L = 1 s and 5 s" | 2×2 koşu | §6.2 | `exp2/hive_exp2.txt` | PASS | T:C53: dört koşu satırı kaynakla aynı. |
| R-EXP2-2 | "report trigger and candidate counts and too-late chunks" | Sayılar | §6.2 tablosu | `exp2/hive_exp2.txt`, `denetim4…/exp2_scorer/` | PASS | T:C53–C56, T:C76 (31,5 %, −96 %). |
| R-EXP2-3 | "sensitivity study, not an equality test" | Yorum | §6.2 | | PASS | Bounded koşu gerekçesi raporda. |
| R-EXP3-1 | "Change one detector rule … and train v2 of one model with one new, defaulted prediction field" | Kural v2 + model v2 | §6.3 | `rules/v2.yaml`, `uc3_train_v2.json` | PASS | T:e1 (v2 yalnız `uc1.on: 4.0 → 3.5`), T:C57–C62. |
| R-EXP3-2 | "Run them from the earliest offset as a new consumer group … beside v1 … and compare in Hive" | Yeni consumer group, v1 yanında | §6.3 | `exp3_v2/hive_exp3.txt`, `compare.log` | PARTIAL | Her iki job offset 0'dan, ayrı consumer group, canlı yan yana (v2, v1'den 18 s sonra, producer hâlâ yazarken). Geçmişi yakalayan (catch-up) yeniden işleme ölçülmemiş; v2 kurs scorer'ıyla skorlanmamış, yalnız Hive'da. Raporda §10'da açık. |
| R-EXP3-3 | "explain the switch and roll-back, and how Avro schema resolution keeps old files readable" | Açıklama + kanıt | §6.3 | `hive_exp3.txt` (lift NULL / 93 600 dolu) | PASS | T:C60–C61. `PredictionSchemaEvolutionTest` koşulamadı. |
| R-EXP4-1 | "Kill the live job during the M7.1 hour and restart it" | Kill zamanı, koşu | §6.4 | `exp4/f6-exp4d/kill.log` | PASS | 03:25 (M7.1 saati içinde); TaskManager SIGKILL; `--speed 10` sapması gerekçelenmiş. |
| R-EXP4-2 | "show with Hive queries that no trigger, candidate, alert or forecast was lost or duplicated" | Sorgular | §6.4 tablosu | `exp4/f6-exp4d/hive_exp4.txt`, `hive_exp4_alerts.txt` | PASS | T:C63–C64: tüm kayıp/fazlalık 0, alarm 76 = 76. Forecast kapsamı sınırı (çoğu kill'den önce yazılı) raporda açık. |
| R-EXP4-3 | "name the guarantee you achieved" | Garanti adı | §6.4 "Guarantee" | `kill.log` | PASS | HDFS exactly-once, Kafka at-least-once (32 tekrar, T:C66). |
| R-EXP4-4 | "report the recovery time (kill → first new output)" | Süre | §6.4 tablosu | `kill.log` (f6-exp4d, f6-exp4c) | PASS | T:C65: 27,7 s / 28,1 s, ara adımlar REST zaman damgalarından hesaplanıp eşleşiyor. |
| R-EXP5-1 | "Throughput of the 14 days at --speed max with parallelism 1, 2 and 4 on 12 partitions" | 3 koşu | §6.5 tablosu | `experiment_runs_all.txt` (`f6-bounded14-p1/p2/p4`) | PARTIAL | Üç paralellik ölçüldü ve çıktılar aynı (T:C68–C70). Ölçüm canlı `--speed max` yerine bounded okumayla; live koşu Python producer'a (~10 240 mesaj/s) bağlı kaldığı için gerekçelenmiş. |
| R-EXP5-2 | "latencies in the two --speed 1 windows" | Gecikme tablosu | §5.4, §6.5 | `latency/*/scorer.json` | PARTIAL | Değerler tutuyor (T:C29–C31). Dört live koşu aynı dizüstünde AYNI ANDA koştu (başlangıçlar 01:13:15–01:13:37, ≈64 dk); raporda eşzamanlılık / kaynak çekişmesi belirtilmemiş (T:h17 başarısız). |
| R-EXP5-3 | "HDFS bytes and the time of one query in Avro vs Parquet" | Bayt ve sorgu süresi | §6.5 tablosu | `exp5/run_bytes.txt`, `exp5/isolated/query_times.txt` | PASS | T:C71–C75: 7,2× / 1,46× / 7,52 / 2,91 / 1,53 s kaynak dosyalardan hesaplanınca aynı. |
| R-EXP6-1 | "Every run writes one row to experiment_runs; every number in your report names its run_id" | Her koşu satırı, her sayı run_id | §7, tüm tablolar | `experiment_runs_all.txt` (34 satır) | PARTIAL | 34 satır tam, 6 `-dirty`, 5 end_time'sız (T:b3). Ancak raporda geçen 7 run_id'nin (`uc3-features-1/-2`, `uc4-train-features-3/-4`, `uc3-bounded-w18`, `a1-lat-s0/s10000-live`) repodaki hiçbir experiment_runs dökümünde satırı yok (T:b2); §5.5'te run_id geçmiyor (T:b5). |
| R-EXP6-2 | §7 experiment_runs kolonları | Kolonlar | §3.1, §7 | `schemas/experiment_runs.avsc`, `contract.hql` | PASS | T:g (13 zorunlu kolon). |

## 9. Teknoloji, spike, sürümler (§6)

| Kimlik | Spec § ve alıntı | Raporun göstermesi gereken | Raporda | Kanıt | Durum | Gerekçe |
|---|---|---|---|---|---|---|
| R-TRK-1 | "Choose one track and justify it in your report" | Track + gerekçe | §1 | | PASS | Track C, tablo ile gerekçeli (T:d1). |
| R-TRK-2 | "Technology spike: … carry keyed state" | Spike madde 1 | §2 | `results/spike-dev-2026-12-04/README.md` | PASS | |
| R-TRK-3 | "… fire an event-time timer on a quiet partition" | Spike madde 2 | §2 (8/12 sessiz partition) | spike README | PASS | |
| R-TRK-4 | "… run one stateful job live and bounded with identical output" | Spike madde 3 | §2 | `compare_j0.json`, `compare_j5.json` | PASS | T:C80–C81: 95/95 (5 satır kuyruk), 100/100, 4 135 geç chunk. |
| R-TRK-5 | "… write Avro that a Hive table reads" | Spike madde 4 | §2, `img/hive_spike.png` | `hive_query.txt` | PASS | Parquet TIMESTAMP da gösterilmiş. |
| R-TRK-6 | "Keep state small: recursive STA/LTA, never raw sample buffers" | Küçük durum | §5.1, §10 | | PARTIAL | STA/LTA durumu küçük; reorder tamponu (L + 1 s) ve UC4 3 s P penceresi ham örnek tutuyor ve durum/checkpoint boyutu ölçülmemiş (raporda açık). |
| R-TRK-7 | "Make timers fire on quiet partitions: heartbeats plus … withIdleness" | Heartbeat + ayar | §2, §10 | spike `before-fix/` | PARTIAL | Heartbeat var; `withIdleness` bilinçli kapalı (live ≠ bounded'a yol açtığı spike'ta ölçülüp gösterilmiş). Spec'in önerisinden gerekçeli sapma. |
| R-TRK-8 | "Bounded KafkaSource, STREAMING mode; FileSink; Checkpoints" | Bounded çalışma biçimi | §1, §10 | `flink-job/pom.xml` | PASS | STREAMING varsayılan olarak bırakılmış, açıkça ayarlanmamış (raporda söyleniyor). |
| R-TRK-9 | "Versions: Kafka 4.1+, Flink 2.1 or 2.2, Hadoop 3.4, Hive 4.0.1+, Python 3.11+" | Sürümler | §3 diyagram, §4 | `pom.xml` (2.2.1), kurs compose (kafka 4.1.0, hadoop 3.4.1, hive 4.0.1) | PASS | T:e8. |

## 10. Depolama ve sözleşme tabloları (§7)

| Kimlik | Spec § ve alıntı | Raporun göstermesi gereken | Raporda | Kanıt | Durum | Gerekçe |
|---|---|---|---|---|---|---|
| R-STO-1 | "Tables are EXTERNAL under /seismic/ … MSCK REPAIR TABLE" | Düzen | §3.1 | `infra/hive/contract.hql`, `repair.hql` | PASS | T:g (21 tablo, tekrar yok). |
| R-STO-2 | "live run writes Avro … bounded run writes Parquet" | Format | §3.1 | `contract.hql` | PASS | Live Avro / bounded Parquet ikiz tablolar. |
| R-STO-3 | "times are epoch ms (BIGINT) in Avro and TIMESTAMP in Parquet" | Zaman tipleri | §3.1 "Time columns (deviation)" | `contract.hql` (`*_bounded`) | PARTIAL | Parquet'te `*_ms` BIGINT kalıyor, TIMESTAMP ikizleri `*_ts` ile eklenmiş; sapma raporda açık (T:g). `region_profiles_pq.slot_start` ve `experiment_runs` zamanları TIMESTAMP. |
| R-STO-4 | "every row carries a run_id; partitions are dt plus rule_version … or model_name and model_version" | Bölümleme | §3.1 | `contract.hql` | PASS | T:g (`run_id`, `rule_version`+`dt`, `model_name`+`model_version`). |
| R-STO-5 | `triggers_avro`: trigger_id, seed_id, kind, trigger_event_ms, peak_ratio, emitted_wall_ms | Kolonlar | §3.1 | `schemas/triggers_avro.avsc` | PASS | T:g. |
| R-STO-6 | `candidates_avro`: candidate_id, state, first_trigger_event_ms, stations, catalog_event_id, catalog_version | Kolonlar | §3.1 | `candidates_avro.avsc` | PASS | T:g (+`state_event_ms` ek kolon). |
| R-STO-7 | `station_health_avro`: seed_id, minute_event_ms, chunks, duplicates, chunks_too_late, gap_seconds, mean_delay_ms | Kolonlar | §3.1 | `station_health_avro.avsc` | PASS | T:g. |
| R-STO-8 | `predictions_avro`: entity_id, features, prediction, baseline, alerted, is_warmup, event_ms, third_chunk_arrival_wall_ms, ready_wall_ms, emitted_wall_ms | Kolonlar | §3.1 | `predictions_avro.avsc` | PASS | T:g. |
| R-STO-9 | `region_profiles_pq`: region_cell, slot_start + UC3 özellikleri | Kolonlar | §3.1 | `region_profiles_pq.avsc` | PASS | T:g. |
| R-STO-10 | `experiment_runs` (Parquet): track, run_kind, assets_version, code_commit, source_offsets, replay_speed, replay_offset_ms, reorder_lateness_ms, kural/özellik/model sürümleri, başlangıç/bitiş | Kolonlar | §7 | `experiment_runs.avsc`, `experiment_runs_all.txt` | PASS | T:g, T:b3. |
| R-STO-11 | §9 "Tiny files … roll files by size or time" | Küçük dosya yönetimi | §3.1 "Small files", §6.5 | `exp5/files_*.txt` | PASS | Checkpoint + 5 s boşta dosya kapatma; 786 Avro dosyası ölçülmüş, sorgu maliyeti Avro/Parquet deneyinde (7,52 → 2,91 s). Compaction yok, raporda açık. |

## 11. Rapor ve teslim (§8.2)

| Kimlik | Spec § ve alıntı | Raporun göstermesi gereken | Raporda | Kanıt | Durum | Gerekçe |
|---|---|---|---|---|---|---|
| R-REP-1 | "names and student numbers" | Grup üyeleri | Satır 3: `<NAME SURNAME — STUDENT NUMBER>` yer tutucusu | `report.md` | FAIL | Yer tutucu duruyor (kullanıcıya kalan iş; T:d9 skip ile işaretli). Slayt 1'de de aynı. |
| R-REP-2 | "your track and why" | Track ve neden | §1 | | PASS | T:d1. |
| R-REP-3 | "the technology spike" | Spike | §2 | | PASS | T:d2 (4 madde). |
| R-REP-4 | "a deployment diagram" | Diyagram | §3 (ASCII, Kafka/Flink/HDFS/Hive) | | PASS | T:d3. |
| R-REP-5 | "how to run everything" | Komutlar | §4 | `scripts/`, `infra/` | PASS | T:d4, T:f1–f3: 25+ script yolu repoda var, `py/*.py` derleniyor (T:f4). |
| R-REP-6 | "one section per acceptance check (Section 4) and per experiment (Section 5), each with its run_id, the scorer's output and Hive screenshots" | 4 UC + 6 deney bölümü | §5.1–5.5, §6.1–6.5, §7 | `docs/report/img/*.png`, `results/**/*.png` | PARTIAL | Bölümler, run_id'ler (T:b1: 40 run_id kanıtta), scorer çıktıları ve görseller tam (T:d5–d6, T:a2). "Screenshot"lar `py/term_png.py` ile beeline metninden üretilmiş render (raporda söyleniyor); UC1 ve UC4 görselleri Dev tier. |
| R-REP-7 | "a short discussion of the hardest data problems" | Bölüm | §8 (5 madde) | | PASS | T:d7. |
| R-REP-8 | "what another track would have done differently" | Bölüm | §9 (Track A, B) | | PASS | T:d7. |
| R-REP-9 | §8.3 "honesty about limits" | Dürüst sınırlar | §10 (15 madde) | `docs/report_notes.md` | PASS | Katalog adımlama, exp3/exp4/exp5 sapmaları dahil. |
| R-REP-10 | "Report (PDF or Markdown) in the .zip" | PDF + MD güncel | `docs/report/report.pdf` (30 s) | `report.pdf`, `report.md` | PASS | T:a4: PDF md'den eski değil ve anahtar sayıları içeriyor. UYARI: başka oturum §5.4'ü düzenliyor; bittiğinde PDF yeniden üretilmeli, yoksa T:a4 başarısız olur. |
| R-REP-11 | "One .zip : code …, configuration …, Avro schemas, rule files, model JSON files" | Zip içeriği | `scripts/package.sh` | `scripts/package.sh` | NOT-VERIFIABLE-OFFLINE | Zip henüz üretilmedi (`dist/` yok; T:d12 skip). Script git'te izlenen dosyalardan üretiyor; rules/models/schemas/hive DDL/rapor dışlanmıyor, dokuz örnek dosya izleniyor. |
| R-REP-12 | "Presentation: … live demo: replay a short window, show triggers and candidates arriving, and query them in Hive" | Slayt + demo | §4 demo paragrafı, `docs/presentation/*.pptx`, `scripts/demo.sh` | `results/demo-demo-prova2/` | NOT-VERIFIABLE-OFFLINE | Slayt dosyası ve prova kayıtları var; canlı demo çevrimdışı doğrulanamaz. |
| R-REP-13 | §2.2 / §8.2 atıflar | İki DOI | References | | PASS | T:d8. |

## 12. Tuzaklar (§9)

| Kimlik | Spec § ve alıntı | Raporun göstermesi gereken | Raporda | Kanıt | Durum | Gerekçe |
|---|---|---|---|---|---|---|
| R-PIT-1 | "Local time. Ridgecrest is UTC−7 … Use UTC everywhere." | UTC | §3.2 | | PASS | T:h9: "2019-07-06 03:19:53 UTC, 5 July local time". |
| R-PIT-2 | "Accuracy for forecasts … use the Brier skill score and calibration, and never count PENDING_LABEL as 0" | Brier skill + kalibrasyon | §5.3 | scorer `pending_label 0` | PASS | T:h8, T:h11, T:h7. |
| R-PIT-3 | "Random splits … split by time" | Zaman bölmesi | §8 madde 5 | `models/*/v1.json` | PASS | T:h11, T:e4. |
| R-PIT-4 | "Tiny files … roll files by size or time" | | §3.1 | | PASS | Bkz. R-STO-11. |

---

## Bulgular (önem sırasıyla)

Yalnız FAIL ve PARTIAL satırları. Önem, puanlama ve teslim riskine göre sıralandı.

1. **FAIL, R-REP-1: isim ve öğrenci numarası yer tutucusu.** Spec §8.2 zorunlu içerik. Öneri: `report.md` satır 3 ve slayt 1'i doldur,
   `python py/report_pdf.py docs/report/report.md docs/report/report.pdf` ile PDF'i yenile. (Kullanıcı işi; T:d9 skip.)
2. **PARTIAL, R-ARCH-4 / R-UC4-14: katalog waveform ile adımlı değil (§3.2 `--wall-zero`).** UC4 gecikme ve lead time sonuçları yalnız
   "katalog önde" kurulumunda geçerli; adımlı kurulumda PRELIMINARY'nin ≤ 60 s gecikeceği türetilmiş, ölçülmemiş. Öneri: iki producer'ı aynı
   `--wall-zero` ile adımlı koşan en az bir `--speed 1` penceresi (M7.1) ve UC2'de aday yaşam döngüsünü trigger watermark'ına bağlayan düzeltme;
   rapor §5.4'ü ölçülen değerle güncelle. (Başka oturum bunun üzerinde çalışıyor gibi görünüyor: `results/latency-instep-2026-12-06/`.)
3. **PARTIAL, R-EXP6-1: provenance tamlığı.** Raporda geçen 7 run_id'nin (`uc3-features-1`, `uc3-features-2`, `uc4-train-features-3`,
   `uc4-train-features-4`, `uc3-bounded-w18`, `a1-lat-s0-live`, `a1-lat-s10000-live`) satırı repodaki hiçbir `experiment_runs` dökümünde yok
   (T:b2); §5.5'te hiç run_id yok (T:b5). Öneri: Hive'dan tüm `experiment_runs` satırlarını (34 yerine tümünü) `experiment_runs_all.txt`
   benzeri bir dökümle `results/`'a ekle; §5.5'e `train-eew_magnitude-v1`, `train-forecast_m3_7d-v1/-v2` ve registry görselinin run_id'lerini yaz.
4. **PARTIAL, R-EXP5-2: dört `--speed 1` gecikme koşusu eşzamanlı.** `f6-lat-m64/m71-L1000/L5000` 01:13:15–01:13:37 arasında başlayıp ≈64 dk
   birlikte koştu (T:h17). Rapor yalnızca "tek dizüstü" diyor. Öneri: §5.4/§6.5'e eşzamanlılığı yaz (ölçüm koşulu), mümkünse M7.1 L=1 s
   koşusunu tek başına tekrarla ve farkı raporla.
5. **PARTIAL, R-EXP3-2: v2 yeniden işleme paralel koşu, catch-up değil; v2 kurs scorer'ıyla skorlanmamış.** Öneri: v2 job'ını v1 bittikten
   sonra kanonik topic'in tamamını baştan okutan (yeni consumer group) bir koşu ekle, süresini ve çıktı eşitliğini raporla; v2'nin 14 günlük
   export alt kümesini `py/export_subset.py` + `py/score_fast.py` ile skorla (bellek yetmediyse UC3 yeterli).
6. **PARTIAL, R-WIN-3 / R-WIN-6: spec pencereleri raporda yazılı değil.** `--speed 1` pencereleri (07-04 17:00–18:00, 07-06 02:45–03:45)
   ve UC4 bölmesi (2010–2017 / 2018) yalnız kanıt/model dosyalarında (T:e3). Öneri: §5.4 başına iki cümle ekle.
7. **PARTIAL, R-UC1-8 / R-UC4-15 / R-REP-6: "Hive screenshots".** Görseller beeline metninden render edilmiş; UC1 ve UC4 görselleri Dev tier.
   Öneri: tam tier `f6-*` koşusu için UC1 ve UC4 Hive çıktısını (ör. `uc4_acceptance.hql` f6-lat-m71-L1000) aynı yöntemle görselleştir ya da
   gerçek terminal ekran görüntüsü al; raporda hangi görselin hangi tier olduğunu başlığa yaz.
8. **PARTIAL, R-UC3-11: Ridgecrest paragrafında `max_mag_7d 6.4` iddiası.** M6.4'ten hemen sonraki 07-04 18:00 ve 07-05 00:00 slotlarında
   kaynak `max_mag_7d` 4,61 ve 4,87 (T:h6; `uc3_plots.json`); 6.4 ilk 07-05 06:00 slotunda. Öneri: "max_mag_7d reached 6.4 from the
   07-05 06:00 slot (4.61 and 4.87 before, catalog version 1)" biçiminde düzelt; M7.1 öncesi için tek cümle ekle.
9. **PARTIAL, R-UC2-1 / R-UC2-2 / R-DATA-3: UC2 yorum ve araç sapmaları.** 15 s penceresi ilk trigger'dan; ±60 s yerel yeniden eşleştirme
   (tam tier'de %99,6 uyum); 14 günlük skorda indeksli `score_fast.py`. Öneri: `score_fast.py` eşdeğerliğini en az 10 blokla ve live/bounded
   tam çıktı üzerinde göster ya da kurs scorer'ını tam çalıştır (saatler sürer); 15 s yorumunu hocaya sor (STATUS "Hocaya sorulacaklar").
10. **PARTIAL, R-EXP5-1: throughput bounded okumayla.** Gerekçeli; öneri: raporda "spec'in `--speed max` canlı ölçümü producer'a bağlıdır"
    cümlesini bir kez ölçülmüş producer-yalnız throughput'la (`producer_14d_b.log`) tablo satırı yap.
11. **PARTIAL, R-ARCH-9: Dev tier boyut ölçümü raporda yok.** Öneri: §3.2'ye "Dev günü Kafka'da 188,6 MB → 14 gün ≈ 21 GB" ekle (STATUS S8).
12. **PARTIAL, R-STO-3: Parquet'te `*_ms` BIGINT + `*_ts` ikizi.** Raporda açık; spec'e tam uyum için `*_ms` yerine TIMESTAMP kolonları
    sözleşme adlarıyla sunan bir Hive view (`CREATE VIEW triggers_pq …`) eklenebilir.
13. **PARTIAL, R-TRK-6 / R-TRK-7: durum boyutu ve `withIdleness`.** Gerekçeli sapmalar; öneri: deney 4 koşusunda checkpoint boyutunu
    (`job_checkpoints.json` zaten var) rapora ekle.

NOT-VERIFIABLE-OFFLINE (doğrulama için Docker/Java/zip/sunum gerekir): R-UC1-6 (OrderingFixturesTest 10/10), R-UC3-7 (Uc3EngineTest 9
kontrol), R-REP-11 (zip içeriği), R-REP-12 (canlı demo); ayrıca Hive'daki `experiment_runs` satırlarının tamlığı (R-EXP6-1'in Hive tarafı).

## Test sonuçları ve bulgu eşlemesi

| Test | Sonuç | Bulgu |
|---|---|---|
| `ClaimTests` (C01–C81, 99 test, 428 sayı karşılaştırması; rapordaki ifade ↔ kaynak JSON/TXT, yuvarlama toleranslı) | hepsi geçti | Karşılaştırılan 428 sayının hepsi kaynakla aynı; tutarsız sayı yok. |
| `PathTests` (a1 yollar, a2 görseller, a3 görsel referansı, a4 PDF) | geçti | 88 farklı yol ve 16 görsel repoda var. |
| `RunIdTests.test_b1` | geçti | 40 run_id kanıtta. |
| `RunIdTests.test_b2` | **başarısız** | Bulgu 3 (7 run_id'nin experiment_runs satırı yok). |
| `RunIdTests.test_b5` | **başarısız** | Bulgu 3 (§5.5 run_id yok). |
| `SpecConstantTests.test_e3` | **başarısız** | Bulgu 6 (speed-1 pencereleri, UC4 bölmesi raporda yok). |
| `ConsistencyTests.test_h6` | **başarısız** | Bulgu 8 (`max_mag_7d` 6.4 iddiası). |
| `ConsistencyTests.test_h17` | **başarısız** | Bulgu 4 (eşzamanlı gecikme koşuları açıklanmamış). |
| `Section82Tests.test_d9` | skip | Bulgu 1 (isim/öğrenci no). |
| `Section82Tests.test_d12` | skip | R-REP-11 (zip üretilmedi). |

Denetimin sınırları: Java testleri, Hive sorguları ve zip içeriği çalıştırılamadı; PDF yalnız `pdftotext` ile anahtar ifadeler
düzeyinde karşılaştırıldı (sayfa düzeni/figür kalitesi değil); `rules/*.yaml`'daki `on`/`off` anahtarları YAML 1.1'de boolean
olduğundan PyYAML kullanan bir Python tüketicisi `True`/`False` anahtarı görür (Java tarafı etkilenmiyor; testler bunu normalize ediyor).

## Güncelleme (6 Ara akşam, aynı branch)

- R-ARCH-4 / R-UC4-14 (katalog adımlı değil): **PASS** — UC2 bölündü, iki pencere katalog adımlı ölçüldü
  (`results/latency-instep-2026-12-06/`, rapor §5.4, §10).
- R-EXP6-1 (provenance): **PARTIAL → daraldı** — 6 Ara koşuları, `uc4-train-features-3` ve `dev-uc4b-bounded` satırları
  `results/provenance-2026-12-06/experiment_runs_extra.txt`'te; kalan beş koşu (10 Ara) yerel export'tan aynı dosyaya eklendi; yalnız `uc3-features-1` arşivde yok (§7'de açık).
- R-EXP5-2 (gecikme koşularının eşzamanlılığı): **PASS** — §5.4 ve §10.
- R-WIN-3 / R-WIN-6 (pencereler, UC4 bölmesi): **PASS** — §5.4.
- R-UC3-11 (Ridgecrest max_mag_7d): **PASS** — paragraf düzeltildi (komşu hücreden revizyonla geçiş).
- R-UC1-8 / R-UC4-15 (Hive görüntüleri Dev tier): **PASS** — tam tier görüntüler (`img/hive_uc1_full.png`, `img/hive_uc4_full.png`).
- R-ARCH-9 (Dev tier boyutu): **PASS** — §3.2 (188,6 MB → ≈ 21 GB).
- Denetim 4'ün kalanları: deney 4 scorer'ı, checkpoint boyutu, STREAMING açıkça — **PASS** (§6.4, §10, Launcher).
- R-EXP3-2 (catch-up, v2 scorer'ı): **PASS (bir gün ölçeğinde)** — geç v2 tam tier günü 49 s'de yakaladı, kursun scorer'ı v1/v2 ve v2 forecast (0,4105) (`results/exp3-catchup-exp3cu-v2/`); 14 gün ölçeği raporda sınır.
- (7 Ara, son kontrol) R-ML-4 (§4.5 "again when the label changes"): **PASS** — kod vardı (`DelayedLabelJoin`, test), rapor
  açıkça söylemiyordu; §5.5'e ölçüm eklendi (f6-instep-m71-L1000: 76 değerlendirme, 8'i revizyondan sonra yeniden;
  `results/latency-instep-2026-12-06/evaluation_label_versions.txt`). Test: `test_e5b_delayed_label_reevaluation`.
- (7 Ara, son kontrol) §8.2 zip kendi içinde: **PASS** — zip açılınca raporun gösterdiği her yol var; `mvn -o test` 50/50;
  rapor testleri zip'te 183 geçti / 5 atlandı (kurs paketi açılınca 185 / 3; atlananlar: isimler, git yok). Script'ler 100755.
- (7 Ara, son kontrol) §8.2 "each with its run_id, the scorer's output and Hive screenshots": her kabul kontrolü ve deney
  bölümünde Hive görüntüsü var; deney 5'in gecikme cümlesi kursun scorer'ına ve adımlı katalog koşularına bağlandı.
- (7 Ara, son kontrol) §7 sözleşme: `infra/hive/contract.hql` kursun `contract.hql`'iyle 6 tabloda kolon, bölümleme ve format
  olarak uyumlu.
- (8 Ara) Kod testleri (spec şartı değil; ayrı ajanın bulguları): Java 68 test (operatörler MiniCluster'da, her
  operatör için checkpoint/restore, Java = Python model vektörleri), Python `tests/py` 17 test. Rapor §4, §5.2, §5.5, §6.4
  ve README güncellendi.
- (8 Ara) Sınır kalktı: REVISED ile eşini kaybeden adayın UC4 etiketi artık geri çekiliyor (`2d75ac1`); rapordaki
  koşular önceki kodla, etkisi `results/retraction-2026-12-08/`'de ölçüldü (7 etiket, sözleşme tabloları aynı). Kafka
  entegrasyon testleri, script testleri, `scripts/smoke_test.sh` ve CI eklendi (rapor §4, §5.5, §8, §10).
