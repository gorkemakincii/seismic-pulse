# Düzeltmeler (5 Ara 2026) — inceleme bulguları S1–S11 + ek bulgular

Ortam: bu makine (Windows 11, Docker Desktop), küme `infra/compose.sh up -d --build`, Dev tier (5 istasyon).
Run'lar `infra/run-job.sh`; her run'ın experiment_runs satırı HDFS'te.

## A1 — UC4 gecikmesi: UC2 ajanda payı (S9)

**Sorun.** UC2 ajandası watermark'ın `agenda_slack_s = 10 s` gerisinde işliyordu; her PRELIMINARY, dolayısıyla her UC4
tahmini ve alarmı, gereksiz yere ~9 s gecikiyordu.

**Neden pay gerekmez (jitter 0).** Kaynak watermark'ı `maxTs − (L + max_chunk_ms) − 1`; UC1 bir chunk'ı `bitiş + L ≤ saat`
olunca bırakır ve trigger zamanı ≥ chunk başı. Bırakılan chunk bir önceki saatte bırakılmamıştı (`bitiş > saat_önceki − L`),
dolayısıyla trigger zamanı > `saat_önceki − L − max_chunk` = o partition'ın önceki watermark'ı ≥ UC2'deki watermark.
Bir chunk bitişinden δ > L sonra gelirse (jitter > L; heartbeat ızgarası yüzünden en fazla +1 s) bu sınır aşılabilir:
o koşular payı `--agenda-slack-ms` ile verir (`infra/run-job.sh` jitter > L iken jitter + 2 s ekler). *(Eşik ilk yazımda
"L + max_chunk" idi; Doğrulama 1 düzeltti.)*

**Değişiklik.** `rules/v1.yaml uc2.agenda_slack_s: 0`, koşu başına `--agenda-slack-ms` (experiment_runs.args). Offset
çözümlemesindeki jitter payı ajanda payından ayrıldı (sabit 10 s, `Launcher.OFFSET_JITTER_PAD_MS`).

**Kanıt 1 — kararlar değişmiyor.** Dev günü (2019-07-06) bounded, aynı kod, pay 0 (`a1-s0-bounded`) ↔ 10 s (`a1-s10-bounded`):
7 tablo birebir aynı (wall alanları hariç): triggers 11 454, candidates 3 706, uc4_features 1 021, predictions 1 021,
labels 1 557, evaluation 1 557, station_health 7 200 → `a1_slack0_vs_slack10_bounded.json` (`py/compare_runs.py`).

**Kanıt 2 — gecikme.** `--speed 1`, 2019-07-06 03:17–03:27 (M7.1 03:19:53), Dev tier, ayrı topic `seis.a1.lat.chunks`
(`py/produce_to.py`), iki live job aynı anda aynı veriyi okur; kurs scorer'ı (`scripts/score.sh --uc 1,2,4`):

| | pay 0 (`a1-lat-s0-live`) | pay 10 s (`a1-lat-s10000-live`) |
|---|---|---|
| scoring latency medyan / p95 | **67 / 100 ms** | 8 661 / 9 195 ms |
| end-to-end latency medyan / p95 | **1 113 / 1 124 ms** | 9 690 / 10 214 ms |
| M7.1 lead time: Ridgecrest / Trona | −2,6 / −1,9 s | −11,7 / −11,0 s |
| Barstow / Bakersfield / Lancaster | **23,6 / 30,7 / 29,3 s** | 14,5 / 21,6 / 20,1 s |
| San Bernardino / Los Angeles / Las Vegas | **45,3 / 49,0 / 56,4 s** | 36,2 / 39,9 / 47,3 s |

Tahminler (4) ve MAE aynı; her şehirde +9,1 s. Dev tier (5 istasyon) — resmi değerler tam tier pencerelerinde (Faz 6).

## A2 — `arrivalWallMs` kaynakta

`MsgDeserializer` atar (önce UC1 operatöründeydi): end-to-end gecikme kaynak → UC1 kuyruklanmasını da kapsar.

## A3 — Kafka çıktı topic'leri (S1)

Live koşu `seis.triggers` (anahtar seed_id, 12 partition), `seis.candidates` (candidate_id), `seis.predictions`
(entity_id; + model_name/model_version) topic'lerine sözleşme satırının JSON'unu yazar (`common/KafkaOut.java`,
AT_LEAST_ONCE, linger 0). Bounded yazmaz; `--kafka-out false` kapatır. Topic kurulumu `infra/topics.sh` (S11).
Kanıt: yukarıdaki koşuda M7.1 alarmı `seis.predictions`'a, HDFS dosyası checkpoint'te kapanmadan düştü
(`prediction 4,70, alerted true, scoring 100 ms`).

## A4 — Script ve test düzeltmeleri

- Tüm `infra/*.sh`, `scripts/*.sh`: `ROOT` Git Bash'te `pwd -W` (C:/...), `MSYS_NO_PATHCONV=1` — Windows'ta `hive.sh`,
  `export.sh`, `score.sh` çalışıyor.
- `infra/run-job.sh`: python venv'den (Windows'ta `python3` yok → `replay_offset_ms` sessizce düşüyordu); çıktıdaki CR
  temizlenir; replay satırı job'ın `--chunks-topic`'ine göre seçilir ve yazdırılır.
- `ContractSinkTest`: `OUT.toUri()`; Windows'ta HADOOP_HOME yoksa atlanır (Linux'ta koşar).
- `results/faz4-dev-2026-12-04/uc3-bounded-1/reconcile.json` (27 MB, başarısız deneme) çıkarıldı, README'de not.
- `scripts/stop-live.sh`: live koşuyu savepoint ile durdurur (açık Avro dosyaları commit edilir).

Testler: 43/43 (Linux konteyneri, `maven:3.9.12-eclipse-temurin-21`).

## A5 — Eğitim izi ve iki modelin kaydı (S2, S3)

- `py/ml_platform.py`: `write_experiment_run` (run_kind = train, Java `ExperimentRuns.SCHEMA` ile aynı kolonlar),
  `training_sets` / `model_registry`'de `run_id`; `scripts/publish_ml.sh` experiment_runs'ı da yayımlar.
- `--register-only`: model yeniden eğitilir, kayıtlı JSON'la aynı olduğu doğrulanır (JSON'a dokunulmaz).
  - eew_magnitude v1: `uc4-train-features-4` (eğitim topic'i, yeni kod) → 427 satır, MAE 0,214 / 0,242, katsayılar aynı.
  - forecast_m3_7d v1: `uc3-features-2` (2000–2020, `seis.catalog.history`) → göreli katsayı farkı < 1e-6;
    Brier skill 2018 0,287 / 2019 0,281.
- Hive: `hive_ml_registry.txt` (model_registry 2 satır, experiment_runs'ta 2 eğitim satırı). code_commit `553e76beea34-dirty`:
  eğitim script'lerinin değişiklikleri o an commit'lenmemişti (sonraki commit `20d0e21`).

## A6 — UC3 warm-up spec'e döndü, yeni kodla yeniden koşu (S4)

`uc3.warmup_from` = 2019-06-04 (spec §2.3 "fixed"). Kurs scorer'ı, live penceresi (`--uc 3`):

| Koşu | Katalog başlangıcı | Brier skill (2019-07-04 → 2019-12-31, warm-up dışı, olgun etiket; n = 101 360 = 724 slot × 140 hücre) |
|---|---|---|
| `uc3-live-3` (resmi) | 2019-06-04 | **0,3310** |
| `uc3-bounded-3` | 2019-06-04 | 0,3310 (live = bounded) |
| `uc3-bounded-w18` (varyant) | 2018-07-04 | 0,3335 |

Fark +0,0025: 30 günlük warm-up'ın train/serve farkı (hours_since_m3) ölçülebilir ama küçük; resmi sonuç spec'teki değerle.
Live = bounded (`uc3-bounded-3/reconcile.json`): region_profiles 126 000, predictions 126 000, labels 118 160,
evaluation 118 160 — hepsi IDENTICAL.
2018 / 2019 Brier skill (`uc3-score-v1c`, katalog 2017'den, live_from 2018): **0,287 / 0,281**;
`uc3_calibration_2019.png`, `uc3_ridgecrest_cell.png` (hücre: `uc3-live-3`).

## A7 — UC4 2018 MAE'si kurs scorer'ından (S5) ve dışlananlar (S6)

`uc4-eval-2018`: eğitim topic'i (`seis.training.chunks`) 2018 kısmı + `seis.catalog.history` + eew_magnitude v1,
bounded, `--uc 1,2,4`; scorer `--start 2018-01-01 --end 2019-01-01`: **MAE 0,253** (59 tahminin eşleşen 32'si; Python doğrulama
bölmesi 0,242, 28 satır, P pick süzgeçli). `uc4_train_v1_register.json`: `events_by_magnitude_and_outcome` (M ≥ 4: 13 olayın
11'i eğitim satırı, 2'si P doğrulanamadı) ve `p_mismatch_by_station`.

## A8 — Şemalar ve rapor notları (S10, S11)

`schemas/*.avsc` (9 tablo × Avro/Parquet + experiment_runs; `AvscFilesTest`), `infra/topics.sh`, `docs/report_notes.md`.
