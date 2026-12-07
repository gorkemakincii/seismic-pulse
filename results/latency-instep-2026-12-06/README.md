# Gerçek hızlı pencereler, katalog dalga formuyla ADIMLI (6 Ara 2026)

Faz 6'nın gecikme koşuları (`results/faz6-full-2026-12-05/latency/`, `f6-lat-*`) önceden yazılmış kanonik katalog topic'ini
okuyordu; o kurulumda UC2'nin katalog watermark'ı hep öndeydi ve ölçülen gecikmeler yalnız o düzen için geçerliydi
(Doğrulama 3 M2). Burada katalog spec §3.2'deki gibi dalga formuyla aynı `--wall-zero` ile adımlı basıldı ve aynı
pencereler UC2 bölünmesinden sonraki kodla (`results/uc2-split-2026-12-06/`) ve kontrol için bölünmeden önceki kodla koşuldu.

**Kurulum** (`scripts/latency_instep.sh`): tam tier (40 istasyon), `--speed 1`, jitter 0, L = 1 s, eew_magnitude v1,
parallelism 1, checkpoint 30 s (f6-lat-* ile aynı). Her koşunun kendi topic'leri: dalga formu `seis.instep.<ad>.chunks`,
katalog `seis.instep.<ad>.catalog` (kursun producer'ları, `py/produce_to.py`; katalog 2019-06-04 → pencere başı hızlı,
pencere boyunca olay dakikası başına bir heartbeat). Live job'lar `scripts/stop-live.sh` ile savepoint'le durduruldu.

| run_id | Pencere | Kod | Not |
|---|---|---|---|
| f6-instep-m71-L1000 | 2019-07-06 02:45–03:45 (M7.1 03:19:53) | bölünmüş UC2 (`ebb29ae`) | |
| f6-instep-m64-L1000 | 2019-07-04 17:00–18:00 (M6.4 17:33:49) | bölünmüş UC2 (`ebb29ae`) | |
| f6-instep-m71-L1000-old | 2019-07-06 02:45–03:45 | bölünmeden önceki kod (`bc62f5f`) | kontrol |

Üç koşu aynı anda, bulut VM'de (4 çekirdek, 15 GB; Kafka, HDFS, Hive ve Flink aynı makinede) koştu; f6-lat-* ise Görkem'in
dizüstünde (20 çekirdek). Gecikme mutlak değerleri bu yüzden makineden etkilenir; kontrol koşusu aynı makinede, aynı anda.
Satırlar: `../provenance-2026-12-06/experiment_runs_extra.txt`.

## Kursun scorer'ı (pencereyle sınırlı; `*/scorer.json`)

| run_id | katalog | UC1 P / R | aday | tahmin | MAE | hit / miss / FA | scoring ms p50 / p95 | uçtan uca ms p50 / p95 |
|---|---|---|---|---|---|---|---|---|
| f6-lat-m71-L1000 (Faz 6) | önceden yazılmış | 0,228 / 0,330 | 179 | 179 | 0,64 | 14 / 26 / 47 | 102 / 122 | 1 162 / 2 137 |
| **f6-instep-m71-L1000** | **adımlı** | 0,228 / 0,330 | 179 | 179 | 0,636 | 14 / 26 / 47 | **87 / 108** | **1 142 / 2 116** |
| f6-instep-m71-L1000-old | adımlı | 0,228 / 0,330 | 174 | 174 | 0,641 | 14 / 26 / 46 | **2 402 / 25 003** | **4 006 / 26 057** |
| f6-lat-m64-L1000 (Faz 6) | önceden yazılmış | 0,319 / 0,369 | 107 | 107 | 0,73 | 1 / 4 / 12 | 97 / 116 | 1 163 / 2 165 |
| **f6-instep-m64-L1000** | **adımlı** | 0,319 / 0,369 | 107 | 107 | 0,731 | 1 / 4 / 12 | **67 / 107** | **1 142 / 2 086** |

- **Bölünmüş UC2 ile katalogun adımlı olması hiçbir şeyi değiştirmiyor:** scorer'ın bütün karar ölçütleri (UC1 trigger,
  eşleşme, aday, tahmin, MAE, hit / miss / FA) f6-lat-*'la aynı (`summary.json`, `scorer_equal_to_reference`), gecikme
  dağılımı da aynı düzeyde (alarm, P penceresi tamamlandıktan ~0,1 s sonra).
- **Bölünmeden önceki kod adımlı katalogda alarmları bekletiyor:** puanlama gecikmesi (emitted − ready) p50 2,4 s, p95
  25,0 s, en çok 44,4 s — PRELIMINARY, iki girdinin minimumu olan watermark'ta bir sonraki katalog heartbeat'ini bekledi.
  Raporun önceden türettiği "60 s'ye kadar" cezası böylece ölçüldü. Pencerenin sonunda katalog heartbeat'i bir daha
  gelmediği için son ~30 s hiç karara bağlanmadı: yeni kodda olup eskide olmayan 14 aday satırı (03:44:34–03:44:53) ve
  5 tahmin (03:44:27–03:44:51) (`new_vs_old_tail.txt`); geri kalan bütün satırlar (trigger, health, aday, tahmin, etiket,
  değerlendirme) iki kodda aynı (`summary.json`, `new_vs_old_code_m71`).
- M7.1 ana şokunun alarmı eski kodda da gecikmedi (origin → alarm 8,12 s): üçüncü istasyonun trigger'ından ~3 s sonra
  03:20:00 katalog heartbeat'i geldi, P penceresi de o sırada doluyordu — rastlantı. Aynı saatteki diğer alarmlar
  bekledi (ör. M̂ 5,47 adayı `b67ad21720cb9b0a`: ilk trigger'dan 15,0 s yerine 22,8 s sonra).

## Şehir başına uyarı süresi (s, scorer; L = 1 s)

| Olay | run | Ridgecrest | Trona | Barstow | Bakersfield | Lancaster | San Bernardino | Los Angeles | Las Vegas |
|---|---|---|---|---|---|---|---|---|---|
| M6.4 | f6-lat-m64-L1000 | −7,25 | −8,24 | 15,68 | 27,54 | 23,49 | 38,00 | 42,90 | 49,53 |
| M6.4 | **f6-instep-m64-L1000** | −7,34 | −8,33 | 15,59 | 27,46 | 23,40 | 37,92 | 42,81 | 49,45 |
| M7.1 | f6-lat-m71-L1000 | −2,66 | −1,92 | 23,49 | 30,67 | 29,19 | 45,26 | 48,95 | 56,34 |
| M7.1 | **f6-instep-m71-L1000** | −2,58 | −1,84 | 23,57 | 30,75 | 29,27 | 45,34 | 49,03 | 56,42 |
| M7.1 | f6-instep-m71-L1000-old | −2,59 | −1,86 | 23,56 | 30,73 | 29,25 | 45,33 | 49,02 | 56,41 |

Fark ≤ 0,1 s (makine ve heartbeat taneciği); kör bölge aynı: Ridgecrest ve Trona.

## Gecikme bütçesi (`py/latency_budget.py`, `budget.json`; M ≥ 6 alarmı, olay ekseni)

| Kalem (s) | M6.4 adımlı | M6.4 f6-lat | M7.1 adımlı | M7.1 f6-lat |
|---|---|---|---|---|
| origin → ilk trigger | 6,70 | 6,70 | 1,04 | 1,04 |
| ilk → 3. istasyon trigger'ı | 0,41 | 0,41 | 2,45 | 2,45 |
| 3 s P penceresi | 3,00 | 3,00 | 3,00 | 3,00 |
| pencere sonu → kapatan chunk'ın varışı | 0,91 | 0,92 | 0,49 | 0,50 |
| varış → özellik hazır (L + heartbeat watermark'ı) | 2,08 | 2,02 | 1,03 | 1,10 |
| hazır → yayın | 0,11 | 0,08 | 0,10 | 0,10 |
| **origin → alarm** | **13,21** | **13,12** | **8,11** | **8,19** |

## Kafka = HDFS (`kafka_counts.txt`)

seis.triggers / seis.candidates / seis.predictions'ta bu koşuların kayıtları HDFS satırlarıyla aynı sayıda:
m71 3 139 / 584 / 179, m64 2 214 / 338 / 107, m71-old 3 139 / 570 / 174.

## Durum ve checkpoint boyutu (`*/checkpoints.json`, Flink REST, son tamamlanan checkpoint)

| run_id | checkpoint (tamam / başarısız) | durum boyutu | süre |
|---|---|---|---|
| f6-instep-m71-L1000 | 125 / 0 | 630 164 B (0,63 MB) | 430 ms |
| f6-instep-m64-L1000 | 125 / 0 | 320 032 B (0,32 MB) | 427 ms |
| f6-instep-m71-L1000-old | 125 / 0 | 629 313 B | 435 ms |

40 istasyonun STA/LTA ve filtre durumu, sıralama tamponları, açık P pencereleri, UC2 adayları ve katalog olayları
(2019-06-04'ten), UC4 özellikleri ve gecikmeli etiket join'i birlikte < 1 MB.

## Gecikmeli etiket join'i: etiket değişince yeniden değerlendirme (`evaluation_label_versions.txt`)

Spec §4.5 "evaluates a prediction when its label arrives and again when the label changes": f6-instep-m71-L1000'de
76 UC4 tahmini değerlendirildi, 8'i katalog revizyonu etiketi değiştirince yeni `label_version`'la bir kez daha
(ör. `b83b467db7f0503c`, M̂ 4,58: etiket 4,46 → 4,56, mutlak hata 0,122 → 0,022); f6-instep-m64-L1000'de 37 ve 1.

## Komutlar

```bash
python scripts/prefetch_waveforms.py --dates 2019-07-04,2019-07-06
scripts/latency_instep.sh f6-instep-m71-L1000 2019-07-06T02:45:00Z 2019-07-06T03:45:00Z seis.instep.m71 \
  --lateness-ms 1000 --model-versions eew_magnitude=v1
scripts/latency_instep.sh f6-instep-m64-L1000 2019-07-04T17:00:00Z 2019-07-04T18:00:00Z seis.instep.m64 \
  --lateness-ms 1000 --model-versions eew_magnitude=v1
# kontrol: bölünmeden önceki kodun jar'ı (git worktree, bc62f5f) flink-job/target'ta, job gönderilince yenisi geri konur
scripts/latency_instep.sh f6-instep-m71-L1000-old 2019-07-06T02:45:00Z 2019-07-06T03:45:00Z seis.instep.m71old \
  --lateness-ms 1000 --model-versions eew_magnitude=v1 --code-commit bc62f5f0-upstream
scripts/export.sh live:triggers_avro live:station_health_avro live:candidates_avro live:uc4_features_avro \
  live:predictions_avro live:labels_avro live:evaluation_avro bounded:experiment_runs
python course-assets-v1/course-assets-v1/scorer/scorer.py --export export/seismic --run-id RUN --uc 1,2,4 --start S --end E
python py/latency_budget.py export/seismic f6-instep-m64-L1000 f6-instep-m71-L1000 f6-instep-m71-L1000-old \
  --json results/latency-instep-2026-12-06/budget.json
python py/instep_summary.py export/seismic results/latency-instep-2026-12-06
python py/label_versions.py export/seismic f6-instep-m71-L1000 f6-instep-m64-L1000 \
  > results/latency-instep-2026-12-06/evaluation_label_versions.txt
```
