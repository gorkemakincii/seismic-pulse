# Faz 3 — UC2 adaylar ve katalog eşleştirme (2026-12-04)

Bitti kriteri (ROADMAP Faz 3): scorer UC2 çıktısı + 3 örnek sorgu kayıtlı. **Karşılandı.**

Girdi: Dev tier (CLC, JRC2, SLA, SRT, TOW2), 2019-07-06 tam gün, `--speed max`, jitter yok; katalog feed'i
2019-06-04 → 2020-01-15 (`catalog_producer.py --speed max`, 124 124 kayıt). L = 1 s, rule_version v1. Kod: `d474bf5`.

```bash
python course-assets-v1/course-assets-v1/producers/catalog_producer.py --start 2019-06-04T00:00:00Z \
  --end 2020-01-15T00:00:00Z --speed max --log replay_log.jsonl
infra/run-job.sh live    dev-uc2-live-2    --uc 1,2 --lateness-ms 1000
infra/run-job.sh bounded dev-uc2-bounded-2 --uc 1,2 --lateness-ms 1000     # ~18 s
scripts/score.sh dev-uc2-bounded-2 --uc 1,2 --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z
python py/reconcile.py export/seismic --live dev-uc2-live-2 --bounded dev-uc2-bounded-2
scripts/hive.sh --hivevar live=dev-uc2-live-2 --hivevar bounded=dev-uc2-bounded-2 \
  --hivevar hour_ms=1562439600000 --hivevar horizon_ms=1562457411148 -f infra/hive/uc2_acceptance.hql
```

## Scorer (UC2, pencere 2019-07-06)

| Metrik | live-2 | bounded-2 |
|---|---|---|
| Aday (≥ 3 istasyon) | 1021 | 1021 |
| DISCARDED payı | 0,293 | 0,293 |
| Matched rate (DISCARDED hariç) | 0,902 | 0,902 |
| False candidates / gün | 71 | 71 |
| Katalog recall (M ≥ 2,5, ≤ 100 km) | 0,268 | 0,268 |
| Resmi eşleşmeyle uyum | 0,948 | 0,966 |
| Time-to-match medyan / p95 | 370 s / 575 s | 374 s / 584 s |

Live ile bounded'ın farkı yalnız "uyum" ve "time-to-match"te: bounded girdinin sonunda live'ın henüz görmediği
zamanı da işliyor (07-07 sonrası katalog revizyonları, 24 h UNMATCHED). Aşağıdaki reconciliation bunu ayırıyor.

## Reconciliation (`dev-uc2-bounded-2/reconcile.json`): IDENTICAL

| Tablo | Aynı | Yalnız bounded (kesinleşmemiş kuyruk) | Fark / yalnız live / açıklanamayan |
|---|---|---|---|
| triggers_avro | 11 454 | 0 | 0 / 0 / 0 |
| station_health_avro | 7 190 | 10 | 0 / 0 / 0 |
| candidates_avro | 3 645 | 90 (durum zamanı > live'ın ulaştığı 23:56:51) | 0 / 0 / 0 |

## Kabul örnekleri (`hive_uc2_acceptance.txt`)

1. **Durum geçişleri:** PRELIMINARY 1021, CONFIRMED 722, PENDING_VALIDATION 722, DISCARDED 299, MATCHED 651,
   REVISED 243, UNMATCHED 77 (bounded).
2. **REVISED:** aday `00955bf5e478b9ee`: 14:01:41 PENDING_VALIDATION → 14:04:31 MATCHED `38464103` v1 → 14:05:41 yeni
   yayınlanan `38464111` daha düşük skorla eşleşince REVISED (eşleşme geri çekilip yenisine geçti).
3. **UNMATCHED → MATCHED:** aday `6d90f2d35b370f81` (ilk trigger 07-06 01:32:30): 24 saat sonra UNMATCHED, katalog
   olayı `38456887` 07-07 12:12:58'de yayınlanınca MATCHED.
4. **Yoğun artçı saati (07-06 19:00–20:00 UTC, 51 aday, 28 eşleşme):** live ile bounded'ın son durumları live'ın ufkuna
   kadar **0 fark**; hiçbir katalog olayı birden fazla adayla eşleşmemiş (1-1).

## Tasarım ve gözlemler

- UC2 tek anahtarlı tek operatör (`Uc2Operator`): trigger'lar ve katalog yayınları bir event-time ajandasında
  bekler, watermark (iki girdinin minimumu) ilerledikçe zaman sırasıyla, aynı anda (yayın, trigger, kapanış,
  24 h kontrolü; sonra kimlik) sırasıyla işlenir. Bounded'da katalog topic'i çok önce okunsa da sonuç aynı.
- Eşleştirme scorer'daki resmi kuralla aynı; her değişiklikte ±60 s çevresi (ve mevcut eşleri) yeniden eşleştirilir.
  İlk eşleşme MATCHED, eşi değişen (ya da kaybeden) daha önce eşleşmiş aday REVISED.
- İstasyonların hepsine 150 km'den uzak katalog olayları hiç tutulmaz (hiçbir adayla eşleşemez); eski sürüm ve
  tekrar yayınlar yok sayılır.
- **Bulunan hata (düzeltildi, `d474bf5`):** katalog kaynağı paralellik 2 ile çalışınca split almayan alt görev live'da
  watermark yaymıyor, UC2 hiç ilerlemiyordu (koşu 1: live'da 0 aday). Kaynak paralellik 1.
- Katalog recall düşük (0,27): Dev tier'de yalnız 5 istasyon var ve aday için 4 istasyon gerekiyor; tam tier'de
  (40 istasyon) ölçülecek. Time-to-match ~6 dk: simüle katalogda v1 dakikalar sonra yayınlanıyor.
- UC2 paralellik 1 (tek anahtar): hacim düşük (günde ~10 bin trigger); performans deneyinde ayrıca not edilecek.
