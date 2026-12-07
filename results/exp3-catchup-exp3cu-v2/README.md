# Deney 3: geç başlayan v2 (catch-up), bir gün ölçeğinde — exp3cu-v1 / exp3cu-v2 (7 Ara 2026)

Faz 6'nın deney 3'ünde (`results/faz6-full-2026-12-05/exp3_v2/`) v2, v1'den 18 s sonra ve producer hâlâ yazarken başladı:
iki job yan yana ilerledi, v2 v1'in işlediği geçmişi sonradan yakalamadı. Burada log önce tamamen yazıldı ve v1 onu
canlı işledi; v2 ancak ondan sonra, en eski offset'ten ve kendi consumer group'uyla (`seismic-exp3cu-v2`) başlatıldı.

**Kurulum** (`scripts/exp3_catchup.sh exp3cu-v1 exp3cu-v2`): 2019-07-06 tam günü, tam tier (40 istasyon), koşuya özel
topic `seis.exp3cu.chunks` (12 partition), kursun producer'ı `--speed max` (`py/produce_to.py`). İki live job UC1–UC4,
kanonik katalog topic'i; v1 = `rules/v1.yaml` + forecast_m3_7d v1, v2 = `rules/v2.yaml` (UC1 on 3,5) + forecast_m3_7d v2
(+ `lift` alanı); ikisi de eew_magnitude v1. Ortam: bulut VM (4 çekirdek, 15 GB), kod `8328b0c` (UC2 bölünmüş).
Ölçüm: JobManager saatiyle; "günün sonu" = UC4 operatörünün girdi watermark'ı 23:59:50'yi geçti (dalga formu yolunun
tamamı işlendi). Satırlar: `../provenance-2026-12-06/experiment_runs_extra.txt`.

## Catch-up (`catchup.json`, `catchup.log`)

| | süre |
|---|---|
| producer: 4 234 578 mesaj (tam gün) | 116 s (v1 gönderiminden itibaren) |
| v1 günün sonunda | v1 gönderiminden 121 s sonra (producer'dan 4 s sonra) |
| v2 gönderimi → RUNNING | 5,4 s |
| **v2 gönderimi → günün sonu (geçmişin tamamı yakalandı)** | **49,0 s** (RUNNING'den 43,6 s; ≈ 97 000 mesaj/s) |

v2, v1'in canlı işlemek zorunda olduğu günü (producer hızıyla 2 dakikada) 44 saniyede yeniden işledi; v1 bu sırada
çalışmaya devam etti (iki job aynı TaskManager'da). Kapsam bir gün; 14 günlük log için doğrusal ölçek ≈ 10 dakika
(deney 5'in bounded throughput'u da aynı düzeyde: 186 k–315 k mesaj/s, daha güçlü makinede).

## v1 ↔ v2 (kursun scorer'ı, 2019-07-06; `scorer_exp3cu-v1.json`, `scorer_exp3cu-v2.json`)

| | v1 (on 4,0) | v2 (on 3,5) |
|---|---|---|
| UC1 TRIGGER_ON / precision / recall | 42 431 / 0,252 / 0,425 | 47 728 / 0,237 / 0,449 |
| UC2 aday / matched rate / yanlış aday/gün / katalog recall M2.5 | 4 611 / 0,561 / 1 687 / 0,728 | 5 228 / 0,521 / 2 109 / 0,754 |
| UC4 tahmin / MAE / hit / miss / FA | 4 604 / 0,656 / 21 / 51 / 106 | 5 221 / 0,661 / 23 / 49 / 118 |
| **UC3 forecast, 2019 (101 360 slot-hücre) Brier / skill** | 0,01943 / 0,331 | **0,01712 / 0,4105** |

- v1'in UC1/UC2 değerleri Faz 6'nın aynı gün için bounded koşusuyla (`exp2-j0-L1000`, bölünmeden önceki kod) aynı:
  live = bounded ve UC2 bölünmesi kararları değiştirmedi.
- Kural v2 (on 3,5): %12,5 daha çok TRIGGER_ON, recall artıyor, precision düşüyor; daha çok aday ve eşleşme ama
  daha çok yanlış aday (Faz 6'nın 14 günlük sonucuyla aynı yön).
- **forecast_m3_7d v2 kursun scorer'ıyla skorlandı: skill 0,331 → 0,4105** (UC3 yalnız katalogdan beslenir; tahminler
  ve skor 14 günlük f6-live14b-v2 koşusununkilerle aynıdır — Hive'daki 0,411 ile tutarlı).

## Hive (`hive_exp3.txt`, `scripts/exp3_v2.sh compare exp3cu-v1 exp3cu-v2`)

Şema evrimi aynı sonuç: okuyucu şeması v2 (`lift`), v1 dosyalarında `lift` NULL, v2'de 126 000 tahminin 93 600'ünde
dolu (ort. 1,56); TRIGGER_ON 42 431 → 47 728; aday son durumları MATCHED 1 721 → 1 816, PENDING_VALIDATION 1 710 → 2 139
(live, gün sonunda kesinleşmemiş), DISCARDED 764 → 828; artçı günlerinde en yüksek hücre tahmini v1'de 1,0, v2'de
0,94–0,96.

## Komutlar

```bash
python scripts/prefetch_waveforms.py --dates 2019-07-06
bash scripts/exp3_catchup.sh exp3cu-v1 exp3cu-v2
bash scripts/exp3_v2.sh compare exp3cu-v1 exp3cu-v2
scripts/export.sh live:triggers_avro live:station_health_avro live:candidates_avro live:uc4_features_avro \
  live:predictions_avro bounded:experiment_runs
python course-assets-v1/course-assets-v1/scorer/scorer.py --export export/seismic --run-id exp3cu-v1 --uc 1,2,3,4 \
  --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z          # ve exp3cu-v2
```
