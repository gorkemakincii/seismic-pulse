# Deney 3 — v2 yeniden işleme (spec §5, Kappa)

İki live job aynı kanonik topic'leri (`seis.waveform.chunks` 14 gün tam tier, `seis.catalog.feed`) en baştan, **ayrı
consumer group'larla** (`seismic-<run_id>`) aynı anda okudu (v2, v1'den 18 s sonra gönderildi; ikisi de offset 0'dan
başladı — spec'in "earliest offset'ten, yeni consumer group olarak v1'in yanında" koşulu; v2 v1'in işlediği geçmişi
sonradan yakalayan bir koşu değil, onunla paralel ilerleyen bir koşudur. Geçmişi sonradan yeniden işleme, bounded
koşularla aynı topic'ten zaten gösterildi: deney 1); çıktılar aynı Hive tablolarına, `rule_version` /
`model_version` partition'larına yazıldı.

| run_id | Kural | forecast_m3_7d | eew_magnitude | Consumer group |
|---|---|---|---|---|
| f6-live14b-v1 | `rules/v1.yaml` (UC1 on 4,0) | v1 | v1 | seismic-f6-live14b-v1 |
| f6-live14b-v2 | `rules/v2.yaml` (UC1 on **3,5**) | **v2** | v1 | seismic-f6-live14b-v2 |

```bash
bash scripts/exp3_v2.sh start   f6-live14b-v1 f6-live14b-v2   # iki live job (infra/run-job.sh)
bash scripts/stop-live.sh f6-live14b-v1; bash scripts/stop-live.sh f6-live14b-v2   # lag 0 olunca, savepoint
bash scripts/exp3_v2.sh compare f6-live14b-v1 f6-live14b-v2   # şema evrimi + infra/hive/exp3_v2.hql
```

Çıktı: `hive_exp3.txt` (tam), `hive_exp3.png` (aynı çıktı, terminal görünümünde).

## Model v2 (forecast_m3_7d)

`py/uc3_train.py --log1p … --purge-days 7 --output-fields lift` (eğitim koşusu `train-forecast_m3_7d-v2`, özellik
koşusu `uc3-features-2`; rapor `uc3_train_v2.json`; model_registry'de kayıtlı):
- 7 sayım/oran özelliğine `log1p` (max_mag_7d hariç): v1'in `rate_ratio_7d` ve `n_*` katsayıları artçı dizilerinde
  doğrusal ekstrapolasyonla olasılığı 1'e dayıyordu.
- Train ile doğrulama arasında 7 günlük purge (etiket ufku sızmasın).
- Yeni çıktı alanı `lift = prediction / baseline` (baseline > 0; yoksa null) → **Avro şema evrimi**.

## Sonuçlar (Hive, `hive_exp3.txt`)

**Şema evrimi.** `predictions_avro`'nun okuyucu şeması `ALTER TABLE … SET TBLPROPERTIES ('avro.schema.url' = …v2.avsc)`
ile v2'ye geçti; dosyalar yeniden yazılmadı. v1 dosyalarında alan yok → okuyucunun varsayılanı (null):

| model | sürüm | run | satır | lift dolu | ort. lift |
|---|---|---|---|---|---|
| eew_magnitude | v1 | f6-live14b-v1 | 50 561 | 0 | NULL |
| eew_magnitude | v1 | f6-live14b-v2 | 58 040 | 0 | NULL |
| forecast_m3_7d | v1 | f6-live14b-v1 | 126 000 | 0 | NULL |
| forecast_m3_7d | v2 | f6-live14b-v2 | 126 000 | 93 600 | 1,56 |

v2'de 32 400 satır (= 36 hücre × 900 slot) null: o hücrelerin 2000–2017 M ≥ 3 oranı 0 → baseline 0, lift tanımsız.
Parquet ikizi (`predictions_bounded`) için `ALTER TABLE … ADD COLUMNS (lift DOUBLE)` (Parquet kolonları adla eşler).
Java tarafında aynı garanti test edilir: `PredictionSchemaEvolutionTest` (v1 dosyası v2 şemasıyla → lift null; v2
dosyası v1 şemasıyla okunur).

**Kural v2 (UC1 on 4,0 → 3,5).**

| | v1 | v2 |
|---|---|---|
| trigger satırı / TRIGGER_ON | 841 176 / 420 616 | 957 299 / 478 679 (+%13,8) |
| aday: MATCHED | 13 461 | 14 249 |
| aday: UNMATCHED | 23 061 | 28 244 |
| aday: DISCARDED | 10 592 | 11 604 |
| aday: REVISED | 1 422 | 1 427 |
| aday: PENDING_VALIDATION (live sonu, henüz karar yok) | 2 039 | 2 531 |
| UC4 tahmini (her PRELIMINARY) | 50 561 | 58 040 |

Düşük eşik daha çok eşleşme (+788) ama orantısız daha çok eşleşmeyen aday (+5 183) getiriyor.
(Aday son durumları eşitlik bozuculu sorguyla, `hive_exp3_states.txt`; `hive_exp3.txt`'teki ilk sorgu aynı ms'deki iki
durumda rastgele seçiyordu ve birkaç adayı CONFIRMED/PRELIMINARY gösteriyordu — infra/hive/exp3_v2.hql düzeltildi.)
Kursun scorer'ı v1 koşusunu (f6-live14b-v1) deney 1'de skorladı (`../exp1/scorer_f6-live14b-v1_uc*.json`: UC1
P / R 0,244 / 0,474, UC2 matched rate 0,372, UC3 skill 0,331, UC4 MAE 0,941). v2 koşusu scorer'la skorlanmadı: 14 günün
alt kümesini çıkarma işi makinenin belleği daraldığında durduruldu; v1 ↔ v2 karşılaştırması bu yüzden Hive'da (yukarıdaki
sayılar) ve UC3 için aşağıdaki Brier tablosunda (aynı slotlar, olgun etiketler). (28 Aralık: 14 günlük v2, bounded koşu
`f7-bounded14-v2` ile skorlandı: `results/exp3-v2-14days-2026-12-28/`.)

**Model v2, aynı slotlar (2019-07-04 → 2019-12-31, warm-up dışı, olgun etiket; n = 101 360):**

| | Brier | Brier (taban oran) | Brier skill |
|---|---|---|---|
| v1 (f6-live14b-v1) | 0,01943 | 0,02904 | **0,331** |
| v2 (f6-live14b-v2) | 0,01712 | 0,02904 | **0,4105** |

v1'in 0,331'i önceki resmi UC3 koşusuyla (`uc3-live-3`, results/fixes-2026-12-05) aynı. Python eğitim raporundaki
test_2019 skill'i (v2 0,334) bütün 2019'u kapsar (204 400 satır); buradaki pencere live dönemidir.

**Artçı günleri (07-06 … 07-10), hücre başına en yüksek tahmin:** v1 1,0 / 1,0 / 1,0 / 0,998 / 0,991 (doyma);
v2 0,952 / 0,956 / 0,948 / 0,939 / 0,935; günlük en büyük lift ~19 (sorgu kolonları ayrı ayrı max alır: en yüksek
tahmin, en yüksek baseline ve en büyük lift farklı hücrelerden gelebilir).

## Geçiş ve geri alma

- **Geçiş:** tüketiciler (Hive sorguları, dashboard) `model_version='v2'` / `rule_version='v2'` partition'ını seçer;
  v1 ve v2 aynı tabloda yan yana durur, ikisi de experiment_runs'ta kural/model SHA-256'larıyla kayıtlı.
- **Geri alma:** v2 job'ı durdurulur (`scripts/stop-live.sh`), sorgular v1 partition'ına döner. Okuyucu şeması v1'e
  alınabilir (`ALTER TABLE predictions_avro UNSET TBLPROPERTIES ('avro.schema.url')` → DDL'deki v1 şeması); v2
  dosyaları v1 şemasıyla da okunur (fazla alan yok sayılır). Hiçbir dosya yeniden yazılmaz.

## Dürüst sınır

v2'nin tasarımı (log1p, purge) v1'in 2019 artçı davranışına bakılarak seçildi; seçim ölçütü 2018 doğrulama skill'idir
(0,2934), ama 2019 sayıları tamamen kör bir test değildir (docs/report_notes.md).
