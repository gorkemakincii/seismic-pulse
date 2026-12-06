# Denetim 4 — spec PDF'ine karşı son denetim (6 Ara 2026)

Üç bağımsız ajan `Seismic_Pulse_Term_Project.pdf`'i satır satır repo, rapor ve zip ile karşılaştırdı (§0–3/6/7, §4 + 4.5,
§5/8/9). BLOCKER yok; çekirdek mantık spec'e uyuyor, kontrol edilen ~30 sayı kanıtla tutuyor. Bulguların çoğu raporun
sunumunda; bir yanlış iddia (§5.5 registry'de v2) ve bir DDL hijyeni hatası vardı.

Kısıt: Docker Desktop kapalı. HDFS'in volume'u yok; yeniden başlatmak verileri silebilir (`infra/recover.sh` kullanılmaz).
Bu yüzden Hive/HDFS gerektiren işler yapılmadı; rapor bunları "ölçülmedi" diye açıkça yazar. Yerel `export/seismic`
kopyası scorer işleri için yeterli.

## Bulgular → düzeltmeler

| Bulgu | Tür | Düzeltme |
|---|---|---|
| `infra/hive/contract.hql`'de 6 tablo iki kez tanımlı, ikinci blok eski kolonlarla | YANLIŞ | Eski blok silindi; 21 tablo, tekrar yok |
| §5.5 "model_registry'de v2" | YANLIŞ | Yerel `export/ml/model_registry/*.parquet` 3 satır (`model_registry_rows.txt`, `img/ml_registry.png`); eski Hive görseli v2'den önce alınmıştı, kaldırıldı |
| UC3 dönemi "14 gün" etiketi | YANLIŞ | live tahminler 2019-07-04 → 12-31 (724 slot × 140 hücre); özet ve scorer tablosu düzeltildi |
| Parquet'te TIMESTAMP yerine BIGINT `*_ms` + `*_ts` ikizi açıklanmamış | YANLIŞ | Yeni §3.1'de spec §7 sapması olarak açıklandı |
| Spec §7 depolama düzeni bölümü yok | EKSİK | Yeni §3.1 (dizinler, `*_bounded` tablolar, MSCK REPAIR, küçük dosyalar) ve §3.2 (UTC, D4 → `stations.csv`, 59,3 M mesaj dökümü) |
| UC3 Brier değerleri yok (yalnız skill) | EKSİK | §5.3 tablosu: Brier / base-rate Brier / skill (2018, 2019, uc3-live-3, w18); PENDING_LABEL notu |
| UC4 dışlanan olaylar büyüklük × istasyon | EKSİK | §5.4 tablosu (45/321, 11/117, 6/40, 2/13) + en çok P uyuşmazlığı olan 7 istasyon; INCOMPLETE/INVALID; M6.4 gecikme satırları |
| Sunum slaytları yok (spec §8.2) | EKSİK | `docs/presentation/seismic-pulse-trackC.pptx` (11 slayt, İngilizce konuşmacı notları) |
| Deney 2 için scorer çıktısı yok | EKSİK | `exp2_scorer/` (aşağıda) |
| Deney 4 için scorer çıktısı yok | EKSİK | Yapılmadı (Hive/HDFS gerekir); rapor §6.4 anahtar düzeyi kontrolün ufka kadar eşit skor anlamına geldiğini açıklar |
| UC1/UC2 küçük sapmalar (600 s tekrar belleği, 15 s pencere ilk trigger'a bağlı, 600 s REVISED bekletmesi, ±60 s yeniden eşleştirme) | ZAYIF | §5.1/§5.2 metinleri; REVISED örneğinin zamanları katalogdan doğrulandı (00:11:24 → 00:21:24; 16:15:46 → 16:25:46) |
| "state = a few doubles" | ZAYIF | Reorder tamponu ≤ L + 1 s, UC4 3 s P pencereleri; checkpoint boyutu ölçülmedi (§10) |
| run_id'siz sayılar (0,293; ~9 s; 32/49 tekrar) | ZAYIF | run_id'ler eklendi |
| Spike koşuları experiment_runs'tan önce; train satırlarında `track = "C"` | ZAYIF | §7 notu + `img/experiment_runs.png` (`experiment_runs_table.txt`) |
| §4 eğitim komutlarında `--register-only`, v1 soy zinciri | ZAYIF | Eklendi |
| Deney 2 neden bounded; deney 5 live'ın producer'a bağlı olduğu | ZAYIF | §6.2, §6.5 |
| Demo `--speed 4` gerekçesi; demo görseli; demo.sh / stop-live.sh / run-job.sh Türkçe çıktı | ZAYIF | Rapor demo paragrafı + `img/demo_hive.png`; çıktılar İngilizce |
| UC3 grafik etiketleri Türkçe | ZAYIF | `py/uc3_plots.py` İngilizce; yeniden üretildi (`uc3_plots.json` değişmedi) |
| Kaynaklar eksik | ZAYIF | Flink execution mode, Kafka 4.1, Kleppmann ch. 4/11/12, Hueske & Kalavri ch. 3/6/7 |

## Deney 2 scorer'ı

Kursun scorer'ı (`py/score_fast.py`, 2019-07-06, `--uc 1,2`), girdiler `py/export_subset.py` ile `export_runs/exp2`'ye
(bounded ağacı yeterli: exp2 koşuları yalnız orada; live ağacının taranması durduruldu). JSON'lar `exp2_scorer/`.

| run_id | UC1 P | UC1 R | UC2 matched rate | yanlış aday/gün | katalog recall | grup uyumu |
|---|---|---|---|---|---|---|
| exp2-j0-L1000 | 0,252 | 0,425 | 0,561 | 1 687 | 0,728 | 0,9986 |
| exp2-j0-L5000 | 0,252 | 0,425 | 0,561 | 1 687 | 0,728 | 0,9977 |
| exp2-j5-L1000 | 0,172 | 0,060 | 1,0 (23 adayın 22'si DISCARDED) | 0 | 0,001 | 1,0 |
| exp2-j5-L5000 | 0,252 | 0,425 | 0,561 | 1 687 | 0,728 | 0,9986 |
| exp2-j5-L1000-s0 | = j5-L1000 | | | | | |

j0-L5000 ↔ j0-L1000: aday satırları anahtar düzeyinde aynı (17 399 satır, iki yönde 0 fark). Grup uyumu ve p95
time-to-match farkı scorer'dan: `final_candidates` eşit (state rank, catalog_version) satırlar arasında ilk okunanı tutar;
4 611 adayın 7'sinde böyle birden fazla satır var → seçim dosya sırasına bağlı.

## Yapılmayanlar (rapor §10'da açıkça yazılı)

- Deney 3 için gerçek yeniden işleme (catch-up) koşusu ve v2 scorer'ı: Docker + saatler gerekir; v2 Hive'da karşılaştırıldı.
- Katalog dalga formuyla adımlı koşu (UC2 min watermark cezası ölçülmedi).
- Checkpoint/durum boyutu ölçümü.
- Launcher'da runtime mode'u açıkça STREAMING yapmak (jar yeniden derleme + koşu gerekir; varsayılan kaldı).
- Deney 4 scorer'ı (bkz. yukarı).

## Komutlar

```bash
# registry satırları (Docker'sız, yerel export)
./.venv/Scripts/python -c "import pyarrow.parquet as pq; print(pq.read_table('export/ml/model_registry').to_pandas())"
# UC3 grafikleri
./.venv/Scripts/python py/uc3_plots.py export/seismic --calibration-run uc3-score-v1c --cell-run uc3-live-3 --out results/fixes-2026-12-05
# deney 2 scorer'ı
./.venv/Scripts/python py/export_subset.py export/seismic export_runs/exp2 exp2-j0-L1000 exp2-j0-L5000 exp2-j5-L1000 exp2-j5-L5000 exp2-j5-L1000-s0
./.venv/Scripts/python py/score_fast.py --export export_runs/exp2 --run-id <run> --uc 1,2 --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z
# sunum
node build.js docs/presentation/seismic-pulse-trackC.pptx <pptx skill>/scripts/apply_theme.js   # pptxgenjs 3.12.0
# rapor
./.venv/Scripts/python py/report_pdf.py docs/report/report.md docs/report/report.pdf
```
