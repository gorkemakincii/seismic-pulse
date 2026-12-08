# UC4 etiketinin geri çekilmesi: eski ↔ yeni kod, tam tier M7.1 günü (8 Ara 2026)

Değişiklik (`2d75ac1`): bir katalog revizyonu adayın eşini başka adaya verdiğinde ya da eşleşmeyi bozduğunda
`candidates_avro`'ya REVISED (eşsiz) satırı zaten yazılıyordu, ama UC4 etiketi son değerinde kalıyordu (raporun eski
sınırı). Artık yeni bir etiket sürümü `RETRACTED` yazılır (`labels_avro.label_status`, label NaN); ortak gecikmeli join
bunu da değerlendirir (`evaluation_avro.label_status = RETRACTED`, hatalar NaN; kolon sonradan eklendi, eski dosyalarda
NULL); yeni eş gelirse yeni sürümle yeniden etiketlenir. `infra/hive/uc4_acceptance.hql` son sürümü geri çekilmiş
adayları değerlendirme dışında bırakır.

**Kurulum:** aynı girdi, iki kod: 2019-07-06 tam tier (40 istasyon, 4 234 578 mesaj, topic `seis.exp3cu.chunks`), kanonik
katalog, `--uc 1,2,4`, eew_magnitude v1, bounded, parallelism 2. f7-ret-0706-old = değişiklikten önceki kod (`5d658d5`,
git worktree'den jar), f7-ret-0706 = yeni kod (`2d75ac1`). İkisi de `result.uc2_late_items=0`, ~30 s. Bulut VM (4 çekirdek).

## Sonuç

| Tablo | eski | yeni | fark |
|---|---|---|---|
| triggers_avro | 84 831 | 84 831 | aynı (`compare_contract_tables.json`) |
| station_health_avro | 57 629 | 57 629 | aynı |
| candidates_avro | 17 399 | 17 399 | aynı |
| predictions_avro (eew_magnitude) | 4 604 | 4 604 | aynı |
| uc4_features_avro | 4 611 | 4 611 | aynı |
| labels_avro | 4 909 | 4 916 | yalnız yeni: 7 RETRACTED (`label_diff.json`) |
| evaluation_avro | 4 897 | 4 904 | yalnız yeni: 7 RETRACTED |

- Değişiklik yalnız etiket ve değerlendirme satırlarını ekliyor; sözleşme tabloları (kursun scorer'ının okudukları) satır
  satır aynı, yani scorer'ın bütün sayıları (UC4 MAE dahil: scorer kendi resmi eşleştirmesini kullanır) değişmez.
- 7 aday: hepsi MATCHED → REVISED (eşsiz) geçmişli (`label_diff.json` örnekleri), yani katalog revizyonundan sonra eşini
  kaybedip yeniden bulamayanlar. Günde etiketli 2 162 UC4 tahmininin %0,3'ü.
- Flink'in kendi değerlendirmesinde son etiketle MAE 0,6559 → 0,6556 (`uc4_last_label_mae.txt`); Hive kabul sorgusu
  (`hive_uc4_acceptance.txt`) aynı farkı gösteriyor (3≤M<4 404 → 401, 4≤M<5 45 → 44, M<3 1 710 → 1 707) ve aynı
  `evaluation_bounded` tablosundan eski koşunun satırlarını `label_status` NULL, yeninin DECIDED / RETRACTED okuyor.

## Önceki koşular

Rapordaki koşular (14 gün dahil) değişiklikten önceki kodla yapıldı ve kodları `experiment_runs.code_commit`'te kayıtlı;
o koşularda eşini kaybeden adayların son etiketi eski değerinde kaldı. 14 günlük koşu bu ortamda tekrarlanamadı
(kanonik 14 günlük topic yalnız Görkem'in makinesindeki Kafka'da). Bu bölüm etkinin büyüklüğünü en yoğun günde ölçer.

Not: ilk deneme `f7-bounded14-ret` 14 günlük argümanlarla `seis.waveform.chunks`'a gönderildi; bu ortamda o topic yalnız
Dev tier gününü (5 istasyon, 1 468 800 mesaj) içerdiği için koşu yalnız o günü işledi (`f7-bounded14-ret.log`). Sonuç
olarak kullanılmadı.

## Komutlar

```bash
git worktree add /tmp/wt-old 5d658d5 && (cd /tmp/wt-old/flink-job && mvn -q -o package -DskipTests)
cp /tmp/wt-old/flink-job/target/seismic-pulse-flink-0.1.0.jar flink-job/target/     # eski kod
bash infra/run-job.sh bounded f7-ret-0706-old --uc 1,2,4 --model-versions eew_magnitude=v1 \
  --chunks-topic seis.exp3cu.chunks --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z --code-commit 5d658d5ebf78
(cd flink-job && mvn -q -o package -DskipTests)                                       # yeni kod
bash infra/run-job.sh bounded f7-ret-0706 --uc 1,2,4 --model-versions eew_magnitude=v1 \
  --chunks-topic seis.exp3cu.chunks --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z --code-commit 2d75ac18a442
scripts/export.sh bounded:triggers_avro bounded:station_health_avro bounded:candidates_avro bounded:predictions_avro \
  bounded:uc4_features_avro bounded:labels_avro bounded:evaluation_avro bounded:experiment_runs
python py/compare_runs.py export/seismic bounded f7-ret-0706-old f7-ret-0706 \
  triggers_avro,station_health_avro,candidates_avro,predictions_avro,uc4_features_avro
python py/label_diff.py export/seismic f7-ret-0706-old f7-ret-0706
scripts/hive.sh --hivevar run=f7-ret-0706 --hivevar t=bounded -f infra/hive/uc4_acceptance.hql
```
