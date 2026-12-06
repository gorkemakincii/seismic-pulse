# Deney 4 yeni kodla (bölünmüş UC2) ve kursun scorer'ıyla — f6-exp4e (6 Ara 2026)

Faz 6'nın deney 4 koşuları (`results/faz6-full-2026-12-05/exp4/`, sonuç koşusu `f6-exp4d`) UC2 tek operatörken yapıldı.
UC2 iki operatöre bölündükten sonra (`results/uc2-split-2026-12-06/`) job grafiği değişti; deney aynı script ve aynı
ayarlarla yeniden koşuldu ve Denetim 4'ün eksik bıraktığı scorer çıktısı eklendi.

**Kurulum:** `scripts/exp4_kill.sh f6-exp4e` (f6-exp4d ile aynı): 2019-07-06 02:45–04:15 tam tier, koşuya özel topic
`seis.exp4.f6-exp4e.chunks`, `--speed 10`, live UC1–UC4 (forecast_m3_7d v1 + eew_magnitude v1), checkpoint 10 s,
parallelism 2; olay zamanı 03:25'te TaskManager SIGKILL, 15 s sonra yeniden başlatılır, Flink job'ı son checkpoint'ten
otomatik kurtarır. Sonra savepoint'le durdurma, aynı topic'in bounded referansı `f6-exp4e-ref` ve
`infra/hive/exp4_faults.hql` (ufuk 04:05). Ortam: bulut VM (4 çekirdek, 15 GB); kod f6-exp4e `eaf79d1`, f6-exp4e-ref `00a021d` — ikisi de UC2 bölünmesi (`ebb29ae`) sonrası, `flink-job/src`, `rules`, `models`, `features` aynı (`git diff` boş).
Satırlar: `../provenance-2026-12-06/experiment_runs_extra.txt`.

## Kayıp ve tekrar — HDFS (`hive_exp4.txt`)

| Tablo | satır | farklı anahtar | referansta olup live'da yok | live'da olup referansta yok |
|---|---|---|---|---|
| triggers | 5 114 | 5 114 | 0 | 0 |
| candidates (durum satırları) | 935 | 935 | 0 | 0 |
| predictions eew_magnitude (UC4) | 274 | 274 | 0 | 0 |
| alerts (ufka kadar 76 = 76) | 78 | 78 | 0 | 0 |
| predictions forecast_m3_7d (UC3) | 126 000 | 126 000 | 0 | 0 |
| station_health | 3 520 | 3 520 | — | — |

Sayılar f6-exp4d'ninkilerle birebir aynı (aynı girdi, aynı kararlar; UC2'nin bölünmesi sonucu değiştirmedi).

## Kurtarma (`kill.log`, `job_rest.json`, `job_checkpoints.json`)

| Olay (kill'den sonra) | f6-exp4e | f6-exp4d (Faz 6) |
|---|---|---|
| TaskManager yeniden başlatıldı | 15,5 s | 16,5 s |
| RESTARTING | 26,4 s | 24,3 s |
| RUNNING (chk-32'den restore) | 27,4 s | 25,4 s |
| **seis.triggers'ta ilk kayıt (kill → ilk yeni çıktı)** | **29,7 s** | **27,7 s** |
| Kafka tekrarları (at-least-once) | 58 | 32 |
| HDFS kayıp / fazlalık / tekrar | 0 / 0 / 0 | 0 / 0 / 0 |

Checkpoint'ler: 61 tamam, 2 başarısız (kill sırasında), 1 restore; son checkpoint durum boyutu 24,8 MB (UC3'ün
2019-06-04'ten itibaren katalog haritası dahil), 332 ms.

## Kursun scorer'ı (`scorer_f6-exp4e.json`, `scorer_f6-exp4e-ref.json`; 02:45 → ufuk 04:05, `--uc 1,2,3,4`)

| Ölçüt | f6-exp4e (öldürülüp kurtarılan live) | f6-exp4e-ref (bounded) |
|---|---|---|
| UC1 trigger / P / R | 2 107 / 0,2416 / 0,3158 | aynı |
| UC2 aday / matched rate / DISCARDED / recall M2.5 | 234 / 0,668 / 0,201 / 0,530 | aynı |
| UC4 tahmin / MAE / hit / miss / FA | 234 / 0,587 / 16 / 29 / 60 | aynı |
| UC3 2019 Brier / skill (101 360 slot-hücre) | 0,019425 / 0,331 | aynı (15. ondalıkta toplama sırası) |
| UC2 resmi eşleşmeyle uyum | 0,976 | 1,0 |
| UC2 time-to-match p50 / p95 | 336 / 556 s | 341 / 560 s |
| station_health satırı | 3 520 | 3 600 |

Karar ölçütlerinin hepsi aynı. Farklar live'ın kesinleşmemiş kuyruğu (`scorer_diff_explained.txt`): live ufuktan sonra
savepoint'le durduruldu; referans girdinin sonuna kadar koştu. Son durumu farklı 65 adayın hepsinde farkı yaratan satır
ufuktan sonra: 62'si 24 saatlik UNMATCHED kararı (ilk trigger + 24 h), 1'i sonradan gelen MATCHED, 2'si sonradan gelen
REVISED; station_health'teki 80 satır ufuktan sonraki iki dakika. Yani "ufka kadar satırlar aynı" scorer'ın ufka kadar
alınan kararlarını eşitler; son durumu ufuktan sonra yazılan adayların skoru, live o satırları yazana kadar farklı kalır.

## Komutlar

```bash
bash scripts/exp4_kill.sh f6-exp4e
bash scripts/stop-live.sh f6-exp4e
bash infra/run-job.sh bounded f6-exp4e-ref --uc 1,2,3,4 --model-versions forecast_m3_7d=v1,eew_magnitude=v1 \
     --chunks-topic seis.exp4.f6-exp4e.chunks --start 2019-07-06T02:45:00Z --end 2019-07-06T04:15:00Z
bash scripts/hive.sh -f infra/hive/repair.hql
source results/exp4-f6-exp4e/horizon.env
bash scripts/hive.sh --hivevar run=f6-exp4e --hivevar ref=f6-exp4e-ref --hivevar hz=$HZ -f infra/hive/exp4_faults.hql
scripts/export.sh live:triggers_avro live:station_health_avro live:candidates_avro live:uc4_features_avro \
  live:predictions_avro bounded:triggers_avro bounded:station_health_avro bounded:candidates_avro \
  bounded:uc4_features_avro bounded:predictions_avro bounded:experiment_runs
python course-assets-v1/course-assets-v1/scorer/scorer.py --export export/seismic --run-id f6-exp4e --uc 1,2,3,4 \
  --start 2019-07-06T02:45:00Z --end 2019-07-06T04:05:00Z      # ve f6-exp4e-ref
```
