# Deney 4 — fault tolerance (spec §5, Robustness)

Live job M7.1 saatinde, çalışırken öldürülür; checkpoint'ten devam eder. Hive'da kayıp ve tekrar aranır, garanti
adlandırılır, kurtarma süresi ölçülür.

**Kurulum** (`scripts/exp4_kill.sh RUN`): 2019-07-06 02:45–04:15 tam tier (40 istasyon) koşuya özel topic'e
`--speed 10` (9 dk duvar saati); live job **UC1–UC4** (forecast_m3_7d v1 + eew_magnitude v1; UC3 kanonik katalog
topic'ini okur), checkpoint 10 s (HDFS), parallelism 2.
Olay zamanı 03:25:00 (M7.1 03:19:53'ten 5 dk sonra, artçılar yoğun) gelince **TaskManager konteyneri SIGKILL** ile
öldürülür, 15 s sonra yeniden başlatılır; Flink job'ı son tamamlanmış checkpoint'ten otomatik kurtarır (aynı job, aynı
run_id). Sonra job savepoint ile durdurulur, aynı topic'in bounded koşusu referans olur ve
`infra/hive/exp4_faults.hql` live ↔ referansı ufka kadar (aralık sonu − 10 dk; live savepoint'le durdurulduğu için
girdinin sonunu görmez) anahtar düzeyinde karşılaştırır.

**Neden `--speed 10` ve hangi hata modeli.** Spec'in hızları 1 / 60 / max; deney 4 bir hız şartı koymaz. 1 saatlik
M7.1 aralığını `--speed 1`'de koşmak 90 dk, `max`'ta ise job girdinin büyük kısmını kill anından önce bitirir (kill
"çalışırken" olmaz). `--speed 10` kill'i akışın ortasına koyar ve kill sonrasında hâlâ ~5 dk duvar saati veri gelir.
Hata modeli: TaskManager sürecinin ani ölümü (SIGKILL, konteyner yeniden başlar) ve Flink'in otomatik yeniden
başlatması (restart strategy, aynı job) — job'ı elle iptal edip savepoint/checkpoint'ten yeniden göndermek değil.
JobManager ve Kafka/HDFS ayakta kalır.

**UC3 forecast kontrolünün kapsamı.** UC3 yalnız kanonik katalog topic'inden beslenir; o topic 2020-01-15'e kadar
baştan yazılıdır ve live job onu ilk dakikada okur (katalog dalga formuyla adımlanmaz: kanonik topic'leri sabit tutma kararı; spec §3.2
"aynı --wall-zero" önerisinden bilinçli sapma, watermark hatasını da bu ortaya çıkardı). 126 000 forecast'ın çoğu
kill'den önce yazılıp commit edilmiştir: bu satırların 0 kayıp / 0 fazlalığı "restore sonrası yeniden yayım yok"u
gösterir, "uçuştaki veri kaybolmadı"yı değil. Uçuştaki veri için kanıt UC1, UC2 ve UC4 satırlarıdır.

```bash
bash scripts/exp4_kill.sh f6-exp4c
bash scripts/stop-live.sh f6-exp4c
bash infra/run-job.sh bounded f6-exp4c-ref --uc 1,2,4 --model-versions eew_magnitude=v1 \
     --chunks-topic seis.exp4.f6-exp4c.chunks --start 2019-07-06T02:45:00Z --end 2019-07-06T04:15:00Z
bash scripts/hive.sh -f infra/hive/repair.hql
source f6-exp4c/horizon.env; bash scripts/hive.sh --hivevar run=f6-exp4c --hivevar ref=f6-exp4c-ref --hivevar hz=$HZ \
     -f infra/hive/exp4_faults.hql
```

## İlk koşu (f6-exp4): hata bulundu

`f6-exp4/hive_exp4.txt`: kill'den sonra trigger'lar eksiksiz sürdü (kayıp 0) ama **UC2 bir daha aday yazmadı**:
referansta olup live'da olmayan 528 aday durum satırı (ilk eksik 03:24:28, live'ın son aday satırı 03:24:18) ve 148
tahmin. Neden: Flink watermark'ları checkpoint'lemez; restore edilen katalog kaynağı (kanonik topic 2020-01-15'e kadar
baştan yazılı, live job onu ilk dakikada sonuna kadar okur) yeni kayıt okumadığı için watermark üretmez (MIN) ve iki
girdinin minimumunu kullanan UC2 sonsuza dek bekler.

**Düzeltme** (`8173128`): katalog kaynağının arkasında `RestoredWatermark` operatörü (paralellik 1) son ilettiği
watermark'ı operatör durumuna yazar ve açılışta yeniden yayar. Saklanan değer checkpoint bariyerine kadar iletilen en
yüksek watermark olduğundan yeniden okunan kayıtlar geç kalmaz. Test: `RestoredWatermarkTest` (operatör test harness'ı,
snapshot → restore → yeni kayıt olmadan watermark geri gelir).

(`f6-exp4b`: yarıda kalan bir denemenin experiment_runs satırı run_id'yi tükettiği için ikinci gönderim reddedildi —
`f6-exp4b_submit_failed.log`; run_id tekilliği bilinçli.)

## Sonuç koşusu (f6-exp4d, UC1–UC4)

Kod: f6-exp4c `cc6bb59`, f6-exp4d `8f565ca`, referans f6-exp4d-ref `4c07949` — hepsi `RestoredWatermark` (`8173128`)
sonrası, `flink-job/src/main`, `rules`, `models` üçünde aynı (`git diff` boş); satırlar `../experiment_runs_all.txt`.

**Kayıp ve tekrar — HDFS (Hive, `f6-exp4d/hive_exp4.txt`, `hive_exp4.png`):**

| Tablo | satır | farklı anahtar | referansta olup live'da yok | live'da olup referansta yok |
|---|---|---|---|---|
| triggers | 5 114 | 5 114 | 0 | 0 |
| candidates (durum satırları) | 935 | 935 | 0 | 0 |
| predictions eew_magnitude (UC4) | 274 | 274 | 0 | 0 |
| alerts (UC4, alerted = true; ufka kadar 76 = 76, `f6-exp4d/hive_exp4_alerts.txt`) | 78 | 78 | 0 | 0 |
| predictions forecast_m3_7d (UC3) | 126 000 | 126 000 | 0 | 0 |
| station_health | 3 520 | 3 520 | — | — |

Anahtarlar deterministik: trigger (seed_id, kind, trigger_event_ms), aday durumu (candidate_id, state,
state_event_ms), tahmin (model_name, entity_id, event_ms). UC1/UC2/UC4 ufka kadar (aralık sonu − 10 dk; live
savepoint'le durdurulduğu için girdinin sonunu görmez), UC3 forecast'ları ufuksuz (yalnız katalogdan beslenir; iki
koşu da katalog topic'inin tamamını okur: 2019-06-04 → 2020-01-15, 900 slot × 140 hücre = 126 000). Satır = anahtar: tekrar yok.
(İlk Hive denemesinde kayıp/fazlalık kontrolleri tek bir UNION ALL sorgusuydu ve Tez'in 120 sayaç sınırını aştı;
`exp4_faults.hql` artık her kontrolü ayrı ifadede çalıştırır.)

**Garanti.** HDFS tabloları **exactly-once**: FileSink dosyaları yalnız checkpoint tamamlanınca commit eder; kill'de
açık (in-progress) dosyalar atılır, kaynak offset'leri ve operatör durumu son checkpoint'e (`chk-32`) döner ve aynı
kayıtlar yeniden işlenir → satır = anahtar, kayıp yok. Kafka çıktı topic'leri (`seis.triggers`, `seis.candidates`,
`seis.predictions`) **at-least-once**: kill öncesi 1 604 trigger anahtarı yayınlanmıştı, kurtarmadan sonra 3 542 kayıt
geldi, **32'si tekrar** (son checkpoint ile kill arasında yayınlanıp yeniden işlenenler). Tüketici deterministik
anahtarla tekilleştirir. Exactly-once Kafka (transactional sink) seçilmedi: tüketiciler ancak checkpoint commit'inde
(10 s) görürdü — alarm akışı için kabul edilmez (docs/report_notes.md).

**Kurtarma süresi** (`kill.log`, `job_rest.json`, `job_checkpoints.json`; kill ve Kafka CreateTime aynı saatten,
jobmanager konteynerinin saati). İki bağımsız tekrar:

| Olay (kill'den sonra) | f6-exp4d (UC1–UC4) | f6-exp4c (UC1, UC2, UC4) |
|---|---|---|
| TaskManager yeniden başlatıldı (script, 15 s bekleme) | 16,5 s | 16,5 s |
| JobManager hatayı gördü → RESTARTING ("TaskManager … is no longer reachable") | 24,3 s | 25,4 s |
| RUNNING (chk-32'den restore; job boyunca 65 checkpoint: 62 tamam, 3 başarısız) | 25,4 s | 26,4 s |
| **seis.triggers'ta ilk kayıt (kill → ilk yeni çıktı)** | **27,7 s** | **28,1 s** |
| Kafka tekrarları (at-least-once) | 32 | 49 |
| HDFS kayıp / fazlalık / tekrar | 0 / 0 / 0 | 0 / 0 / 0 |

Kurtarma süresinin çoğu hatanın fark edilmesi (konteyner yeniden doğduktan sonra kayıt ve heartbeat zaman aşımı) ve
15 s'lik yapay kesinti; restore'un kendisi ~1 s, restore'dan ilk çıktıya ~2,3 s. Bu sürede producer yazmaya devam etti
(×10 hızda 28 s ≈ 4,7 dk olay zamanı); job restore'dan sonra bunu topic'ten okudu — kaynak offset'leri checkpoint'te.
f6-exp4c'nin satır sayıları f6-exp4d'ninkilerle aynıdır (aynı girdi, deterministik kod); UC3 yalnız f6-exp4d'de var.

## Tekrar: bölünmüş UC2 ve kursun scorer'ı (6 Ara)

UC2 iki operatöre bölündükten sonra deney aynı script'le yeniden koşuldu (`f6-exp4e`, `results/exp4-f6-exp4e/`):
aynı satır ve anahtar sayıları, kayıp 0 / fazlalık 0, kill → ilk çıktı 29,7 s, Kafka 58 tekrar; kursun scorer'ı
öldürülüp kurtarılan live koşu ile referansın karar ölçütlerini aynı buldu (fark yalnız ufuktan sonraki kuyruk).
