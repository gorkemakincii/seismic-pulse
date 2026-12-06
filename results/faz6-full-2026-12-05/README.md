# Faz 6 — tam tier ve spec §5 deneyleri (2026-12-05 / 06)

Tam tier: 40 istasyon (`--stations all`), kanonik 14 gün 2019-07-04 → 07-18 (`seis.waveform.chunks`, 44 786 249 chunk +
heartbeat = 59 301 449 mesaj, retention −1) ve kanonik katalog (`seis.catalog.feed`, 2000 → 2020-01-15; live job `uc3.warmup_from` 2019-06-04 offset'inden okur).
Producer kursunki, aynen (`py/produce_to.py` yalnız topic adını değiştirir ve heap eşitlik bozucusunu ekler).

| Klasör | Spec | Ana run_id'ler | Sonuç (kısa) |
|---|---|---|---|
| `latency/` | §4 UC4 timing, §5.5 gecikmeler | f6-lat-m64-L1000/-L5000, f6-lat-m71-L1000/-L5000 | uçtan uca p50 1,16 s (L 1) / 5,17 s (L 5); M7.1 alarmı origin'den 8,2 s sonra; kör bölge Ridgecrest + Trona |
| `exp1/` | §5.1 reconciliation | f6-live14b-v1 ↔ f6-bounded14-p2 | ufka kadar her tabloda 0 fark; farkların hepsi kesinleşmemiş kuyruk; kurs scorer'ı iki koşuda |
| `exp2/` | §5.2 geç veri | exp2-j0/j5 × L1000/L5000 (+ s0 kontrolü) | L ≥ jitter: sonuç jitter'siz ile birebir; L < jitter: %31,5 too-late, TRIGGER_ON −%96 |
| `exp3_v2/` | §5.3 v2 yeniden işleme | f6-live14b-v1 ↔ f6-live14b-v2 | kural on 3,5: TRIGGER_ON +%13,8; forecast v2 (log1p, purge, `lift`) skill 0,331 → 0,411; Avro şema evrimi |
| `exp4/` | §5.4 fault tolerance | f6-exp4d (UC1–UC4), f6-exp4c; ilk hata f6-exp4 | HDFS exactly-once (kayıp/tekrar 0), Kafka at-least-once (32 tekrar); kill → ilk çıktı 27,7 s |
| `exp5/` | §5.5 performans | f6-bounded14-p1/p2/p4 | 318 / 217 / 188 s (186 k / 273 k / 315 k mesaj/s), çıktılar aynı; station_health Parquet'te 7,2× (triggers 1,46×) küçük, sorgu 4,9× hızlı (aynı dosya sayısında 1,9×) |

§5.6 provenance: her koşunun `experiment_runs` satırı var; Faz 6, eğitim ve demo koşularının bütün kolonları
`experiment_runs_all.txt`'te (live koşuların end_time'ı `scripts/stop-live.sh` → `py/set_end_time.py`; geriye dönük
doldurma `live_end_time_backfill.txt`). Her deneyin README'si run_id'leri ve komutları verir.
`end_time` NULL kalan 5 satır sonuç üretmemiş denemelerdir (run_id tekilliği yüzünden satırları kalır):
`f6-live-v1`/`-v2` (commit `ffc3868`, UC3 + UC4 aynı job'da "Hash collision" → `f1cc45d`), `f6-live14-v1`/`-v2`
(kanonik producer'ın ilk denemesi heap eşitliğinde çöktü, job'lar iptal edildi → `0dd4686`, topic yeniden basıldı,
`f6-live14b-*`), `f6-exp4b` (gönderim reddedildi, `exp4/f6-exp4b_submit_failed.log`).

Bu fazda bulunan ve düzeltilen hatalar:

- **ML sink uid çakışması** (`f1cc45d`): iki modelin tahmin sink'leri aynı uid'yi alıyordu ("Hash collision on
  user-specified ID"); uid model adını içerir, `FullGraphTest` dört UC'li grafiği live ve bounded kurar.
- **Kurs producer'ının heap eşitliği** (`0dd4686`): ~50 M mesajda iki kayıt aynı (send_ms, …) anahtarına düşünce
  dict'ler karşılaştırılıp `TypeError` veriyordu; `TieBreakHeap` ekleme sırasıyla bozar (gönderim sırası aynı).
- **Restore sonrası katalog watermark'ı** (`8173128`): deney 4'ün ilk koşusunda UC2 kill'den sonra takıldı;
  `RestoredWatermark` son watermark'ı operatör durumundan yeniden yayar.
- **Son aday durumu sorgularında eşitlik bozucu** (`cc6bb59`): aynı milisaniyede iki durum yazıldığında yaşam döngüsü
  sırası.
