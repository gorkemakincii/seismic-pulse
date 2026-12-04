# Faz 2 — UC1 istasyon trigger'ları (2026-12-04)

Bitti kriteri (ROADMAP Faz 2): 10/10 fixture vakası geçiyor; Dev tier scorer JSON'u kayıtlı. **Karşılandı.**

## Kabul kontrolü 1 — sıralama fixture'ları

`flink-job/src/test/.../uc1/OrderingFixturesTest.java`: 5 fixture (in_order, reversed, duplicated, jittered_5s,
gapped_6s) × L = 1 s / 5 s = 10 vaka. Trigger'lar (tür + zaman), tekrarlar, geç chunk'lar ve sıfırlamalar kursun
`fixtures/ordering_expected.json`'ıyla birebir aynı. Her vaka hem saf mantıkla (`Uc1`) hem Flink operatörüyle
(`Uc1Operator`, MiniCluster) koşuyor. `mvn test` → 10/10.

## Kabul kontrolü 2 — Dev tier, scorer

Girdi: Dev tier (CLC, JRC2, SLA, SRT, TOW2), 2019-07-06 00:00–24:00 UTC (M7.1 günü), `--speed max`, jitter yok:
432 000 chunk + 1 036 800 heartbeat. L = 1 s, rule_version v1. Kod: `8e191da` (koşu 2).

```bash
python course-assets-v1/course-assets-v1/producers/waveform_producer.py --stations dev \
  --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z --speed max --log replay_log.jsonl
infra/run-job.sh live    dev-uc1-live-2    --uc 1 --lateness-ms 1000
infra/run-job.sh bounded dev-uc1-bounded-2 --uc 1 --lateness-ms 1000      # 1 günlük veri ~8 s
scripts/score.sh dev-uc1-bounded-2 --uc 1 --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z
python py/reconcile.py export/seismic --live dev-uc1-live-2 --bounded dev-uc1-bounded-2
```

| Metrik (scorer 1.0.0) | live-2 | bounded-2 |
|---|---|---|
| TRIGGER_ON | 5727 | 5727 |
| P pick'leri (pencere) | 5972 | 5972 |
| Eşleşen (±2 s, 1-1) | 2295 | 2295 |
| Precision | 0,401 | 0,401 |
| Recall | 0,384 | 0,384 |
| Trigger − pick, medyan / p95 | 100 ms / 1639 ms | 100 ms / 1639 ms |
| station_health satırı | 7190 | 7200 |
| Tekrar / geç / boşluk | 0 / 0 / 0 s | 0 / 0 / 0 s |

Reconciliation (`reconcile_live2_bounded2.json`): **IDENTICAL**. triggers_avro 11 454 / 11 454 satır aynı;
station_health 7190 satır aynı + bounded'da 10 satır "kesinleşmemiş kuyruk" (son 2 dakika × 5 istasyon: live akış
açıkken henüz yazılmamış, bounded girdinin sonunda yazar).

Hive (`hive_queries.txt`): experiment_runs (commit, replay, L), trigger türleri ve peak_ratio, istasyon başına sağlık
özeti, saat başına trigger (live Avro ve bounded Parquet tablolarından).

Koşu 1 (`dev-uc1-*-1`, kod `9590549`) aynı sonuçları verdi; tek fark `peak_ratio`nun OFF satırında eşik geçişindeki oran
olmasıydı. Koşu 1'in live satırında replay bilgisi boş: live job producer'dan önce başlatılmıştı (aşağıya bakın).

## Notlar

- Her istasyonda günde 86 400 chunk: kurs chunker'ı 2 s yerine 199 + 1 örnek üretiyor (docs/STATUS.md, hocaya sorulacak).
  Tek örneklik parçalar bitişik, boşluk sayılmıyor (gap 0 s).
- `peak_ratio`: TRIGGER_ON satırında eşiği aştığı andaki oran, TRIGGER_OFF satırında trigger boyunca en yüksek oran
  (recursive STA/LTA'da üst sınır LTA/STA = 30).
- `mean_delay_ms`: chunk'ın geldiği anda partition saati − chunk bitişi (event-time, deterministik; jitter'siz girdide 0).
- Precision/recall düşük görünüyor: pick'ler yalnız kataloğa girmiş olaylar için var, gün M7.1 artçılarıyla dolu ve
  açık bir trigger sürerken gelen yeni P varışı yeni bir ON üretmiyor. Referans yöntem; iyileştirme isteğe bağlı.
- Live koşunun experiment_runs satırı job gönderilirken yazılıyor. replay_offset_ms'in dolması için producer önce
  başlamalı (`--wall-zero` ile ileri bir an verilip log satırı yazıldıktan sonra live job gönderilir). Gecikme
  pencerelerinde (`--speed 1`) bu şart.
