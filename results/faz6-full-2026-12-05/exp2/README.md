# Deney 2 — geç veri duyarlılığı (spec §5, Robustness)

Bir gün (2019-07-06, M7.1 günü), tam tier (40 istasyon), `--speed max`; jitter 0 / 5 s × L 1 / 5 s.
Her jitter değeri kendi topic'ine bir kez basıldı (`seis.exp2.j0.chunks`, `seis.exp2.j5.chunks`; kursun producer'ı,
`--jitter J --seed 0`); bounded okuma topic'in sırasını birebir tekrarlar, dolayısıyla koşular tekrarlanabilir.
UC1 + UC2 (`--uc 1,2`), ajanda payı 10 s; ek kontrol koşusu `exp2-j5-L1000-s0` aynı girdiyle pay 0.

```bash
bash scripts/exp2_late.sh produce          # iki topic (results/faz6-full-2026-12-05/exp2/produce.log)
bash scripts/exp2_late.sh run              # 5 bounded koşu (script results/exp2_runs.log'a yazar; kayıt burada: exp2_runs.log)
bash scripts/hive.sh -f infra/hive/repair.hql
bash scripts/hive.sh -f infra/hive/exp2_counts.hql   # → hive_exp2.txt (+ hive_exp2.png)
bash scripts/hive.sh -f infra/hive/exp2_keys.hql     # → hive_exp2_keys.txt (j5-L5000 ↔ j0, anahtar düzeyinde)
```

## Sonuç (`hive_exp2.txt`)

| run_id | jitter | L | chunk (kabul) | too-late chunk | boşluk (s) | ort. gecikme (ms) | TRIGGER_ON | aday | MATCHED | DISCARDED | UC2 geç girdi |
|---|---|---|---|---|---|---|---|---|---|---|---|
| exp2-j0-L1000 | 0 | 1 s | 3 197 778 | 0 | 46 988 | 0 | 42 431 | 4 611 | 1 724 | 764 | 0 |
| exp2-j0-L5000 | 0 | 5 s | 3 197 778 | 0 | 46 988 | 0 | 42 431 | 4 611 | 1 724 | 764 | 0 |
| exp2-j5-L1000 | 5 s | 1 s | 2 191 177 | **1 006 601** (%31,5) | 1 424 035 | 1 381 | **1 578** | **23** | 1 | 22 | 0 |
| exp2-j5-L5000 | 5 s | 5 s | 3 197 778 | 0 | 46 988 | 1 999 | 42 431 | 4 611 | 1 724 | 764 | 0 |
| exp2-j5-L1000-s0 (pay 0) | 5 s | 1 s | 2 191 177 | 1 006 601 | 1 424 035 | 1 381 | 1 578 | 23 | 1 | 22 | 0 |

(Tekrar 0 her koşuda; "boşluk" jitter 0'da da 46 988 s: istasyonların veri boşlukları, manifest'te `gaps`.)

## Yorum

- **L ≥ jitter iken jitter görünmez:** j5-L5000'in trigger'ları ve aday durum satırları j0 ile **anahtar düzeyinde
  aynı** (iki yönde: trigger anahtarı + peak_ratio farkı 0 / 0, aday durum satırı + katalog olayı farkı 0 / 0;
  `infra/hive/exp2_keys.hql` → `hive_exp2_keys.txt`). Tek bedel gecikme: chunk'lar
  sıralama tamponunda ortalama 2,0 s bekler (j0'da 0) — UC4 alarmları da L kadar geç çıkar (gecikme pencereleri:
  L 1 → 5 s her şehirde uyarıyı 4,0–4,1 s kısaltıyor, `../latency/README.md`).
- **L < jitter iken referans yöntem çöker:** 5 s jitter'de L 1 s ile chunk'ların %31,5'i "too late" (side output
  `late_chunks`, boşluk sayılır). Spec'in kuralı "1 s'den uzun boşluktan sonra sıfırla ve 30 s ısın": sık boşluklar
  istasyonları sürekli ısınma sessizliğinde tutar → TRIGGER_ON 42 431 → 1 578 (%96 kayıp), aday 4 611 → 23. Kayıp
  sessizdir: hiçbir şey hata vermez, yalnız station_health'teki `chunks_too_late` ve `gap_seconds` bunu gösterir.
- **Ajanda payı:** jitter > L, UC2'ye watermark'tan sonra trigger gelmesini *mümkün* kılar (docs/report_notes.md); bu
  günün verisinde gerçekleşmedi: pay 0 ve pay 10 s koşularında UC2'ye geç gelen girdi 0
  (`experiment_runs.args.result.uc2_late_items`), aday durum satırları birebir aynı (fark 0 / 0). Pay yine de jitter
  > L koşularında güvenlik için verilir (`infra/run-job.sh` otomatik ekler); kanonik girdide 0'dır.
- **Seçim:** canlı akışta jitter'in üst sınırı biliniyorsa L ≥ o sınır seçilmeli; L'nin bedeli doğrusal gecikmedir,
  L < jitter'in bedeli ise algılamanın neredeyse tamamen kaybıdır.

Not: aday sayımında "son durum" aday başına en büyük `state_event_ms`; aynı milisaniyede iki durum yazıldığında
(ör. PRELIMINARY + DISCARDED) yaşam döngüsünde ileri olan seçilir — ilk yazımda eşitlik bozulmadığı için j0 763 /
j5-L5000 764 görünüyordu; satır düzeyinde fark yoktu.
