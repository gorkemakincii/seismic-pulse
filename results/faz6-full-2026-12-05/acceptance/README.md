# Kabul kontrolleri tam tierde (Doğrulama 3: UC2 örnekleri ve UC3 n_30d Dev yerine 14 günlük koşularda)

```bash
# ufuk: live'ın son aday durumu (uc2_horizon.env)
bash scripts/hive.sh --hiveconf tez.runtime.io.sort.mb=64 --hivevar live=f6-live14b-v1 --hivevar bounded=f6-bounded14-p2 \
     --hivevar hour_ms=<saat> --hivevar horizon_ms=1563407981658 -f infra/hive/uc2_acceptance.hql
bash scripts/load_catalog_csv.sh     # bağımsız kaynak HDFS'te yoktu (0 satır) → yeniden yüklendi
bash scripts/hive.sh --hivevar run=f6-live14b-v1 --hivevar slot='2019-07-04 00:00:00' -f infra/hive/uc3_acceptance.hql
```

- `hive_uc2_full.txt`: durum satırları, REVISED örneği (`002a13753cf00ef3`: MATCHED 37432804 → REVISED 38469447 →
  REVISED 37432804 v2), geç UNMATCHED → MATCHED (`00380368f50805ca`: UNMATCHED 07-08 05:29:54, MATCHED 07-10 02:49:57 ile
  38472199), en yoğun saat 07-06 05:00 (240 aday, 119 eşleşen). Saat parametresi ilk denemede 04:00 verildi (219 aday,
  fark 0); en yoğun saatle `hive_uc2_full_busiest.txt`: 240 aday, live ↔ bounded fark 0, iki kez eşleşen olay yok.
- `hive_uc3_n30d_full.txt`: ilk live slotunda (2019-07-04 00:00) üç hücrenin n_30d'si Flink = Hive (7, 2, 3).
- Görüntüler: `docs/report/img/hive_uc2.png`, `docs/report/img/hive_uc3_n30d.png`.
