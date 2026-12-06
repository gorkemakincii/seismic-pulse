# Demo provası (spec §8.2: kısa pencereyi replay et, trigger ve adayların gelişini göster, Hive'da sorgula)

```bash
bash scripts/demo.sh demo-prova2        # 2019-07-06 03:17–03:23 (M7.1 03:19:53), 40 istasyon, --speed 4
```

Toplam ~4 dk duvar saati: 45 s hazırlık (topic, producer, live job), 90 s replay, 20 s boşaltma, savepoint'le durdurma,
Hive (yalnız üç tablo onarılır) ~1 dk.

- `stream.txt` (konsol akışı, Kafka `seis.triggers` / `seis.candidates` / `seis.predictions`, bu run_id'ye süzülmüş):
  M7.1'in ilk trigger'ı CI.CLC 03:19:53; aday `c3d445abdedc3fe0` 3. istasyonda PRELIMINARY, 4.'de CONFIRMED,
  UC4 M̂ 4,70 → ALARM; adayın penceresi kapanınca PENDING_VALIDATION, 25 istasyon. Ardından artçı adayları, ikisi
  DISCARDED (birinde M̂ 5,47 alarmı — yanlış alarm örneği).
- `hive.txt`: aynı run'ın Avro tabloları (ilk 15 TRIGGER_ON, aday durum geçişleri, en yüksek beş M̂ ve uçtan uca
  gecikmesi — `--speed 4`'te 284–669 ms; gecikme ölçümleri yalnız `--speed 1`'de anlamlıdır).
- 6 dakikalık pencerede katalog eşleşmesi yok: adaylar PENDING_VALIDATION'da kalır (katalog sürümleri dakikalar sonra
  yayınlanır; spec'e göre eşleşme ancak katalog yayınıyla olur).
- Görüntüler: `docs/report/img/demo_stream.png`, `docs/report/img/demo_hive.png`; `console.log` tam çıktı.
