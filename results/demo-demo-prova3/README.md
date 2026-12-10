# Demo provası 3, Docker yeniden başlatıldıktan sonra (10 Ara 2026)

```bash
bash infra/recover.sh                        # namenode açılışta kendini yeniden formatlamıştı (aşağıda)
cd flink-job && mvn -q -o package            # jar 5 Ara'dandı, bölünmüş UC2'yi içermiyordu
bash scripts/demo.sh demo-prova3             # 2019-07-06 03:17–03:23 (M7.1 03:19:53), 40 istasyon, --speed 4
```

Kod: `main` @ `51383f9b2c9f` (temiz çalışma ağacı; `experiment_runs.txt`'teki `code_commit` aynı), Windows 11 + Docker
Desktop. Önceki prova `../demo-demo-uc2split-2/` (7 Ara, Linux VM).

- **Docker yeniden başlatma:** konteynerler `docker start` ile açıldığında kursun namenode'u `-format -force` ile yeni
  bir clusterID aldı; datanode "Incompatible clusterIDs" ile kapandı, HiveServer2 eski PID dosyası yüzünden açılmadı
  (`infra/recover.sh` başlığındaki durum). HDFS'in volume'u olmadığı için eski koşu çıktıları HDFS'ten silindi; hepsi
  yerel `export/` ve `results/` altında. Kafka topic'leri (volume'lu) korundu. `infra/recover.sh` sonrası küme sağlıklı.
- `stream.txt` (Kafka'dan canlı akış): uc2split-2 ile aynı 74 satır (sıralanınca birebir). M7.1 adayı
  `c3d445abdedc3fe0` PRELIMINARY → CONFIRMED → PENDING_VALIDATION (25 istasyon), UC4 M̂ 4,70 ALARM; beş alarm aynı.
- `hive.txt`: aday ve UC4 sorguları aynı satırlar; trigger tablosunda yalnız aynı saniyedeki satırların sırası ve
  `LIMIT 15` sınırındaki son satır değişiyor (DTP ↔ WOR, ikisi de 03:20:03). Uçtan uca gecikme 350–653 ms
  (uc2split-2: 210–602 ms; `--speed 4`, ölçüm değil).
- `experiment_runs.txt`: koşunun satırı (Hive), `end_time` `scripts/stop-live.sh`'ten.
- `submit.log`, `producer.log`: job gönderimi ve producer çıktısı.
