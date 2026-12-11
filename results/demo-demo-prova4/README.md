# Demo provası 4, PR #8 koduyla (11 Ara 2026)

```bash
cd flink-job && mvn -q -o package            # main @ f5ad770 (UC2 RETRACTED etiketleri); 74 test, 4 atlandı
bash infra/recover.sh                        # Docker yeniden açılınca namenode yine kendini formatlamıştı
bash scripts/demo.sh demo-prova4             # 2019-07-06 03:17–03:23 (M7.1 03:19:53), 40 istasyon, --speed 4
```

Kod: `main` @ `f5ad77093a13` (temiz çalışma ağacı; `experiment_runs.txt`'teki `code_commit` aynı; teslim zip'inin
`COMMIT`'i de bu), Windows 11 + Docker Desktop. `recover.sh` Hive tablolarını güncel `infra/hive/contract.hql`'den kurduğu
için `evaluation_avro.label_status` kolonu baştan var (`migrate_label_status.hql` gerekmedi).

- `stream.txt` (Kafka'dan canlı akış): `demo-prova3` (branch `demo-prova3`) ve `../demo-demo-uc2split-2/` ile aynı 74
  satır (sıralanınca birebir). M7.1 adayı `c3d445abdedc3fe0` PRELIMINARY → CONFIRMED → PENDING_VALIDATION (25 istasyon),
  UC4 M̂ 4,70 ALARM; beş alarm aynı. Altı dakikalık pencerede katalog revizyonu olmadığı için geri çekme devreye girmiyor;
  çıktının değişmemesi beklenen sonuç.
- `hive.txt`: aday ve UC4 sorguları prova3 ile aynı satırlar; trigger tablosunda aynı 15 satır, yalnız aynı saniyedeki
  satırların sırası farklı. Uçtan uca gecikme 293–541 ms (`--speed 4`, ölçüm değil).
- `experiment_runs.txt`: koşunun satırı (Hive), `end_time` `scripts/stop-live.sh`'ten.
- `submit.log`, `producer.log`: job gönderimi ve producer çıktısı.
