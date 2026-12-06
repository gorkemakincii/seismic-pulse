# Faz 1 — ortak altyapı, Dev tier denemesi (2026-12-04)

Bitti kriteri (ROADMAP Faz 1): boş bir job live ve bounded koşup experiment_runs'a yazıyor, scorer hata vermeden okuyor. **Karşılandı.**

Kod: commit `f87540f` (experiment_runs.code_commit). Girdi: topic'te spike'ın `--jitter 5` verisi (Dev tier, 03:00–03:20).

```bash
export REPLAY_LOG=<producer'ın replay_log.jsonl'i>
infra/run-job.sh bounded dev-f1-bounded-1 --start 2019-07-06T03:05:00Z --end 2019-07-06T03:15:00Z   # attached, 3,5 s
infra/run-job.sh live dev-f1-live-1                                                                 # detached
infra/run-job.sh bounded dev-f1-bounded-1    # → "run_id zaten kullanılmış" (beklenen)
scripts/hive.sh -f infra/hive/contract.hql && scripts/hive.sh -f infra/hive/repair.hql
scripts/score.sh dev-f1-bounded-1 --uc 1,2,3,4 --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z
```

| Kontrol | Sonuç |
|---|---|
| experiment_runs satırı (Hive) | İki koşu da: track, run_kind, code_commit, rule_version, replay_speed 60, replay_offset_ms, L, start/end_time, source_offsets (bounded'da `--start` 03:05'e göre başlangıç offset'leri). `hive_experiment_runs.txt` |
| run_id benzersizliği | Aynı run_id ile ikinci koşu başlamadı. |
| Scorer | `dev-f1-*/scorer.json`: UC1–UC4 hatasız (tablolar boş, çünkü UC'ler henüz yok). |
| Sözleşme sink'leri | `ContractSinkTest`: dört Avro tablosu live (Avro) ve bounded (Parquet + TIMESTAMP ikizleri) yazılıyor, scorer ikisini de okuyor (MiniCluster çıktısı üzerinde kontrol edildi). |
| Hive DDL | `infra/hive/contract.hql`: 4 live Avro tablosu, 4 `*_bounded` Parquet ikizi, `region_profiles_pq`, `experiment_runs` (+ `ucs`, `rules_sha256`, `args`). |

Ortam sorunu (çözüldü, `infra/recover.sh`): Docker daemon yeniden başlayınca namenode yeniden formatlandı, datanode
"Incompatible clusterIDs" ile kayıt olamadı; ilk bounded deneme checkpoint yazamayıp RESTARTING döngüsüne girdi.
HiveServer2 de eski PID dosyası yüzünden açılmadı.
