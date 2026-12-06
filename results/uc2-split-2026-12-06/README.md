# UC2 ikiye bölündü: kararlar aynı (6 Ara 2026)

**Değişiklik:** UC2 tek operatörken watermark'ı trigger ve katalog girdilerinin minimumuydu; katalog spec §3.2'deki gibi
dalga formuyla adımlı basıldığında (olay dakikası başına bir heartbeat) PRELIMINARY ve dolayısıyla her UC4 alarmı bir
sonraki katalog heartbeat'ini bekleyecekti (rapor §5.4 / §10'daki sınır, Doğrulama 3 M2). Artık:

- `uc2/Uc2Associator` (Uc2Engine ASSOCIATE rolü): yalnız trigger'lar; PRELIMINARY, CONFIRMED, DISCARDED,
  PENDING_VALIDATION satırları; PRELIMINARY'yi UC4'e verir. Watermark yalnız dalga formu kaynağından.
- `uc2/Uc2Operator` (MATCH rolü): kapanan (≥ 4 istasyon) adaylar + katalog; MATCHED, UNMATCHED, REVISED ve UC4
  etiketleri. Watermark iki girdinin minimumu (eşleştirme katalogu beklemek zorunda).
- Karar mantığı aynı motor (`Uc2Engine`); ajanda payı (`--agenda-slack-ms`, kanonik 0) iki operatörde aynı.

**Kanıt 1 — birim testi** `Uc2SplitTest`: 20 rastgele senaryo × pay 10 s ve 0 (trigger kümeleri, yayınlar, konum/zaman/
büyüklük revizyonları, geç katalog), adım adım watermark: bölünmüş hâl tek motorla aynı satırları, PRELIMINARY'leri ve
etiketleri verir; PRELIMINARY, DISCARDED, MATCHED, UNMATCHED, REVISED ve etiket revizyonu kapsanır.

**Kanıt 2 — gerçek veri:** Dev tier günü (2019-07-06, 5 istasyon, kanonik katalog), aynı girdi, iki bounded koşu:
`eq-old-1` (bölünmeden önceki kod, `bc62f5f`) ve `eq-new-1` (bu değişiklik). `py/compare_runs.py` (wall-clock alanları hariç, sıralı satır listeleri;
`compare_eq-old-1_eq-new-1.json`): 8 tablonun hepsi satır satır aynı.

| Tablo | eq-old-1 | eq-new-1 | fark (yalnız eski / yalnız yeni) |
|---|---|---|---|
| triggers_avro | 11 454 | 11 454 | 0 / 0 |
| station_health_avro | 7 200 | 7 200 | 0 / 0 |
| late_chunks_avro | 0 | 0 | 0 / 0 |
| candidates_avro | 3 706 | 3 706 | 0 / 0 |
| uc4_features_avro | 1 021 | 1 021 | 0 / 0 |
| predictions_avro | 1 021 | 1 021 | 0 / 0 |
| labels_avro | 1 557 | 1 557 | 0 / 0 |
| evaluation_avro | 1 557 | 1 557 | 0 / 0 |

Tekrar (`eq-old-2` / `eq-new-2`, aynı komutlar, `compare_eq-old-2_eq-new-2.json`): yine 8 tablonun hepsi aynı. Bu iki
koşunun experiment_runs satırları tam olarak `../provenance-2026-12-06/experiment_runs_extra.txt`'te (eq-*-1'in tam
satırları Docker yeniden başlatılınca HDFS'le birlikte gitti; yalnız `experiment_runs.txt`'teki kolonlar kayıtlı).

Yani Faz 6'nın önceden yazılmış katalogla koşulmuş bütün sonuçları bu kodla da aynıdır; yalnız katalog adımlıyken
alarmın zamanı değişir (bkz. `results/latency-instep-2026-12-06/`).

```bash
# eski jar: git worktree add <dizin> bc62f5f && (cd <dizin>/flink-job && mvn -DskipTests package), jar'ı flink-job/target'a
infra/run-job.sh bounded eq-old-1 --uc 1,2,4 --lateness-ms 1000 --model-versions eew_magnitude=v1 --code-commit bc62f5f0-upstream
(cd flink-job && mvn -DskipTests package)
infra/run-job.sh bounded eq-new-1 --uc 1,2,4 --lateness-ms 1000 --model-versions eew_magnitude=v1
scripts/export.sh bounded:triggers_avro bounded:station_health_avro bounded:late_chunks_avro bounded:candidates_avro \
  bounded:uc4_features_avro bounded:predictions_avro bounded:labels_avro bounded:evaluation_avro bounded:experiment_runs
python py/compare_runs.py export/seismic bounded eq-old-1 eq-new-1 \
  triggers_avro,station_health_avro,late_chunks_avro,candidates_avro,uc4_features_avro,predictions_avro,labels_avro,evaluation_avro
```
`eq-new-1`'in experiment_runs satırındaki `code_commit` `-dirty`: koşu bu commit'in kodu henüz commit'lenmeden yapıldı
(`experiment_runs.txt`).
