# Deney 1 — reconciliation (Kappa), 14 gün tam tier

Spec §5.1: 14 gün live, sonra bounded, kanonik girdi (jitter yok, aynı yapılandırma ve başlangıç durumu); mantıksal son
durum deterministik anahtarlarla karşılaştırılır (duvar saati alanları ve dosya sırası yok sayılır), her fark sınıflanır.

| run_id | mod | girdi | kod | süre |
|---|---|---|---|---|
| f6-live14b-v1 | live (`--speed max`), UC1–UC4, forecast_m3_7d v1 + eew_magnitude v1, rules v1 | kanonik `seis.waveform.chunks` 2019-07-04 → 07-18 (40 istasyon, 59 301 449 mesaj; `producer_14d_b.log`) + `seis.catalog.feed` | `f1cc45d` | producer ~96 dk; lag 0'dan 120 s sonra savepoint'le durduruldu (`chain.log`) |
| f6-bounded14-p2 | bounded, aynı argümanlar, parallelism 2 | aynı topic'ler, `--start 2019-07-04 --end 2019-07-18` | `8ebf376` | 217 s |

`f1cc45d` ile `8ebf376` arasında `flink-job/src/main`, `rules/` ve `models/` değişmedi (`git diff --stat` boş); ara
commit'ler yalnız script ve belgeler. p1 ve p4 koşuları p2 ile birebir aynı (`hive_parallelism_equal.txt`, deney 5).

```bash
bash scripts/hive.sh --hivevar live=f6-live14b-v1 --hivevar bounded=f6-bounded14-p2 -f infra/hive/exp1_reconcile.hql
```

Python `reconcile.py` 14 günlük export'u belleğe aldığı için (makinede yer yok) karşılaştırma Hive'da yapıldı:
`infra/hive/exp1_reconcile.hql` (`hive_exp1_reconcile.txt`, `hive_exp1_reconcile.png`). Ufuk = live'ın o tabloda
ulaştığı en büyük olay zamanı.

## Sonuç: ufka kadar her şey aynı, fark yalnız kesinleşmemiş kuyruk

| Tablo (anahtar) | live | bounded | aynı | değer farkı | yalnız live | yalnız bounded (hepsi ufuktan sonra) |
|---|---|---|---|---|---|---|
| triggers (seed_id, kind, trigger_event_ms → peak_ratio) | 841 176 | 841 176 | 841 176 | 0 | 0 | 0 |
| station_health (satır: seed, dakika, 5 sayaç) | 799 651 | 799 731 | 799 651 | 0 | 0 | 80 |
| aday durum satırları (candidate_id, state, state_event_ms → eş, sürüm, istasyonlar) | 180 821 | 182 908 | 180 821 | 0 | 0 | 2 087 |
| son aday durumları ve eşleşmeler (ufka kadar) | 50 575 | 50 575 | 50 575 | 0 | 0 | 0 |
| — bunların eşleşmeleri (MATCHED/REVISED + katalog olayı) | 14 846 | 14 846 | | | | |
| UC4 özellikleri (candidate_id → durum, Pd, τc, uzaklık) | 50 575 | 50 575 | 50 575 | 0 | 0 | 0 |
| slot özellikleri, region_profiles (hücre, slot → 8 özellik, warm-up) | 126 000 | 126 000 | 126 000 | 0 | 0 | 0 |
| forecast'lar, forecast_m3_7d (hücre, slot → p, base rate) | 126 000 | 126 000 | 126 000 | 0 | 0 | 0 |
| UC4 tahminleri, eew_magnitude (aday → M̂, alarm) | 50 561 | 50 561 | 50 561 | 0 | 0 | 0 |
| UC3 etiketleri (hücre, slot, sürüm) | 118 160 | 118 160 | 118 160 | 0 | 0 | 0 |
| UC4 etiketleri (aday, sürüm) | 31 097 | 31 969 | 31 097 | 0 | 0 | 872 |

**Farkların sınıflaması** (hepsi tek sınıf: *kesinleşmemiş kuyruk*, live'ın ufkundan sonra):

- station_health 80 satır = 40 istasyon × son 2 dakika: live durdurulduğunda partition saati bu dakikaların kapanış
  süresine (dakika sonu + L + 2 s + 60 s) ulaşmamıştı; bounded girdinin sonunda bütün açık dakikaları yazar.
- aday durumları 2 087 satır: 2 034 UNMATCHED (ilk trigger'dan 24 saat sonra verilen karar; son 24 saatin adayları için
  live'ın olay saati o noktaya hiç gelmedi), 42 MATCHED ve 11 REVISED (ufuktan sonra yayınlanan katalog sürümleri).
- UC4 etiketleri 872: aynı ufuk sonrası eşleşme ve UNMATCHED kararlarının etiketleri.
- Hiçbir tabloda "yalnız live", "değer farkı" ya da ufuktan önce "yalnız bounded" yok: açıklanamayan fark 0.

**station_health'in çok satırlı dakikaları.** 229 (istasyon, dakika) anahtarı iki satırla yazılır (live 799 651 satır /
799 422 anahtar; bounded 799 731 / 799 502 — fark ikisinde de 229). Tasarım gereği: bir dakikanın satırı yazıldıktan
sonra öğrenilen boşluk (uzun bir kesintinin sonunda gelen chunk) aynı dakikaya ek bir satır olarak gelir; satırlar
toplanabilir artışlardır (`HealthGapTest`, scorer toplar). Bu yüzden karşılaştırma anahtar değil satır düzeyindedir
(anahtar düzeyinde çapraz birleşim her iki satırlı anahtarı 2 × 2 eşleştirip sahte "fark" sayar; ilk sorgu sürümü
bunu 458 fark olarak gösterdi). Satırların çoklu kümesi iki koşuda aynı.

## Kursun scorer'ı (14 gün, iki koşu)

```bash
python py/export_subset.py export/seismic export_runs/exp1v1 f6-live14b-v1 f6-bounded14-p2   # yalnız bu iki koşu
python py/score_fast.py --export export_runs/exp1v1 --run-id f6-live14b-v1  --uc 2,3,4 > scorer_f6-live14b-v1_uc234.json
python py/score_fast.py --export export_runs/exp1v1 --run-id f6-bounded14-p2 --uc 1,2,3,4 > scorer_f6-bounded14-p2.json
# UC1 live: kursun scorer.py'si aynen (scorer_f6-live14b-v1_uc1.json, 470 s)
```

`py/score_fast.py` kursun scorer'ını içe aktarır ve yalnız UC2'nin resmi eşleştirmesini indeksli (ikili arama) eşdeğeriyle
değiştirir: orijinali her aday için 20 yıllık katalogu baştan tarar (14 günün ~50 k adayında saatler sürdü ve bellek
sınırında öldürüldü). Öz-test (`score_fast_selftest.txt`): üç ardışık aday bloğunda orijinal ve indeksli eşleşmeler aynı.

| metrik | f6-live14b-v1 | f6-bounded14-p2 |
|---|---|---|
| UC1 trigger (ON) / pick / eşleşen | 420 616 / 216 563 / 102 575 | aynı |
| UC1 precision / recall | **0,244 / 0,474** | aynı |
| UC1 trigger − pick medyan / p95 | 120 / 1 470 ms | aynı |
| station_health satır / tekrar / too-late / boşluk s | 799 651 / 14 / 0 / 587 738,81 | 799 731 / 14 / 0 / 587 738,81 |
| UC2 aday / DISCARDED payı | 50 575 / 0,209 | aynı |
| UC2 matched rate / yanlış aday/gün | **0,372 / 1 793** | aynı |
| UC2 katalog recall (M ≥ 2,5, ≤ 100 km) | 0,815 | aynı |
| UC2 grup eşleşmesi resmiyle aynı | 0,9959 | 0,9985 |
| UC2 time-to-match medyan / p95 | 359,8 / 583,3 s | 360,3 / 584,3 s |
| UC3 v1 2019: n / Brier / taban / skill | 101 360 / 0,01943 / 0,02904 / **0,331** | aynı |
| UC4 v1: tahmin / MAE | 50 561 / **0,941** | aynı |
| UC4 hit / miss / yanlış alarm (M ≥ 4, ≤ 100 km) | 29 / 78 / 155 | aynı |

- **Farklar yalnız kuyrukta:** station_health'in +80 satırı (yukarıda), grup eşleşmesi uyumu ve time-to-match (live
  durdurulduğunda 27 + 14 aday henüz MATCHED olmamış, 9 REVISED yazılmamıştı; `hive_exp1_extra.txt`: ufuksuz son durum
  2 062 adayda farklı — 2 012 PENDING_VALIDATION → UNMATCHED, 27 PENDING_VALIDATION → MATCHED, 14 UNMATCHED → MATCHED,
  8 MATCHED → REVISED, 1 UNMATCHED → REVISED; hepsi live ufkundan sonra). Scorer'ın gecikme alanları `--speed max`'te
  anlamsızdır (bounded'da duvar saati alanları da anlamsız) ve tabloya alınmadı.
- **Tekrar yok:** her tabloda satır sayısı = farklı anahtar sayısı (trigger 841 176, aday durum satırı 180 821 /
  182 908, tahmin 50 561 + 126 000 — iki koşuda; `hive_exp1_extra.txt`).
- **Tam tier Dev tier'den kötü:** matched rate 0,37 (Dev günü 0,90) ve günde ~1 800 yanlış aday. 40 istasyonda trigger
  hassasiyeti 0,24 iken (günde ~30 000 ON) referans ilişkilendirme (ilk istasyondan 15 s, 150 km) katalogda eşi olmayan, en az
  4 istasyonlu çok sayıda aday kurar (3 istasyonda kalanlar DISCARDED, orana girmez): M6.4'ten önceki sakin saatlerde saatte
  16,9, 14 günde 74,7, yani çoğu artçı dizisinden (`results/review-2026-12-27/uc2_counts.txt`). UC4'ün MAE'si 14 günde 0,94 (2018 eğitim
  pencerelerinde 0,25): adayların çoğu küçük olaylarla ya da hiçbir olayla eşleşmez, model küçük olaylarda yukarı
  sapar (Dev tier: M < 3 için +0,54).
- **Girdi:** kanonik topic'in ilk producer denemesi (`producer_14d.log`) heap eşitliği hatasıyla çöktü (`0dd4686`);
  topic'te yalnız ikinci denemenin mesajları var: 12 partition'ın offset toplamı 59 301 449 = `producer_14d_b.log`'un
  `messages`'ı (`canonical_topic_offsets.txt`). Scorer'ın 14 tekrarı (aynı seed + başlangıç) hep CI.CLC'de,
  2019-07-15 20:07–20:08 (11 + 3); live ve bounded'da aynı → girdide iki kez gelen chunk'lar, job onları atıp sayıyor.

