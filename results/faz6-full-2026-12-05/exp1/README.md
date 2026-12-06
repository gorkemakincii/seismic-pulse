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

<!-- SCORER -->
