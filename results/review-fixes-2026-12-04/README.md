# İnceleme bulgularının düzeltilmesi — doğrulama koşuları (2026-12-04)

Faz 0–3 kodu bağımsız bir inceleme ajanına değerlendirtildi (kritik bulgu yok; 2 önemli, 4 küçük bulgu, 4 spec
yorumu). Düzeltmeler commit `5109892`'de; bu klasör Dev tier (5 istasyon, 2019-07-06) doğrulama koşularını tutar.
Katalog feed'i 2019-06-04 → 2020-01-15. Her çift: live önce, sonra bounded; `py/reconcile.py` ile karşılaştırma.

| Koşu (live/bounded) | Girdi | L | UC1 P / R | UC2 matched rate | Resmi eşleşmeyle uyum (live / bounded) | Reconciliation |
|---|---|---|---|---|---|---|
| `dev-fix-j0-*` | jitter 0 | 1 s | 0,401 / 0,384 | 0,902 | 0,977 / **0,997** (önce 0,948 / 0,966) | IDENTICAL, candidates_final 1021/1021 |
| `dev-fix-j5-*` | jitter 5 s | 1 s | 2 trigger | 0 aday | — | IDENTICAL; too-late 142 550 chunk (her iki koşuda aynı küme) |
| `dev-fix-j5L5-*` | jitter 5 s | 5 s | 0,401 / 0,384 | 0,902 | 0,978 / 0,997 | IDENTICAL, candidates_final 1021/1021 |

UC2 geç girdi uyarısı (TaskManager logu, "watermark − pay geçtikten sonra"): üç çiftte de 0.

## Bulgu → düzeltme → sonuç

1. **Birden çok REVISED satırı → scorer yanlış son durumu seçiyor** (önemli). Daha önce eşleşmiş bir adayın REVISED satırı
   artık 600 s beklenip o andaki eşle tek satır yazılıyor (`uc2.revision_debounce_s`); eş eskisine dönerse satır yok.
   REVISED'lı 210 adaydan 4'ünde hâlâ 2 satır var (600 s'den uzak iki ayrı değişiklik); scorer bunların 2'sinde eski
   satırı seçiyor, son satırımız resmi eşleşmeyle aynı. **Raporda açıklanacak, hocaya sorulacak**: scorer aynı rütbedeki
   satırlar arasında zamana bakmıyor (eşitlikte dosya sırası). Gerçek son kararlarımız `candidates_final` ile ölçülüyor.
2. **Jitter > L iken UC1'in geç yaydığı trigger'lar UC2 watermark'ının gerisinde** (önemli). UC2 ajandası watermark'ın
   `uc2.agenda_slack_s` = 10 s gerisine kadar işleniyor; geç girdiler sayılıp uyarı logu + operatör metriği oluyor.
   jitter 5 s / L 1 s'de UC1 neredeyse hiç trigger üretmediği için (aşağıya bakın) UC2 asıl jitter 5 s / L 5 s'de
   sınandı: live = bounded, geç girdi 0.
3. **reconcile.py, live'da hiç olmayan kanalı "kuyruk" sayıyordu** (küçük). Artık ayrı sınıf
   (`only_bounded_missing_channel`, IDENTICAL'ı bozar); ayrıca `candidates_final` kontrolü.
4. **`--start/--end` pencereyi bir chunk kaydırıyordu** (küçük). Offset'ler max_chunk + 10 s payla çözülüyor, chunk'lar
   job içinde `start_event_ms ∈ [start, end)` ile süzülüyor.
5. **Yarıda kalan bounded koşunun run_id'si tekrar kullanılabiliyordu** (küçük). experiment_runs satırı job'dan önce
   yazılıyor, bounded bitişte güncelliyor; `--resume` ile checkpoint'ten devam; checkpoint'ler iptalde saklanıyor (deney 4).
6. **Kaynak watermark'ı geç/tekrar chunk bitişlerini sayıyor, UC1 saati saymıyor** (küçük, kurs chunker'ı üretmez).
   `HeartbeatWatermarks`'ta belgelendi; UC2 payı bu durumu da karşılıyor.

Spec yorumları: chunk'sız dakikalar artık health satırı alıyor (boşluk dakikalara bölünüyor; sonradan anlaşılan boşluk
aynı dakikaya ek satır); too-late chunk'lar `late_chunks_avro` tablosunda (Hive'da iki koşuda 142 550 satır); eşini
kaybeden aday REVISED (eş yok) kalır, UNMATCHED olmaz (spec'te karşılığı yok, raporda açıklanacak).

## Gözlem: jitter 5 s / L 1 s UC1'i neredeyse susturuyor

Referans kurala göre bir chunk, kanalında daha sonraki bir chunk bırakıldıktan sonra gelirse geç sayılır ve boşluk olur;
> 1 s boşluk STA/LTA'yı sıfırlar ve 30 s ısınma başlar. jitter 5 s / L 1 s'de chunk'ların %33'ü geç (142 550 / 432 000),
toplam boşluk 193 456 s: ısınma hiç tamamlanmadığından günde 2 trigger. Kurs chunker'ının saniyede iki chunk üretmesi
(199 + 1 örnek) geç kalma olasılığını artırıyor (kursun 2 s'lik fixture'ında aynı vaka %14). Deney 2'nin ana bulgusu
olacak: L, beklenen jitter'den küçükse veri kaybı tespiti tamamen bozar.
