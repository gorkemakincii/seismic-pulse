# UC4 `--speed 1` gecikme pencereleri (spec §4 UC4 "Timing", §5 latency budget)

Tam tier (40 istasyon), saat 1 (`--speed 1`), jitter 0, eew_magnitude v1, parallelism 1, checkpoint 30 s.
Her pencere ayrı topic'te (`py/produce_to.py`, kursun producer'ı aynen); live job'lar savepoint ile durduruldu.

| run_id | Pencere (olay zamanı) | Topic | L |
|---|---|---|---|
| f6-lat-m64-L1000 | 2019-07-04 17:00–18:00 (M6.4 17:33:49) | seis.lat.m64.chunks | 1 s |
| f6-lat-m64-L5000 | aynı | aynı | 5 s |
| f6-lat-m71-L1000 | 2019-07-06 02:45–03:45 (M7.1 03:19:53) | seis.lat.m71.chunks | 1 s |
| f6-lat-m71-L5000 | aynı | aynı | 5 s |

Skorlar kursun scorer'ı, pencereyle sınırlı:
`python course-assets-v1/course-assets-v1/scorer/scorer.py --export export/seismic --run-id RUN --uc 1,2,4 --start S --end E`
→ `RUN/scorer.json`. (Varsayılan 14 günlük pencere "misses"i 14 günün bütün M ≥ 4 olaylarıyla şişirir; pencere verildi.)

## Kursun scorer'ı

| run_id | UC1 P / R | UC2 aday / eşleşen / recall M2.5 | UC4 tahmin | MAE | hit / miss / FA | scoring ms p50 / p95 | uçtan uca ms p50 / p95 |
|---|---|---|---|---|---|---|---|
| f6-lat-m64-L1000 | 0,319 / 0,369 | 107 / 0,52 / 0,54 | 107 | 0,73 | 1 / 4 / 12 | 97 / 116 | 1 163 / 2 165 |
| f6-lat-m64-L5000 | 0,319 / 0,369 | 107 / 0,52 / 0,54 | 107 | 0,73 | 1 / 4 / 12 | 94 / 122 | 5 173 / 6 126 |
| f6-lat-m71-L1000 | 0,228 / 0,330 | 179 / 0,67 / 0,61 | 179 | 0,64 | 14 / 26 / 47 | 102 / 122 | 1 162 / 2 137 |
| f6-lat-m71-L5000 | 0,228 / 0,330 | 178 / 0,67 / 0,61 | 177 | 0,64 | 14 / 26 / 47 | 100 / 119 | 5 159 / 6 143 |

- **L yalnız gecikmeyi değiştirir, kararları değil** (jitter 0): uçtan uca gecikme L + (0–1 s heartbeat) + ~0,1 s.
  M7.1'de L 1 s ile 5 s arasındaki tek fark pencerenin son 3 s'sidir: L 1 koşusunda 03:44:54–03:44:57 arası 9 trigger
  (8 OFF + 1 ON) var, L 5'te yok — live job durdurulduğunda 5 s'lik sıralama tamponu henüz bırakılmamıştı. Daha önceki
  hiçbir trigger farklı değil. Aday (179 / 178) ve tahmin (179 / 177) farkları da aynı kuyruktan
  (`hive_L1_vs_L5.txt`, `infra/hive/lat_L1_vs_L5.hql`): yalnız L 1'de olan 3 aday satırı (03:44:53, iki aday
  PRELIMINARY/CONFIRMED) ve bu iki adayın tahminleri (03:44:51, alarm yok); L 5'te olup L 1'de olmayan satır yok.
- Bütçenin kaynağı: `py/latency_budget.py` (3. istasyonun trigger'ı `uc4_features_avro.trigger_ms`'ten).
- **Kafka = HDFS:** `kafka_seis_predictions_f6lat.txt` (seis.predictions'ın bu dört run'a ait 570 kaydı) = 107 + 107 + 179 + 177
  HDFS satırı; 148 alarm = 13 + 13 + 61 + 61. M7.1 penceresinin 61 alarmından 14'ü M ≥ 4 isabet, 47'si M < 4 artçılar
  (yanlış alarm, aşağıda).

## Şehir başına uyarı süresi (lead time, s; S dalgası 3,5 km/s, scorer)

| Olay | run | Ridgecrest | Trona | Barstow | Bakersfield | Lancaster | San Bernardino | Los Angeles | Las Vegas |
|---|---|---|---|---|---|---|---|---|---|
| M6.4 | L1 | −7,25 | −8,24 | 15,68 | 27,54 | 23,49 | 38,00 | 42,90 | 49,53 |
| M6.4 | L5 | −11,36 | −12,35 | 11,57 | 23,43 | 19,38 | 33,89 | 38,79 | 45,42 |
| M7.1 | L1 | −2,66 | −1,92 | 23,49 | 30,67 | 29,19 | 45,26 | 48,95 | 56,34 |
| M7.1 | L5 | −6,65 | −5,91 | 19,50 | 26,68 | 25,20 | 41,27 | 44,96 | 52,35 |

**Kör bölge:** Ridgecrest ve Trona (merkez üssüne 13,5–20,4 km) her iki olayda da S dalgası alarmdan önce gelir (negatif).
Alarm origin'den 8–13 s sonra (L 1) yayınlandığından kör bölgenin yarıçapı ≈ 3,5 km/s × (alarm − origin) ≈ 30–45 km
(derinlik dahil). L 5 her şehirde uyarıyı 4,0–4,1 s kısaltır (M6.4 4,11 s, M7.1 3,99 s; bütçe 13,12 → 17,23 ve 8,19 → 12,18 s).

## Gecikme bütçesi (`py/latency_budget.py`, `budget.json`)

M ≥ 6 olayın alarmı, olay zamanı ekseninde (duvar saati − replay_offset_ms; hız 1):

| Kalem (s) | M6.4 L1 | M6.4 L5 | M7.1 L1 | M7.1 L5 |
|---|---|---|---|---|
| fizik: origin → ilk trigger (P'nin ilk istasyona varışı + STA/LTA) | 6,70 | 6,70 | 1,04 | 1,04 |
| yürüme: ilk trigger → 3. istasyonun trigger'ı (P'nin 3. istasyona varışı) | 0,41 | 0,41 | 2,45 | 2,45 |
| 3 s P penceresi | 3,00 | 3,00 | 3,00 | 3,00 |
| chunk: pencere sonu → onu kapatan chunk'ın kaynağa varışı (≤ 2 s chunk + producer/Kafka) | 0,92 | 0,92 | 0,50 | 0,50 |
| bekleme: varış → özellik hazır (sıralama tamponu L + heartbeat watermark'ı + UC2 ajandası, pay 0) | 2,02 | 6,11 | 1,10 | 5,11 |
| skor: hazır → yayın (model + ML platform) | 0,08 | 0,09 | 0,10 | 0,09 |
| **toplam: origin → alarm** | **13,12** | **17,23** | **8,19** | **12,18** |
| tahmin (M̂) | 4,32 | 4,32 | 4,72 | 4,72 |

- Bizim kontrolümüzdeki kalemler (bekleme + skor) L 1 ile ~1,2–2,1 s; geri kalanı fizik (origin → ilk trigger, P'nin 3. istasyona
  yürümesi), spec'in sabit 3 s penceresi ve chunk'ın bitmesini bekleme (0,5–0,9 s; üst sınır 2 s). Bekleme ≈ L + heartbeat taneciği (0–1 s): heartbeat'ler 1 s'de bir gelir.
- UC2 ajanda payı kanonik girdide 0 (results/fixes-2026-12-05, A1); eski 10 s pay her alarma ~10 s eklerdi.
- Uçtan uca ölçüm kaynağın deserializer'ından başlar (Kafka'da ve fetch kuyruğunda geçen süre dahil değil — alt sınır;
  docs/report_notes.md). Buradaki "chunk" kalemi bunu da içerir: varış anı duvar saatinden replay ofseti çıkarılarak
  olay eksenine taşındı.

## Dürüst sınırlar (UC4 v1)

- **Doyma:** M6.4 → 4,32, M7.1 → 4,72. İlk 3 s P penceresi büyük olayların büyüklüğünü taşımaz (τc/Pd doyması); alarm
  eşiği (4,0) yine de aşılır, büyüklük değil alarm kararı doğru.
- **Yanlış alarmlar** (`py/uc4_alarm_breakdown.py`, scorer'ın kararını aynen tekrarlayıp nedene ayırır;
  `alarm_breakdown_*.json`; toplamlar scorer'la aynı): M7.1 penceresi (f6-lat-m71-L1000) 47 = M 3,18–3,98
  olaylarla eşleşen 23 aday + hiçbir olayla eşleşmeyen 24 aday (16 DISCARDED, 8 PENDING_VALIDATION). M6.4 penceresi
  (f6-lat-m64-L1000) 12 = M 2,44–3,8 olaylarla eşleşen 7 + eşleşmeyen 5 (3 PENDING_VALIDATION, 2 DISCARDED).
  (Önceki sürümdeki "3'ü M 4,0 ama aday DISCARDED" yanlıştı: DISCARDED adaylar resmi eşleştirmeye hiç girmez.) Model yalnız 3 s P penceresinin Pd, τc ve uzaklığını görür; yoğun artçı
  dizisinde kalibrasyonu M 4 civarında yukarı kayıyor (v1'in sınırı; arka plan gürültüsü özelliği yok).
- **M6.4'te "origin → ilk trigger" 6,70 s: 3,13 s P yolu + 3,57 s ilişkilendirme gecikmesi (alarmda ≈ 2,3 s)** (`hive_m64_first_trigger.txt`,
  `infra/hive/m64_first_trigger.hql`). En yakın istasyon CI.CLC'nin TRIGGER_ON'u 17:33:52.128 — analistin P pick'iyle
  aynı milisaniye (origin + 3,13 s); SRT, CCC, TOW2, SLA, LRL, WRC2 1–2,3 s içinde izliyor. Ama bu yedi trigger yeni bir
  aday açmadı: origin'den 9,5 s önce ISA (17:33:39.458), DAW, WBM, POR'un tetiklenmesiyle açılmış `270d0b069fca903f`
  adayının 15 s'lik ilişkilendirme penceresine (ilk istasyonun trigger'ından itibaren, spec'in referans kuralı) düştüler.
  O aday origin'den önce başladığı için M6.4 ile eşleşemez (UC4 M̂ 2,77, alarm yok). Pencere 17:33:54.458'de kapanınca
  sonraki trigger (MPM 17:33:55.698) M6.4 ile eşleşen `e0a687d0fee9a89e` adayını açtı. Bütçedeki "ilk trigger" bu
  adayın ilk trigger'ıdır. Referans ilişkilendirmenin zayıflığı: yoğun öncü/artçı etkinlikte ilgisiz trigger'larla
  açılmış bir aday büyük olayın ilk istasyonlarını yutabilir (daha iyi yöntem: konum tutarlılığı ya da pencerenin her
  yeni trigger'da yeniden değerlendirilmesi). M7.1'de en yakın istasyon 9,5 km (P ≈ 1,6 s), ilk trigger 1,04 s —
  katalog origin'i ve dalga hızı varsayımının belirsizliği içinde (bu saat için pick dosyası yok).

## Sınır: katalog dalga formuyla adımlı değil (Doğrulama 3, M2) — giderildi, 6 Ara

UC2 ajandasını trigger ve katalog watermark'larının minimumunda işler (live ve bounded aynı sırada karar versin diye).
Tüm koşular önceden yazılmış katalog topic'ini okur (`--speed max`, 2000 → 2020-01-15), bu yüzden katalog watermark'ı
çok öndedir ve UC2 yalnız chunk heartbeat'leriyle ilerler. Spec §3.2'deki gibi katalog aynı `--wall-zero` ile adımlı
oynatılsaydı (olay dakikası başına bir heartbeat), PRELIMINARY ve dolayısıyla her UC4 alarmı bir sonraki katalog
heartbeat'ini bekleyecekti: en çok 60 s, ortalama ~30 s. Buradaki gecikme ve lead time değerleri önceden yazılmış katalog
düzeni içindir. Düzeltme (6 Ara, yapıldı ve ölçüldü): UC2 ikiye bölündü — aday yaşam döngüsü yalnız trigger
watermark'ıyla, katalog eşleştirmesi minimumla ilerler (`results/uc2-split-2026-12-06/`). Katalog adımlıyken aynı iki
pencere (`results/latency-instep-2026-12-06/`): bölünmüş UC2 ile kararlar ve gecikmeler buradakilerle aynı; tek
operatörlü eski kodla puanlama gecikmesi p95 25 s, en çok 44 s (ölçüldü).
