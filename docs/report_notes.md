# Rapor notları — dürüst sınırlar ve tasarım gerekçeleri

Raporun "Hard data problems" ve "Honest limits" bölümlerine girecek maddeler. Her madde: ne, neden, etkisi, kanıt.

## Veri

- **Kurs chunker'ı 199 + 1 örneklik chunk üretiyor.** `seismohelpers.miniseed_to_chunks`, 8 ms'lik ızgara kayması yüzünden
  2 s'lik chunk'lar yerine sırayla 199 ve 1 örneklik chunk üretiyor (Dev tier'in 5 istasyonunun hepsinde, mesaj sayısı ~2×:
  Dev günü 432 000 chunk / 5 istasyon). Chunk sonu her yerde `start + n·dt` ile hesaplanır, örnek sayısı varsayılmaz.
  Hocaya sorulacaklar listesinde.
- **UC4 eğitim pencereleri istasyonların bir kısmını kapsıyor.** `training_windows/index.csv`'de bir olayın pencereleri,
  `stations_by_year.csv`'ye göre o yıl çalışan istasyonların medyan %62'si (en az %5) — büyük olasılıkla yalnız P pick'i olan
  istasyonlar. Spec "all stations available that year" diyor; kursun verdiği pencerelerin tamamı kullanıldı, eksik pencere
  üretilmedi. Etki: eğitimde PRELIMINARY'nin ilk 3 istasyonu, live'da tetiklenebilecek bazı istasyonları görmeyebilir.
  Kanıt: index.csv'de o yıl mevcut olmayan istasyona ait satır 0; durumlar ok 7962, no_file 115, unreadable 10, gap 5.
- **Dışlanan olaylar.** `uc4_train.py` raporu dışlanan olayları büyüklük × neden olarak verir; istasyon boyutunda yalnız
  P pick uyuşmazlığı istasyon başına sayılır (INCOMPLETE ve aday oluşmaması olay düzeyindedir).

## UC2

- **Yerel yeniden eşleştirme (±60 s).** Her değişiklikte değişen noktanın ±60 s çevresi ve mevcut eşleri yeniden
  eşleştirilir; global greedy'nin geçişli zincirleri (bir yeniden eşleşmenin 60 s dışındaki bir eşi zincirleme
  değiştirmesi) yakalanmaz. Spec'in ±60 s kuralıyla tutarlı; çok uç durumlarda scorer'ın global greedy sonucundan
  sapabilir. Dev tier'de son durumlar scorer'la tutarlı.
- **REVISED satırları 600 s toplanır.** Scorer aynı rütbedeki satırlar (iki REVISED) arasında zamana bakmadığı için
  birden çok REVISED satırı yanlış son durumu seçtirebilir; `revision_debounce_s` etkiyi 2/651 eşleşmeye indirdi.
- **REVISED → eşleşmesiz kalan adayın UC4 etiketi geri çekilmez.** Etiket sürümü yalnız yeni bir eşle güncellenir;
  eşi tamamen kaybolan adayın son etiketi evaluation'da kalır (az sayıda, raporda sınır).
- **Ajanda payı.** UC2 ajandası watermark'ın `agenda_slack` kadar gerisinde çalışır. Kanonik girdide (jitter 0) pay 0:
  kaynak watermark'ı L + max_chunk_ms geride olduğu için bir trigger'ın zamanı, onu yayan partition'ın önceki
  watermark'ından büyüktür. Bir chunk bitişinden δ (0..jitter) sonra gönderilirse ve δ > L ise (heartbeat ızgarası
  yüzünden en fazla +1 s), UC1 onu kabul edip hemen bırakır ama ilk örneğindeki trigger UC2 watermark'ının gerisinde
  kalabilir: sınır **jitter > L**. `infra/run-job.sh` replay satırındaki jitter L'yi aşıyorsa ve pay verilmemişse
  `--agenda-slack-ms = jitter + 2000` ekler; deney 2 koşuları 10 000 ms verir. Varsayımın diğer koşulları: `--idle-ms`
  kapalı, topic'e tek producer koşusu (gönderim sırası = bitiş sırası), katalog topic'i available_at sırasında.
  Geç girdi sayısı bounded bitişte experiment_runs.args'a yazılır (`result.uc2_late_items`).
  Kanıt: Dev günü bounded, pay 0 ↔ 10 s, 7 tablo birebir aynı (`results/fixes-2026-12-05/`).

## UC3

- **Hücre oranları 2000–2017'den.** `lambda_m3_per_day` (base rate) ve `weekly_avg_m15` (rate_ratio_7d'nin paydası)
  2000–2017 eğitim döneminden hesaplanır ve eğitim yıllarının özelliklerinde de kullanılır: eğitim satırları için küçük
  bir geleceğe bakma (look-ahead). Spec'in özellik tanımına uygun (uzun dönem ortalaması), test yılları (2018, 2019)
  kullanılmaz.
- **Warm-up başlangıcı.** Spec (§2.3, "fixed"): live koşu katalogdan 2019-06-04'ten okumaya başlar. Resmi koşular bu
  değerle yapılır. 30 günlük durumla `hours_since_m3` (üst sınır 1 yıl) ilk live slotlarında eğitimdekinden farklı
  olabilir (Dev tier'de 104 hücrenin 27'si); 2018-07-04'ten başlayan ek koşu farkın etkisini ölçer.
- **Eğitim ile doğrulama arasında 7 günlük boşluk (purge) yok.** 2017 sonundaki satırların etiketleri 2018'in ilk
  haftasına bakar; v2'de eklenir.
- **v1 ekstrapolasyonu.** `rate_ratio_7d` ham sayım oranı olduğu için en yoğun artçı günlerinde lojistik model doymuyor,
  tersine ~0 veriyor; v2 log dönüşümlü özelliklerle (deney 3).
- **v2 seçimi test yılını gördü.** log1p ve purge kararları v1'in 2019 artçı günlerindeki davranışına bakılarak verildi;
  v2'nin 2019 Brier skill'i (0,334) tamamen dokunulmamış bir test değildir. Seçim ölçütü doğrulama yılı 2018'dir
  (v1 0,287 → v2 0,293); 2019 sayısı raporda bu notla verilir.
- **Son aday durumu.** Deney sorguları (`exp2_counts.hql`, `exp3_v2.hql`) son durumu en büyük `state_event_ms` ile seçer;
  aynı milisaniyede iki durum yazılabildiği için (ör. PRELIMINARY ve DISCARDED) eşitlik yaşam döngüsü sırasıyla bozulur
  (PRELIMINARY < CONFIRMED < PENDING_VALIDATION < DISCARDED < UNMATCHED < MATCHED < REVISED). Eşitlik bozucusuz ilk
  sürüm dosya sırasına bağlıydı (exp2'de 763 ↔ 764 DISCARDED). Resmi son durumlar kurs scorer'ının (durum rütbesi) ve
  `reconcile.py`'nin `candidates_final` kontrolünündür.

## Motor ayarları

- **withIdleness kapalı.** Spec "heartbeats plus your engine's setting (withIdleness)" diyor. Her partition saniyede bir
  heartbeat aldığı için gerekmez; açıldığında duvar saatine bağlıdır ve job producer'dan önce başlarsa tüm split'leri
  idle sayıp watermark'ı ilk uyanan partition'a göre ilerletir (Faz 0 bulgusu, live ≠ bounded). `--idle-ms` ile
  açılabilir (yalnız heartbeat'i kesilen bir partition için emniyet supabı).
- **"Too late" partition saatine göre.** Global watermark tüm partition'ların minimumudur; bounded koşuda partition'lar
  farklı hızlarda okunduğu için aynı chunk live'da geç, bounded'da zamanında sayılabilirdi. UC1 kararları yalnız
  partition'ın offset sırasına bağlıdır.
- **Kafka çıkış garantisi AT_LEAST_ONCE.** `seis.triggers`, `seis.candidates`, `seis.predictions` alarm gecikmesini
  düşük tutmak için transactional değil; tüketici deterministik anahtarla tekilleştirir: triggers (run_id, seed_id,
  kind, trigger_event_ms), candidates (run_id, candidate_id, state, state_event_ms, catalog_event_id, catalog_version),
  predictions (run_id, model_name, entity_id, event_ms). Bütün live koşular aynı topic'lere yazar; koşular JSON'daki
  run_id ile ayrılır. Kafka kaydının zaman damgası yayın anıdır (duvar saati). HDFS tarafı exactly-once (FileSink
  checkpoint commit'i).
- **Watermark'lar checkpoint'lenmez.** Flink restore'dan sonra her kaynak watermark'ı yeni kayıt okuyana kadar MIN'den
  başlatır. Live job'da katalog topic'i baştan sona yazılı olduğundan restore edilen katalog kaynağı yeni kayıt okumaz;
  iki girdinin minimumunu kullanan UC2 sonsuza dek bekliyordu (deney 4'ün ilk koşusu `f6-exp4`: 528 aday satırı eksik).
  Düzeltme `RestoredWatermark` (`8173128`): katalog kaynağının arkasında son iletilen watermark'ı operatör durumuna yazar,
  restore'da yeniden yayar. Aynı sınır chunk kaynağı için de geçerlidir: producer restore'dan önce bitmişse chunk
  kaynağı da yeni kayıt okumaz; o durumda son heartbeat'ten sonraki zaman ilerlemez (gerçek bir canlı akışta
  producer hiç bitmediği için pratikte oluşmaz; deney 4'te producer kurtarmadan sonra da yazıyordu).
- **UC4 gecikme ölçümü.** `third_chunk_arrival_wall_ms` kaynak deserializer'ında atanır (UC1'de değil), böylece
  end-to-end gecikme kaynak-UC1 arası kuyruklanmayı da içerir. Deserialize, kaydın KafkaSource fetcher kuyruğundan
  alındığı anda olur: Kafka'da ve fetcher kuyruğunda geçen süre girmez, end-to-end bir alt sınırdır. Ek referans:
  `emitted − (replay_offset + chunk sonu)` (producer'ın gönderim anına göre).
