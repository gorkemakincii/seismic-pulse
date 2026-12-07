# Demo yeniden provası, bölünmüş UC2 ile ve Linux'ta (7 Ara 2026)

```bash
bash scripts/demo.sh demo-uc2split-2        # 2019-07-06 03:17–03:23 (M7.1 03:19:53), 40 istasyon, --speed 4
```

Kod: branch `uc2-adimli-katalog` (UC2 association + matching iki operatör), bulut VM (Linux, 4 çekirdek). Önceki prova
`../demo-demo-prova2/` UC2 tek operatörken Windows'ta yapılmıştı.

- **Bulunan hata:** ilk deneme (`demo-uc2split-check`) akışı gösterdi ama durdurma adımında
  `scripts/stop-live.sh: Permission denied` ile kesildi: 10 shell script'i git'te 100644'tü ve demo.sh onu doğrudan
  çağırıyor (Windows Git Bash'te çalıştırma biti aranmadığı için görünmemişti). Düzeltme: bütün `.sh` dosyaları git'te
  100755; `scripts/package.sh` zip'e git modunu yazıyor (önceki zip'te bütün dosyalar çalıştırılamaz çıkıyordu).
  O yarım koşu `scripts/stop-live.sh` ile elle durduruldu; çıktısı tutulmadı.
- `stream.txt` (Kafka'dan canlı akış) prova2'yle aynı 74 satır (sıra ve "ist." → "sta." etiketi dışında): M7.1 adayı
  `c3d445abdedc3fe0` 3. istasyonda PRELIMINARY, 4.'de CONFIRMED, UC4 M̂ 4,70 ALARM, pencere kapanınca
  PENDING_VALIDATION (25 istasyon); beş alarm aynı.
- `hive.txt`: üç sorgu prova2'yle aynı satırlar (trigger tablosunda yalnız aynı saniyedeki satırların sırası değişiyor);
  yalnız uçtan uca gecikme (duvar saati) farklı: 210–602 ms (prova2: 284–669 ms; `--speed 4`, ölçüm değil).
- `console.log`: tam çıktı (demo.sh'nin kendi satırları dahil), çıkış kodu 0.
