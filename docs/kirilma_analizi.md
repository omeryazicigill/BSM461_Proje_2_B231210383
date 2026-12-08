# Bu sistem nerede kırılır? — Z11 (grup B231210383, şablon satis)

**Deney betikleri:**
- `analiz/kirilma_kafka.sh`: A. Akış çalışırken Kafka durdurulur.
- `analiz/kirilma_s3.sh` + `is/kirilma_s3_okuma.py`: B. Toplu okuma sırasında S3 durdurulur.
- `analiz/kirilma_hiz.sh`: C. Olay hızı ~2.750/sn'ye çıkarılır.
- `analiz/kirilma_grafik.py`: Üç deneyin özet grafiği.

**Kanıtlar:**
- `kanit/kirilma-deneyi-kafka.txt`
- `kanit/kirilma-deneyi-s3.txt`
- `kanit/kirilma-deneyi-hiz.txt`, `.csv`
- `kanit/kirilma-deneyi-hiz-deneme1.txt`
- `kanit/kirilma-deneyi.png`
- Ölçümler `kanit/olcumler.csv` dosyasında ("Z11" satırları).

**Kurallar:**
- Deneyler asıl veriye dokunmadı. Her biri ayrı Kafka konusu (`deney-kirilma`, `deney-hiz2`), ayrı checkpoint ve Delta yolu (`--etiket`) ve ayrı MongoDB veritabanı (`bsm461_kirilma`) kullandı.
- Hiçbir şey silinmedi. Servisler yalnızca `docker compose stop` ile durduruldu, `start` ile geri getirildi.
- Her deneyden sonra `dogrula.py` çalıştırıldı, hepsi ✅.

Bütün saatler UTC, tarih 2026-11-20.

![Z11 kırılma deneyleri](../kanit/kirilma-deneyi.png)

---

## Özet tablo

| # | Kırılma noktası | Bu kitte denendi mi? | Kırıldı mı? | Senaryo kartıyla ilişkisi |
|---|---|---|---|---|
| A | Kafka servisi durursa | **Evet** (84 sn) | Veri kaybı **yok**, iş çökmedi. Kesinti kadar gecikme var | Uyarı ≤ 120 sn: üretimdeki 30 sn tetikle ~80 sn'den uzun kesinti bu sınırı aşar |
| B | S3 servisi durursa | **Evet** (86 sn) | Spark **sessizce bekledi**, sonra devam etti. DuckDB anında hata verdi | Toplu iş ve akış checkpoint'i S3'e bağlı |
| C | Olay hızı artarsa | **Evet** (~2.750/sn, ortalamanın 69 katı) | Spark **kırılmadı**. İlk denemede konu yokken başlayan iş **çöktü** | Tepe 320/sn'nin 8,6 katı karşılandı |
| D | Geç veri oranı yükselirse | Evet (Z8, %30 geç) | **Kırıldı**: atılan olay %3,67 > kart sınırı %1 | Kayıp sınırı ≤ %1 |
| E | Aynı satış tekrar gelirse | Evet (Z8 + bu deneyler) | Ayıklama çalıştı (kayıp 0, iki kez 0). **Risk:** meşru aynı satış | — |
| F | Kafka verisi `/tmp`'de (kitin özgün ayarı) | Evet (Z3, 2026-11-19) | **Kırıldı ve düzeltildi** | Dayanıklılık |

---

## A. Kafka servisi durursa (deney gerçekten çalıştırıldı)

**Tetikleyici:**
- Üretici `--hiz 40` (senaryo ortalaması), akış işi `--cikti tam` (Delta + MongoDB), tetik 10 sn.
- 12:18:57'de `docker compose stop kafka`, 12:19:59'da `docker compose start kafka`.
- 12:20:22'de Kafka yeniden sağlıklı: toplam **84 sn** kesinti.

**Gözlenen davranış:**

| Bileşen | Ne oldu | Kanıt |
|---|---|---|
| Üretici (`uretici.py`, librdkafka) | **Durmadı.** Önce `Disconnected`, sonra `Connect … failed: Connection refused`, ardından `Failed to resolve 'kafka:29092'` yazdı. Olayları istemci tamponunda tuttu. Planlanan 240 sn'de 9.600 olayı bitirdi | `analiz/cikti/kirilma_uretici.log`, `kanit/kirilma-deneyi-kafka.txt` |
| Kafka | Yeniden başlayınca tampondaki olayların hepsi yazıldı: **9.619 mesaj = 9.600 olay + 19 tekrar kopyası** → üreticiden kayıp yok | `akis_dogrula.py` çıktısı |
| Akış işi (Spark) | **Çökmedi, uyarı da vermedi.** 12:19:00'da başlayan yığın 7 Kafka'yı **78,3 sn** bekledi (normal 2–8 sn). Günlükte 12:19:00–12:19:59 arasında hiçbir satır yok. Kafka dönünce `TimeoutException … describeTopics` (×4) ve "batch is falling behind … 78336 ms" uyarıları geldi. Yığın 8 birikmiş **3.246 satırı 4,0 sn'de** işledi | `kanit/kirilma-deneyi-kafka.txt` yığın tablosu, `analiz/cikti/kirilma_ilerleme.jsonl` |
| Sonuç verisi | Defter 9.588 satır = Kafka'daki geçerli tekil olay 9.588. **Kayıp 0, iki kez yazılan 0.** Stok: doğru ≠ Delta 0 ürün, doğru ≠ MongoDB 0 ürün (toplam 96.562). Karantina 12 = 12 | aynı |

**Etkilenen bileşen:**
- Doğrudan: üretici → Kafka yazma, Kafka → Spark okuma.
- Dolaylı: panodaki akış değerleri kesinti boyunca donar (Z9 `es_aktar` eski MongoDB değerini taşımaya devam eder). Kullanıcı bir sorun olduğunu göremez.

**Nerede kırılır? (ölçümden çıkarım, denenmedi):**
1. **Uyarı süresi:** Kesinti başında üretilen bir olay ancak kesinti bitince işleniyor. Üretimdeki tetik 30 sn ve yığın ~8 sn ile `kesinti + 30 + 8 ≤ 120 sn` → **~80 sn'den uzun** bir Kafka kesintisi kartın "uyarı ≤ 120 sn" şartını bozar. Bu deneydeki 84 sn sınırda.
2. **Üretici kaybı:** Kitin üreticisi `message.timeout.ms` ayarlamıyor (`uretici.py` satır 274–275). librdkafka varsayılanı 300.000 ms. **5 dk'dan uzun** bir kesintide tampondaki olaylar zaman aşımına uğrar ve **kaybolur**. Kod teslim hatasını da denetlemiyor (teslim geri çağrısı yok), yani kayıp sessiz olur.
3. **Tek düğüm, RF = 1** (`KIT_README.md` §8): Kafka diski giderse konu da gider. Bu deneyde disk korunmuştu (F).

**Çözüm önerisi:**
- Kafka'yı **3 düğüm, `replication.factor=3`, `min.insync.replicas=2`** ile çalıştırmak. Bir düğüm durunca lider değişir ve yazma devam eder.
- Üreticide teslim geri çağrısı ile başarısız teslimleri saymak ve günlüğe yazmak. `message.timeout.ms` değerini beklenen en uzun kesintiye göre ayarlamak. Daha uzun kesinti için olayları yerel diske yedeklemek.
- Akış işine **izleme** eklemek: `StreamingQueryProgress` içinde yığın süresi > 2 × tetik ya da girdi = 0 iken Kafka'nın son ofseti artıyorsa uyarı vermek. Panoya "son güncelleme" alanını büyük göstermek (Z9'da `guncelleme_zamani` var).

---

## B. S3 servisi durursa (deney gerçekten çalıştırıldı)

**Tetikleyici:**
- Salt-okur bir Spark işi (`is/kirilma_s3_okuma.py`), `s3a://ham/satis/` altındaki 3.000.000 satırı 12 kez okuyup gün başına sayıyor.
- İki başarılı turdan sonra 12:26:55'te `docker compose stop s3`. Kapsayıcı `Exited (137)` ile durdu.
- 12:28:14'te `docker compose start s3`. 12:28:25'te sağlıklı: **86 sn** kesinti.
- Asıl iş `is/toplu_is.py` **kullanılmadı**. Çıktılarını `overwrite` ile yazdığı için yarıda kesilirse asıl tablolar bozulabilirdi. Bu deneyin kendisi bir risk bulgusudur (aşağıda).

**Gözlenen davranış:**

| Bileşen | Ne oldu | Kanıt |
|---|---|---|
| Spark (s3a) | Tur 3, S3 durmadan hemen önce başladı ve **hata vermeden 103,0 sn bekledi.** S3 dönünce 3.000.000 satırı doğru saydı. Sonraki 9 tur normal sürede (0,8–0,9 sn) bitti | `kanit/kirilma-deneyi-s3.txt` |
| DuckDB (araclar, `httpfs`) | S3 yokken **0,1 sn'de** hata: `IOException: IO Error: Could not establish connection error for HTTP GET to '/islenmis/?…prefix=satis%2Ftarih%3D'` | aynı |
| S3 verisi | Kesintiden sonra ham veri eksiksiz (3.000.000 satır, 14 gün). `dogrula.py` ✅ | aynı, `kanit/kirilma-deneyi-s3.txt` |

**Etkilenen bileşen:** S3'e bağlı her şey:
- Toplu iş: okuma ve yazma.
- **Akış işinin checkpoint'leri ve Delta tabloları** (`s3a://islenmis/_checkpoint/…`, `s3a://tablolar/…`).
- Z9'daki DuckDB saatlik ciro hesabı.

Akış işi S3 dururken bu deneyde **denenmedi**. Beklenti: her yığının sonunda checkpoint ve Delta yazamadığı için B'deki gibi bekler. Kafka verisi saklama süresi içinde kaldıkça S3 dönünce aynı ofsetten devam eder. Bu bir hipotez.

**Nerede kırılır?**
1. **Sessiz bekleme:** Spark hata vermediği için zamanlanmış bir toplu iş S3 yokken saatlerce asılı kalabilir. Kimse fark etmez.
2. **İki aracın ayrı davranışı:** Spark bekliyor, DuckDB hemen düşüyor. Panoya veri taşıyan `es_aktar.py` (DuckDB) S3 yokken ilk turda hata verir.
3. **Yarıda kalan `overwrite`:**
   - `toplu_is.py` Parquet ve karantina çıktılarını `mode("overwrite")` ile yazıyor. Spark'ın overwrite'ı önce eskiyi silip sonra yazar. Yazma sırasında S3 giderse eski veri de yeni veri de yarım kalabilir. Bu Z4'te ölçüldü: düz Parquet'e overwrite yazarken iş `kill -9` ile kesilince hedef klasör okunamaz hâle geldi (`UNABLE_TO_INFER_SCHEMA`, `kanit/kesme_deneyi_parquet.txt`). S3 kesintisi aynı sonucu doğurur. Etkilenen yazımlar `is/toplu_is.py:122` (karantina) ve `:134` (Parquet).
   - Delta tablosu (`s3a://tablolar/satis`) bu açıdan güvenli: overwrite yeni bir sürümdür, yarım sürüm commit edilmez (`docs/delta_tablo.md`, kesme deneyi `kanit/kesme_deneyi_delta.txt`).
4. **Tek düğüm:** S3'te çoğaltma yok (`KIT_README.md` §8). Disk giderse ham veri gider. 1095 günlük saklama şartı tek kopyayla karşılanamaz.

**Çözüm önerisi:**
- Spark s3a için **zaman aşımı ve yeniden deneme sınırı** koymak (`fs.s3a.connection.timeout`, `fs.s3a.retry.limit`). İşin "bekleme" yerine belirli bir sürede **hata vermesi** ve zamanlayıcının bunu görmesi gerekir.
- `toplu_is.py`'deki Parquet ve karantina `overwrite` yazımlarını Delta'ya ya da "geçici yola yaz, sonra yeniden adlandır" düzenine taşımak.
- `es_aktar.py` döngüsünde DuckDB hatasını yakalayıp bir sonraki turda yeniden denemek. Panoda son başarılı eşitleme zamanını göstermek.
- Üretimde S3'ü çok düğümlü ve en az 3 kopya (ya da silme kodlamalı) çalıştırmak.

---

## C. Olay hızı artarsa (deney gerçekten çalıştırıldı)

**Tetikleyici:**
- Üretici `--hiz 3000 --sure 120`, akış işi `--cikti delta`, tetik 30 sn (asıl hattın ayarı).
- Senaryo: ortalama 40/sn, tepe 320/sn. Z8'de 320/sn ve 640/sn sorunsuz geçti (`docs/akis_hatti.md` §1).

**Gözlenen davranış:**

| Ölçüm | Değer | Kanıt |
|---|---|---|
| Üreticinin gerçek hızı | 360.000 olay / 131 sn = **~2.750 olay/sn** (istenen 3.000'e ulaşamadı) | `kanit/kirilma-deneyi-hiz.txt` |
| Yığın başına girdi | en çok **87.180 satır** | `kanit/kirilma-deneyi-hiz.csv` |
| En uzun yığın | **6,8 sn**. Tetik 30 sn, hiç aşılmadı | aynı |
| En yüksek işleme hızı | **25.211 satır/sn** | aynı |
| Kuyruğun erimesi | Son dolu yığın, üretim bittikten 19 sn sonra bitti. Birikme yok | aynı |
| Spark kapsayıcısı belleği | en çok **1,947 GiB** (docker stats, 20 sn'de bir) | aynı |
| Doğruluk | Kafka 360.678 mesaj, 678 kopya ayıklandı, defter 359.679 = geçerli tekil olay. Kayıp 0, iki kez 0, 500 üründe stok farkı 0, karantina 321 = 321 | aynı |

**Sonuç: Bu hızda akış işi kırılmadı.**
- Darboğaz Spark değil, **tek Python sürecindeki üretici**.
- Spark'ın ölçülen 25 bin satır/sn işleme hızı, kartın tepe hızının (320/sn) ~79 katı.
- Z8'de ölçülen tek tüketici okuma hızı 18.000 mesaj/sn (`docs/akis_hatti.md` §1). Bu ikisi aynı büyüklükte.

**Bu deneyde bulunan gerçek kırılma: konu yokken başlayan akış işi çöker.**
- İlk denemede (`kanit/kirilma-deneyi-hiz-deneme1.txt`) `deney-hiz` konusu yoktu, üretici ilk mesajla otomatik oluşturdu.
- Akış işi 3 denemede ofset alamadı. 12:30:38'de `karantina`, `defter` ve `stok` sorguları `UnknownTopicOrPartitionException` ile **öldü**. `akis_iskelet.py` bir sorgu ölünce hepsini durdurduğu için iş, üretimin 1. saniyesinde bitti.
- Üretici etkilenmedi, 360.000 olayı yine yazdı.
- Deney A'da aynı uyarı yalnızca uyarı olarak kalmıştı. Hangisinin olacağı zamanlamaya bağlı (**yarış durumu**).
- İkinci denemede konu önceden `kafka-topics.sh --create --partitions 6` ile oluşturuldu ve sorun çıkmadı.

**Nerede kırılır? (denenmedi, ölçümden çıkarım):**
1. **Tek sıcak bölüm:** `urun_id` anahtarında ürün 1 olayların ~%20'si (`kanit/kusur_ornekleri.txt`). Hepsi tek bir bölüme düşer. Toplam hız 100 katına çıkarsa (~32.000/sn), tek bölüm ve tek görev ~6.400/sn taşımak zorunda kalır.
2. **Durum (state) boyutu:** Ciro sorgusu 25 dk watermark boyunca tekrar ayıklama durumunu tutuyor. 2.750/sn × 1.500 sn ≈ 4,1 milyon olay kimliği. Bu, sürücünün 1 GiB belleğini zorlamaya başlayacağı ölçek (Spark kapsayıcısı bu deneyde zaten ~1,95 GiB). Kalıcı yüksek hızda ilk tıkanacak yer bu olabilir.
3. **Docker belleği:** Spark (~1,95 GiB) + Kafka (~0,83 GiB) + S3 + Mongo + ES/Kibana (~2,1 GiB, Z9) toplamı 7,75 GiB'a yaklaşıyor. ES'in kitteki bilinen hatası `exited (137)` (`KIT_README.md` §7).

**Çözüm önerisi:**
- Konuları akış işi başlamadan önce açıkça oluşturmak (altyapı kodu). Kafka'da `auto.create.topics.enable=false` yapmak.
- Akış işini "sorgu ölürse yeniden başlat" düzeniyle çalıştırmak. Checkpoint olduğu için kaldığı yerden devam eder (Z8 kill -9 deneyi).
- Yüksek hız için:
  - Sıcak anahtara tuz (`urun_id` + kova) eklemek ya da bölüm sayısını artırmak.
  - Spark'a `maxOffsetsPerTrigger` koyarak yığın boyunu sınırlamak.
  - Durum deposu olarak RocksDB kullanmak.

---

## D. Geç veri oranı yükselirse (Z8 deneyinin sonucu yeniden kullanıldı)

**Tetikleyici:**
- Aynı üretici iki kez çalıştırıldı: geç olay oranı kartın **%5**'i ve **%30** (en fazla 30 dk geç).
- Ciro penceresi 1 saat, watermark W = 25 dk. Aynı veride W = 2 dk da ölçüldü (`--ek-watermark`).

**Gözlenen davranış** (`kanit/watermark-deneyi.csv`):

| Geç oranı | W | Ciroya uygun tekil olay | Watermark dışı kalıp **atılan** | Oran | Kart sınırı (≤ %1) |
|---|---|---:|---:|---:|---|
| %5 | 25 dk | 14.109 | 85 | **%0,60** | ✅ |
| %5 | 2 dk | 14.109 | 590 | %4,18 | ❌ |
| **%30** | 25 dk | 14.087 | 517 | **%3,67** | ❌ **kırıldı** |
| %30 | 2 dk | 14.087 | 3.475 | %24,67 | ❌ |

**Etkilenen bileşen:** Kesin ciro (`magaza_saatlik_ciro` Delta tablosu, pencere kapanınca yazılır) ve panodaki saatlik ciro. **Stok etkilenmez.** Stok tekrar ayıklaması Kafka zamanına göre çalışıyor ve geç olayı atmıyor: watermark dışı 0 (`kanit/watermark_wm30_ozet.txt`).

**Nerede kırılır?**
- W = 25 dk ile kart sınırı geç oranı %5 iken sağlanıyor. Geç oranı %30'a çıkınca atılan olay **%3,67'ye çıkıyor ve sınırı 3,7 kat aşıyor**.
- W'yi büyütmek atılan olayı azaltır ama kesin cironun yayımlanmasını W kadar geciktirir ve durumu (state) büyütür (C, madde 2).

**Çözüm önerisi:**
- Geç olayları **atmak yerine ayrı bir düzeltme akışına** yazmak. Kesin ciro yayımlandıktan sonra gelen olaylar ertesi gün toplu hatla eklenir (lambda düzeni). Toplu hat zaten olay zamanına göre tam sonucu hesaplıyor.
- Geç olay oranını (Kafka zamanı − olay zamanı > 30 sn) panoda izlemek. Oran %5'i aşınca uyarı vermek ve W'yi yeniden değerlendirmek.

---

## E. Aynı satış tekrar gelirse (Z8 ve bu deneylerin sonuçları)

**Tetikleyici:** Üretici olayların %0,2'sini **aynı baytlarla** iki kez gönderiyor (`uretici.py` satır 296–297). Gerçek hayattaki karşılığı: üretici yeniden deneme yapar ya da kasa bağlantı kopunca yeniden gönderir.

**Gözlenen davranış:**

| Deney | Kafka'daki fazladan kopya | Ayıklanan | Defterde iki kez | Kaynak |
|---|---:|---:|---:|---|
| deney-tepe (320/sn) | 106 | 106 | 0 | `kanit/tekrar-etkisi.txt` |
| Z11-A Kafka kesintisi | 19 | 19 | 0 | `kanit/kirilma-deneyi-kafka.txt` |
| Z11-C yüksek hız | 678 | 678 | 0 | `kanit/kirilma-deneyi-hiz.txt` |
| Yeniden işletme (yeni checkpoint, aynı veri) | — | — | 0. MongoDB'de değişen belge 0/449 | `kanit/yeniden-baslatma-deneyi.txt` |

- **Ayıklanmasaydı:** deney-tepe'de 51 ürünün stoğu yanlış çıkardı (toplam 631 adet). Z11-A'da 12 ürün (ürün 4: +144). Z11-A rakamı `kanit/kirilma-deneyi-kafka.txt` içinde.
- **Toplu hat:** 5.877 kopya silindi (`docs/veri_kalitesi.md` §3).

**Etkilenen bileşen:** Stok defteri, güncel stok, kritik stok uyarısı, ciro.

**Nerede kırılır?**
1. **Meşru aynı satış silinebilir.** Ayıklama anahtarı `olay_id` = SHA-256(değer baytları).
   - Bayt düzeyinde aynı iki meşru satış birbirinin kopyası sayılır. Örnek: aynı milisaniyede aynı `siparis_id` ile, ki bu ancak iki ayrı üreticide olur.
   - `siparis_id` her üretici çalıştırmasında `S000000001`'den başlıyor. Kafka `satislar` konusunda 19.174 siparis_id birden çok farklı olayda geçiyor (`kanit/veri_kalitesi_sayim.txt`).
   - Aynı grup kodu her çalıştırmada aynı olay dizisini üretiyor, yalnızca `olay_zamani` farklı (`kanit/uretici_tekrarlanabilirlik.txt`: 14.997/14.997 olay aynı).
   - Bugün meşru olayları ayıran tek alan milisaniyeli `olay_zamani`. Ayıklama `siparis_id` ile yapılsaydı ~19 bin meşru olay silinirdi.
2. **Geç gelen kopya:** Akıştaki ciro ayıklaması watermark içinde çalışıyor. Ama bir kopya pencere kapandıktan sonra gelirse zaten geç olay olarak atılır (D). Stok tarafı Delta MERGE ile kalıcı korunuyor (`is/stok_guncelle.py:113`), süresi yok.

**Çözüm önerisi:** Kaynakta küresel tekil bir olay kimliği (UUID ya da `kasa_id + kasa sayacı`) üretmek ve ayıklamayı o kimlikle yapmak. `siparis_id`'yi gerçek bir sipariş numarasına dönüştürmek.

---

## F. Kafka verisi kapsayıcının `/tmp`'sindeydi (bulundu ve düzeltildi, Z3)

**Tetikleyici:** `docker compose up -d --force-recreate kafka` (kapsayıcının yeniden oluşturulması, örneğin sürüm yükseltme).

**Gözlenen davranış:**
- Kitin özgün ayarında Kafka `logDir` = `/tmp/kafka-logs` idi. Compose dosyasının bağladığı `/var/lib/kafka/data` birimi **boştu**.
- Yeniden oluşturmada bütün konular **silinirdi**.

**Etkilenen bileşen:** Kafka, dolayısıyla akış hattının tamamı. Stok, açılış + **tüm** Kafka geçmişi olarak hesaplanıyor.

**Kanıt:** `kanit/kafka_kalicilik.txt`, `docs/garanti_tablosu.md`.

**Çözüm:**
- `docker-compose.override.yml` dosyasına `KAFKA_LOG_DIRS: /var/lib/kafka/data` eklendi (2026-11-19). Kit dosyasına dokunulmadı.
- Sonra `logDir` = `/var/lib/kafka/data`. Test mesajı yeniden oluşturmadan sonra da okundu.
- Bu deneydeki `stop` / `start` da veriyi korudu (A).

---

## Denenmeyenler ve sınırlar

- **Ağ bölünmesi** (Kafka çalışıyor ama Spark'tan ulaşılamıyor) denenmedi. `stop` hem süreci hem DNS kaydını kaldırdı (`Failed to resolve`).
- **5 dk'dan uzun Kafka kesintisi** ve **akış çalışırken S3 kesintisi** denenmedi. A ve B'deki beklentiler, kod ve varsayılan ayarlardan çıkarılmış hipotezlerdir.
- **MongoDB ve Elasticsearch kesintisi** denenmedi.
  - MongoDB yazma hatası `foreachBatch` içinde yığını düşürür, checkpoint ilerlemez. Yeniden başlayınca aynı yığın tekrar yazılır, bu da "replace `_id`" ile güvenli (Z8).
  - ES durursa yalnızca pano donar.
- Olay hızında Spark'ı kıracak hıza ulaşılamadı. Tek Python üreticisi ~2.750/sn'de kaldı. Daha yüksek hız için birden çok üretici süreci gerekir.
- Bu deneylerde Docker'a 7,75 GiB ayrıldı. En yüksek gözlenen: Spark 2,1 GiB (A, 12:18:55), Kafka 0,83 GiB, S3 0,81 GiB.
