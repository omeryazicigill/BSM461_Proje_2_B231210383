# Akış hattı — Z8 (grup B231210383, şablon satis)

**Kodlar:**
- `is/akis_iskelet.py`: Akış işi. Kitin iskeletinden geliştirildi, bölümleri aynı (1 oku · 2 pencere/watermark · 3 çıktı). Kitin özgün hâli: `kanit/akis_iskelet_kit_orijinal.py.txt`.
- `is/stok_guncelle.py`: Her mikro-yığında ne yazılacağı (`foreachBatch`): defter, güncel stok, kritik stok, ciro.
- `is/akis_dogrula.py`: Kafka'yı toplu okuyup "doğru cevabı" hesaplar, akışın tablolarıyla karşılaştırır.
- `is/watermark_ozet.py`: Watermark deneyinin özeti (ilerleme kaydı + Kafka).
- `analiz/kafka_konu_olcum.sh`, `analiz/kafka_bolum_benzetim.py`: Konu tasarımı ölçümleri.
- `analiz/yeniden_baslatma_deneyi.sh`: kill -9 deneyi.

Bütün sayılar 2026-11-20'de bu bilgisayarda yapılan gerçek çalıştırmalardan (saatler UTC). Ölçümler `kanit/olcumler.csv` dosyasında.

**Senaryo kartı (Z8 ile ilgili satırlar):** ortalama 40 olay/sn · tepe 8 kat (320 olay/sn) · uyarı ≤ 120 sn · olayların %5'i en fazla 30 dk geç · geç kalıp atılan ≤ %1.

---

## 1. Kafka konusu: `satislar`, 6 bölüm, anahtar `urun_id`

Ayrıntı ve ham çıktılar: [`kanit/kafka_konu_tasarimi.txt`](../kanit/kafka_konu_tasarimi.txt).

| Ölçüm | 320 olay/sn (tepe) | 640 olay/sn (2× tepe) |
|---|---|---|
| Üretici "toplam" / Kafka'ya giren mesaj (60 sn) | 19.200 / 19.238 | 38.400 / 38.476 |
| Tüketici grubu gecikmesi, üretim bitince | 0 (her bölümde) | 0 (her bölümde) |

- Tek tüketicinin en yüksek okuma hızı (`kafka-consumer-perf-test`): **17.946 mesaj/sn** (3 bölüm), **18.024 mesaj/sn** (6 bölüm). Tepe hızın ~56 katı.
- Yani bölüm sayısını **hacim belirlemiyor**: `320 / 17.946` → 1 bölüm yeterdi.
- **Çarpıklık:** `urun_id 1` mesajların **%20,17**'si. Üretici librdkafka'nın varsayılan bölümleyicisini kullanıyor (`CRC32(anahtar) mod N`). Benzetim gerçek bölüm sayılarıyla tuttu.

| N | 3 | 4 | 6 | 8 | 10 | 12 |
|---|---|---|---|---|---|---|
| En dolu bölümün payı | %41,21 | %40,40 | **%27,59** | %26,39 | %23,98 | %25,14 |
| En dolu ÷ ortalama | 1,24 | 1,62 | 1,66 | 2,11 | 2,40 | 3,02 |

**Karar: 6 bölüm.**
- Spark Kafka kaynağı bölüm başına bir görev açar. 6 görev, 10 çekirdeğe sığar ve karıştırma için çekirdek bırakır.
- En dolu bölüm %41 → %28'e iniyor. 6'dan sonra pay %24–26'da kalıyor (taban %20, ürün 1), ama bölümlerin çoğu boşalıyor.
- Bölüm sayısı sonradan artırılırsa `CRC32 mod N` değişir ve aynı ürünün olayları geçiş anında iki bölüme dağılır. Bu yüzden baştan pay bırakıldı: 10× yükte bile en dolu bölüm ~883 olay/sn.

**Anahtar `urun_id` kalıyor:** Aynı ürünün olayları aynı bölümde ve sıralı. Üreticinin tekrar kopyası aynı anahtarla, hemen ardından gönderildiği için aynı bölüme düşüyor. Ürün 1 sıcak noktası bilerek kabul edildi: tepede ~88 olay/sn, kapasitenin çok altında.

**Uygulama:** `kafka-topics.sh --delete` + `--create --partitions 6 --replication-factor 1` (konuda yalnızca test verisi vardı) → `kanit/kafka_satislar_describe_p6.txt`. Deneyler ayrı konularda yapıldı (`deney-*`, hepsi 6 bölüm).

---

## 2. Şema ve veri kuralları

Alanlar gerçek üreticiden (`araclar/uretici.py` satır 181–184, `olay_zamani` satır 292):

```
olay_zamani STRING (ISO, ms, UTC) · siparis_id STRING · magaza_id INT · urun_id INT · adet INT · birim_fiyat DOUBLE · tur STRING
```

Kafka'dan ayrıca: `partition`, `offset`, `timestamp` → `islem_zamani` (olayın Kafka'ya ulaştığı an).

| Kural | Ne olur |
|---|---|
| `tur` yalnızca `satis`, `iade`, `stok_girisi` (uretici.py satır 180) | Stok hareketi: `satis` → **−adet**, `iade` → **+adet**, `stok_girisi` → **+adet** (toplu hattın A7'siyle aynı) |
| `olay_zamani`, `urun_id`, `tur`, `adet` boş ya da `tur` geçersiz | **Karantina** (`tablolar/akis_karantina`, ham değer + neden). Toplu hatla aynı kural (`is/toplu_is.py` satır 101–102) |
| `magaza_id` ya da `birim_fiyat` boş | Stoka girer, **ciroya girmez** (ciro için bu iki alan şart) |

Üreticinin kusurları (uretici.py, yeniden doğrulandı):
- **Tekrar:** `tekrar_orani` (varsayılan %0,2) kadar olay, **aynı değer baytları ve aynı anahtarla** hemen ikinci kez gönderilir (satır 296–297). Üretici bu kopyaları "toplam"a saymaz.
- **Geç olay:** `gec_orani` (kartta %5) kadar olayın `olay_zamani` 30 sn … `gec_en_fazla_dk` (30 dk) arasında düzgün dağılımla geriye çekilir (satır 287–288).
- **Kirli kayıt:** `kirli_orani` (%0,2) kadar olayda `olay_zamani` dışında bir alan silinir ya da `null` yapılır (`kirlet`, satır 258–266). `urun_id` silinirse anahtar boş olur ve mesaj rastgele bölüme gider.
- **`siparis_id`:** Çalıştırma başına sayaç, `S%09d` (satır 176–181). Bir çalıştırmada tekil, her çalıştırmada **S000000001'den yeniden başlar**.
- **Gerçek bir küresel olay kimliği yok.**

---

## 3. Tekrar ayıklama: `olay_id = SHA-256(Kafka değer baytları)`

**Neden bu anahtar?** Üretici tekrarı aynı baytlarla gönderiyor, yani iki kopyanın özeti aynı. Değer `siparis_id`'yi ve milisaniyeli `olay_zamani`'yi de içeriyor.

**Seçenekler ölçümle karşılaştırıldı** (`kanit/uretici_tekrarlanabilirlik.txt`): Üretici rastgeleliği grup kodundan tohumlanıyor. İki ayrı çalıştırmada (deney-wm-05 ↔ deney-yb) aynı `siparis_id`'li **14.997 olayın 14.997'sinde `olay_zamani` dışındaki bütün alanlar aynı**. `olay_zamani` aynı olan: **0**.

| Anahtar | Sorun |
|---|---|
| Yalnızca `siparis_id` | Çalıştırmalar arası güvensiz: her çalıştırma S000000001'den başlıyor. İki çalıştırma aynı konuya yazarsa 14.997 gerçek olay "tekrar" sanılıp atılırdı |
| `siparis_id` hariç içerik | Aynı mağazada, aynı ürünün aynı adet ve fiyatla aynı milisaniyede iki gerçek satışı birleşirdi. `olay_zamani` da çıkarılırsa ölçülen 14.997 eşleşme gibi kitlesel yanlış birleşme olur |
| **Tüm değer (seçilen)** | Bir çalıştırma içinde iki gerçek olay asla aynı `siparis_id`'yi taşımaz, yani yanlış birleşme olamaz. Çalıştırmalar arasında yanlış birleşme için aynı `siparis_id` **ve** aynı milisaniyedeki `olay_zamani` **ve** aynı alanlar gerekir |

**Kalan risk:** İki üretici aynı anda aynı tohumla başlatılırsa aynı sıra numaralı olaylar aynı milisaniyeye denk gelebilir. Kitte bunun olasılığı küçük ama sıfır değil. Gerçek sistemde çözüm, üreticinin küresel tekil bir olay kimliği (UUID) göndermesidir.

**Operatör:** `withWatermark("islem_zamani", "5 minutes").dropDuplicatesWithinWatermark(["olay_id"])`

- Watermark **Kafka zamanında** (`islem_zamani`), olay zamanında değil. Kopya Kafka'ya milisaniyeler içinde giriyor, 5 dk fazlasıyla yeter. Durum (state) 5 dk sonra temizleniyor.
- Olay zamanında watermark olsaydı, 30 dk geç gelen olaylar **stoktan da atılırdı**. Stok toplamı olay sırasından bağımsız, geç gelen satış da stoğu düşürür. Bu yüzden geç olay stoktan atılmaz.
- **Ölçüldü:** Stok tekrar ayıklaması watermark deneylerinde **0** olay attı. Ayıkladığı kopya sayısı Kafka'daki fazladan kopya sayısına birebir eşit: 32/32 (wm05), 27/27 (wm30), 36/36 (yb), 106/106 (tepe).
- **Yedek koruma:** Defter `olay_id` ile MERGE ediliyor (§6). Ayıklama durumu kaybolsa da defterde aynı olay iki kez olamaz.

**Tekrarın etkisi** (`kanit/tekrar-etkisi.txt`, deney-tepe, 57.706 mesaj, 106 kopya): Ayıklanmasaydı **51 üründe** stok yanlış olurdu. Toplam fark **631 adet**, mutlak fark toplamı **1.091 adet**. En büyük fark ürün 5'te: **+194**, çünkü tekrar eden bir `stok_girisi` olayı vardı.

---

## 4. Watermark ve pencere: ciro için W = 25 dk

**Pencere:** Mağaza başına `olay_zamani` üzerinde **1 saatlik sabit (tumbling)** pencere.
- `brut_ciro = Σ adet × birim_fiyat` (`tur = satis`)
- `iade_tutari = Σ adet × birim_fiyat` (`tur = iade`)
- `net_ciro = brüt − iade` (toplu hatla aynı tanım). `stok_girisi` ciroya girmez.

**Hesap** (`docs/proje_sorulari.md`): Kayıp ≈ `%5 × (30 − W) / 29,5`. %1'in altı için `W ≥ ~24 dk`. **W = 25 dk** seçildi ve deneyle sınandı.

**Deney** (`kanit/watermark-deneyi.csv`):
- Üretici 50 olay/sn × 300 sn (15.000 olay), her deney için ayrı konu.
- Aynı uygulamada aynı veriyi hem W = 25 dk hem kitin varsayılanı W = 2 dk ile işleyen iki sorgu çalıştı.
- "Atılan" = `StreamingQueryProgress` içindeki `numRowsDroppedByWatermark` toplamı. Payda = Kafka'da ciroya uygun tekil olay.

| Deney | Geç oranı | W | Gönderilen | Kafka mesajı | Tekrar ayıklanan | Watermark dışı | Oran | Gecikmesi > W olan olay |
|---|---|---|---|---|---|---|---|---|
| wm05 | 0,05 (kart) | **25 dk** | 15.000 | 15.032 | 30 | **85** | **%0,60** | 108 |
| wm05 | 0,05 | 2 dk | 15.000 | 15.032 | 30 | 590 | %4,18 | 676 |
| wm30 | 0,30 | 25 dk | 15.000 | 15.027 | 23 | 517 | %3,67 | 703 |
| wm30 | 0,30 | 2 dk | 15.000 | 15.027 | 18 | 3.475 | %24,67 | 4.035 |

- **Kart koşulunda W = 25 dk sınırı tutturuyor:** %0,60 < %1. Kitin 2 dk'lık varsayılanı kartın %1 sınırını 4 kat aşıyor.
- Atılan olay, gecikmesi W'yi aşan olaydan biraz az. Watermark yalnızca yığın sonunda ilerliyor ve ilk yığından önce hiç yok, bu yüzden sınırdaki olaylar içeri girebiliyor.
- **Geç oranı %30'a çıkınca W = 25 dk da yetmiyor (%3,67).** Sınırı korumak için W'nin ~29 dk'ya çıkması gerekir. Watermark kartın geç veri varsayımına bağlı ve bu varsayım izlenmeli (`numRowsDroppedByWatermark` için alarm).
- wm30'da W = 2 dk sorgusunda tekrar ayıklanan sayısı daha küçük (18 ve 23). Geç olayların kopyaları da geç olduğu için, bu kopyalar tekrar olarak sayılmadan önce watermark'ta atıldı.

**120 sn uyarısı ile W = 25 dk arasındaki çelişki ve çözümü:**

| Çıktı | Ne zaman çıkar | Ölçüm |
|---|---|---|
| Stok ve kritik stok | Her tetikte (30 sn). **Olay zamanı watermark'ına bağlı değil** | Tepe yükte (320 olay/sn, 180 sn) stok yığını medyan 13,8 sn, en çok 17,7 sn. Son olayın Kafka'ya girişinden `stok_canli`'ye yazılmasına kadar: medyan **10,8 sn**, p95 26,3, p99 32,3, en çok **37,0 sn** (`analiz/cikti/tepe_gecikme.txt`). Yığının ilk olayı için en kötü durum yaklaşık +30 sn (tetik aralığı) → **< 120 sn** |
| Saatlik ciro, geçici (`ciro_gecici`, update) | Her tetikte (30 sn), geç olay gelince düzelir | Pano bunu kullanır. `kesin = false` |
| Saatlik ciro, kesin (`ciro_kesin`, append) | Pencere bitişinden **W = 25 dk** sonra | Rapor ve muhasebe bunu kullanır |

Ödün: Ciro için "120 sn" koşulu geçici değerle sağlanıyor. Kesin değer 25 dk + pencere sonu bekliyor. Daha kısa W seçilseydi kesin değer daha erken çıkardı, ama kayıp %1'i aştı (ölçüldü: 2 dk → %4,18).

**Kesin satırların yazılması** küçültülmüş ayarla gösterildi (1 dk pencere, 1 dk W, `kanit/yeniden-baslatma-deneyi.txt` §E):
- 594 kapanmış (mağaza, pencere)
- kesin ≠ geçici: **0**
- olay sayısı kesin 22.410 = Kafka'daki doğru 22.410

---

## 5. Stok mantığı ve açılış stoğu

- `guncel_stok = baslangic_stok + Σ hareket`. Açılış stoğu `s3a://ham/satis_baslangic_stok.csv` (500 ürün). Hareket toplamı akış durumunda tutulur: `groupBy(urun_id)`, update kipi.
- Çıktı her zaman **mutlak değer**. "Stoğu 3 azalt" gibi artırımlı yazılmaz. Böylece aynı yığın yeniden yazılırsa sonuç değişmez.
- Kafka `startingOffsets = earliest`. Stok, açılıştan bu yana **tüm** hareketleri toplamalı.
- **Seçenek:** Toplu hattın dönem sonu stoğu (`analiz/cikti/a7`) açılış alınır ve Kafka yalnızca o andan sonraki offset'ten okunur. Konunun saklama süresi (şu an 7 gün) dönemi kapsamıyorsa bu yol gerekir. O zaman toplu hattın kesim anı ile Kafka offset'i aynı noktayı göstermeli. Bu eşleştirme kitte **yapılmadı**.
- **Kritik stok:** `guncel_stok < --kritik-esik` (varsayılan **20**, grup kararı, Z6). Uyarı konsola yazılır. Mongo açıkken `kritik_stok` koleksiyonuna da yazılır.
- **Bulgu:** Akışta kritik uyarısı sık tetiklendi ve stok **eksiye** düştü. Tepe deneyinde son yığında 16 ürün kritikti; örneğin ürün 117 −64, ürün 135 −24 (`analiz/cikti/tepe_is.log`).
  - Üretici satışı stoka bakmadan üretiyor. Az satılan ürünlerde birkaç satış stok girişinden önce gelince stok eksiye iniyor.
  - Gerçek sistemde eksi stok bir veri hatası ya da açık sipariş demektir. Raporda Z10'da ele alınmalı.

---

## 6. Çıktılar, checkpoint ve idempotent yazma

Her sorgu ayrı checkpoint kullanır: `s3a://islenmis/_checkpoint/<sorgu>/`. Deneylerde `_checkpoint/<etiket>/<sorgu>/` ve tablolar `s3a://tablolar/deney/<etiket>/`.

| Sorgu | Kip | Hedef | Yazma | Neden idempotent |
|---|---|---|---|---|
| `karantina` | append | Delta `tablolar/akis_karantina` | MERGE `olay_id`, yoksa ekle | Anahtar |
| `defter` (a) | append | Delta `tablolar/stok_hareketleri` | MERGE `olay_id`, yoksa ekle | Anahtar |
| `stok` (b+c) | update | Delta `tablolar/stok_canli` + Mongo `stok_canli`, `kritik_stok` | Delta MERGE `urun_id`. Mongo replace, `_id = urun_id` | Mutlak değer + anahtar |
| `ciro_gecici` (d) | update | Delta `tablolar/magaza_saatlik_ciro_gecici` + Mongo `magaza_saatlik_ciro` | MERGE / replace, `_id = "<magaza_id>\|<saat ISO>"` | Mutlak değer + anahtar |
| `ciro_kesin` (d) | append | Delta `tablolar/magaza_saatlik_ciro` | MERGE (`magaza_id`, `saat`), yoksa ekle | Anahtar |

**İlk sürümdeki iki hata (deneylerde bulundu, düzeltildi):**
1. **`foreachBatch` içinde yığın kullanılmazsa Spark yığını hiç çalıştırmıyor.** `ciro_gecici` Mongo kapalıyken hemen dönüyordu. Offset'ler ilerledi ama `numInputRows = 0` kaldı ve durum güncellenmedi (wm05 deneyi). Düzeltme: Mongo kapalıyken de Delta'ya yazıyor. wm05'in W = 25 satırı bu yüzden aynı plan ve aynı W'yi kullanan `ciro_kesin`'den alındı.
2. **Delta'nın akış append çıktısı yalnızca checkpoint ile tekrar koruyor.** Aynı veri yeni checkpoint'le baştan işlenince karantina **18 → 36** satıra çıktı. Düzeltme: karantina ve kesin ciro da MERGE ile yazıyor. Sonra tepe deneyinde yeniden işletmede **55 → 55** satır kaldı.

---

## 7. Yeniden başlatma deneyi

Ayrıntı: [`kanit/yeniden-baslatma-deneyi.txt`](../kanit/yeniden-baslatma-deneyi.txt).

- MongoDB bağlayıcısı (`mongo-spark-connector_2.12:10.4.1`) Omer'in onayıyla indirildi. kill -9 deneyi (aşağıda) bağlayıcıdan önce, Delta çıktılarıyla yapıldı. MongoDB ayrıca, daha zor durum olan "checkpoint'siz baştan yeniden işletme" ile sınandı.
- Akış işi, üretici çalışırken **kill -9** ile öldürüldü (08:39:15). O anda `defter`, `stok`, `ciro_*` sorgularında offsets'te olup commits'te olmayan **yarıda kalmış yığınlar** vardı (ör. defter 15/14, stok 13/12).
- 33 sn sonra iş aynı checkpoint'le döndü ve yarıda kalan yığınları aynı offset aralığıyla yeniden çalıştırdı.

| | Değer |
|---|---|
| Kafka: mesaj / farklı `olay_id` / geçerli tekil | 18.036 / 18.000 / 17.982 |
| Defter satırı / iki kez olan / kayıp / fazladan | 17.982 / **0** / **0** / **0** |
| Toplam stok: doğru / defterden / akış çıktısı | 132.621 / 132.621 / 132.621 (497 ürünün hepsinde fark 0) |
| Yeni checkpoint'le baştan yeniden işletme | Defter değişmedi (yeni Delta sürümü yok). `stok_canli` aynı değerlerle güncellendi (fark 0) |
| MongoDB, aynı veriyi ikinci kez yazma (deney-mongo, 6.014 mesaj) | `stok_canli` 449, `kritik_stok` 1, `magaza_saatlik_ciro` 40 belge; değeri değişen belge **0**. Mongo stoğu = Kafka'dan hesaplanan doğru stok (80.548, 449 üründe fark 0) |
| Tepe yükte (57.706 mesaj) aynı karşılaştırma | Kayıp 0, iki kez 0, 500 üründe fark 0. Yeniden işletmede de aynı |

---

## 8. Teslim garantisi: dürüst tablo

| Bölüm | Garanti | Dayanak |
|---|---|---|
| Üretici → Kafka | En az bir kez + idempotent üretici (`acks=all`). Üreticinin **bilerek** gönderdiği kopyalar ayrı mesajdır | uretici.py satır 275–276, 296–297 |
| Kafka → Spark | Checkpoint'teki offset'lerden yeniden okuma, yani **en az bir kez** okuma | §7: yarıda kalan yığın yeniden okundu |
| Spark → Delta defteri, karantina, kesin ciro | **Etkin tam bir kez** (effectively-once): en az bir kez okuma + `olay_id` / anahtar ile MERGE. Checkpoint kaybolsa da tekrar yok | §7, ölçüldü |
| Spark → Delta `stok_canli`, geçici ciro | Etkin tam bir kez: mutlak değer + anahtarla MERGE | §7, ölçüldü |
| Spark → MongoDB (`stok_canli`, `kritik_stok`, `magaza_saatlik_ciro`) | **Etkin tam bir kez:** mutlak değer + `_id` ile replace (upsert). Aynı veri yeni checkpoint'le ikinci kez yazıldı: 449 + 1 + 40 belgenin **hiçbirinin değeri değişmedi**, stok Kafka'daki doğru değere eşit (80.548). Yazma atomik değil: bir yığın yarıda kesilirse bazı belgeler yeni, bazıları eski değerde kalabilir; yığın yeniden çalışınca aynı değerlere tamamlanır | `kanit/yeniden-baslatma-deneyi.txt` §F |
| Konsol çıktısı (`--cikti konsol`), kritik stok uyarı satırı | **En az bir kez**: yığın yeniden çalışınca uyarı satırı tekrar basılabilir | — |
| Uçtan uca stok | Defter, Delta stok ve MongoDB stok için **evet**, kesinti ve yeniden işletmede ölçüldü. Şartlar: Kafka verisi saklama süresi içinde ve kaybolmamış olmalı. Kitte RF = 1 olduğundan Kafka diski giderse veri gider. Ayıklama yalnızca aynı baytlı kopyaları yakalar |
| Uçtan uca ciro | Kesin ciro **watermark dışı kalan geç olayları içermez** (kartta %0,60, ölçüldü). Bu bilinçli bir kayıptır, "tam bir kez" değil. Geçici ciro sonradan değişebilir |

---

## 9. Çalıştırma

```bash
# Delta + MongoDB (tam hat). spark.jars.packages listesinin TAMAMI verilir:
# --packages / --conf spark.jars.packages, spark-defaults.conf'taki listeyi değiştirir, eklemez.
docker compose exec spark spark-submit \
  --conf spark.jars.packages=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.1,org.mongodb.spark:mongo-spark-connector_2.12:10.4.1 \
  is/akis_iskelet.py --sablon satis --cikti tam
```

```bash
docker compose exec spark spark-submit is/akis_iskelet.py --sablon satis --cikti delta   # bağlayıcısız
```

```bash
docker compose exec araclar python araclar/uretici.py --grup B231210383 --sablon satis --hiz 40
```

```bash
docker compose exec spark spark-submit is/akis_dogrula.py --konu satislar      # Kafka ↔ tablolar karşılaştırması
```
