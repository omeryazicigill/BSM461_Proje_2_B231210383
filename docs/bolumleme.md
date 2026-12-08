# Bölümleme — Z3 (grup B231210383, şablon satis)

**Veri:** 3.000.000 ham satır, 14 gün.
**Kaynaklar:**
- Ölçüm betiği `is/bolumleme_olcum.py`, çıktısı `kanit/bolumleme_olcum.txt`.
- Tekrar ve kirli kayıt sayımı `analiz/kirli_sayim.py`, çıktısı `kanit/kirli_tekrar_sayim.txt`.
- Bütün sayılar `kanit/olcumler.csv` dosyasında. Her biri 1 kez ölçüldü.

**"En dolu ÷ ortalama" ne demek?** Veri 8 kovaya (bölüme) dağıtılınca en kalabalık kovanın satır sayısı, ortalamanın (3.000.000 / 8 = 375.000) kaç katı?
- 1,00 = kusursuz dengeli.
- 2,00 = bir kova ortalamanın iki katı yük taşıyor. Bu kovayı işleyen görev ya da bölüm darboğaz olur.

## 1. Bölümleme adayları

Her adayda veri 8 kovaya `pmod(hash(anahtar), 8)` ile dağıtıldı. Spark'ın `repartition` ve `groupBy` için kullandığı yöntem budur.

| Aday | Farklı anahtar | En büyük anahtar | Payı | 8 kovada en dolu ÷ ortalama |
|---|---|---|---|---|
| `tarih` | 14 | 2026-11-13 (310.975 satır) | %10,37 | 3,02 |
| `magaza_id` | 21 ¹ | 13 (321.990 satır) | %10,73 | 1,72 |
| `urun_id` | 501 ¹ | **1 (603.281 satır)** | **%20,11** | 2,16 |
| `tur` | 4 ¹ | satis (2.698.561 satır) | %89,95 | 7,52 |
| `(magaza_id, urun_id)` | 10.245 | (13, 1): 64.747 satır | %2,16 | 1,38 |
| `(tarih, magaza_id)` | 294 | (2026-11-13, 13): 33.499 satır | %1,12 | **1,15** |

¹ Sayıya `null` da dahil: kirli kayıtlarda alan eksik ya da boş.

**Yorum:**
- **`tur`** kötü bir bölümleme anahtarı. Yalnızca 3 gerçek değer var ve biri %90. 8 bölümün çoğu boş kalıyor.
- **`tarih`** dosya düzeni için iyi bir seçim (Z4, `docs/depolama.md` §4). Ama 14 anahtarı 8 kovaya dağıtınca kovalar çakışıyor: bir kovaya 4 gün düştü (1.134.143 satır). Az sayıda anahtar karma (hash) dağıtımına uygun değil.
- **`urun_id`** çarpık. Tek ürün verinin beşte birini taşıyor.
- **Bileşik anahtarlar** dağılımı belirgin biçimde dengeliyor. `(tarih, magaza_id)` için oran 1,15, `(magaza_id, urun_id)` için 1,38.

## 2. Sıcak nokta: Kafka'da `urun_id`

Üretici Kafka anahtarı olarak `urun_id` kullanıyor (`uretici.py` satır 294). confluent-kafka (librdkafka) varsayılan olarak anahtarın **CRC32** karmasını kullanıyor.

**Doğrulama:** Adım 3'teki 50 gerçek Kafka mesajında `crc32(anahtar) mod 3` hesabı, mesajların gerçek bölümüyle **50/50** eşleşti. Java istemcilerinin kullandığı murmur2 ise yalnızca 10/50 eşleşti.

Bu yüzden 8 bölümlük benzetimde `crc32(urun_id metni) mod 8` kullanıldı:

| Bölüm | 0 | 1 | 2 | 3 | 4 | 5 | 6 | **7** |
|---|---|---|---|---|---|---|---|---|
| Satır | 310.198 | 189.692 | 233.268 | 427.713 | 246.633 | 524.543 | 280.089 | **787.864** |

- En dolu ÷ ortalama = **2,10**.
- **Sıcak nokta bölüm 7'de.** `urun_id 1` tek başına 603.281 satır (%20,11) taşıyor ve bölüm 7'ye düşüyor. Bu ürün, bölüm 7'nin **%76,6**'sını oluşturuyor.
- **Sonuç:**
  - Kafka'da bir bölümü yalnızca bir tüketici okuyabilir. Bu yüzden bölüm 7'yi okuyan tüketici, ortalamanın 2,1 katı iş yapar.
  - Bölüm sayısını artırmak bu sorunu **çözmez**. `urun_id 1` her zaman tek bir bölüme gider. 100 bölümde bile o bölümde toplamın en az %20'si olur.

## 3. Çözüm denemeleri: tuzlama ve bileşik anahtar

| Yöntem | Kovalar (8) | En dolu ÷ ortalama |
|---|---|---|
| `urun_id` (önce) | 310.198 … 787.864 | **2,10** |
| `urun_id` + tuz, N = 4 (`urun_id_0…3`) | 320.097 … 429.611 | 1,15 |
| `urun_id` + tuz, N = 8 | 373.447 … 375.491 | **1,00** |
| Yalnız `urun_id` 1–3 tuzlu (N = 8), diğerleri olduğu gibi | 316.392 … 442.806 | 1,18 |
| Bileşik (`urun_id`, `magaza_id`) | 319.612 … 433.041 | 1,15 |

Tuz `floor(rand(42) × N)`, kovalar `crc32(anahtar) mod 8` ile hesaplandı.

**Tuzlamanın bedeli: iki aşamalı toplama.** Tuzlanmış anahtarla ürün başına toplam, iki adımda hesaplanır:
1. `(urun_id, tuz)` için kısmi toplamlar alınır.
2. Bu kısmi toplamlar `urun_id` başına yeniden toplanır.

Ölçüm (önbellekteki veriyle, 1 kez):

| | Süre | Sonuç |
|---|---|---|
| Düz `groupBy(urun_id)` | 0,35 sn | — |
| Tuzlu, iki aşamalı | 0,40 sn | Düz toplamla **aynı** (betik kontrol etti) |

Bu ölçekte (3 milyon satır, tek makine) tuzlama ek bir adım getiriyor ama hızlandırmıyor. Kazancın, tek bir görevin darboğaz olduğu büyük veride görülmesi beklenir. Bu bir **hipotez**: Spark UI'da görev süreleriyle Z5/Z11'de ölçülecek.

**Akışta tuzlamanın başka bir bedeli var: sıra garantisi kaybolur.**
- Kafka yalnızca bir bölüm içinde sıra garantisi verir (`docs/garanti_tablosu.md` O1).
- Aynı ürünün olayları farklı bölümlere dağılırsa, o ürün için olay sırası artık garanti değildir.
- Stok hesabı (Akış-1) bir toplama işlemidir ve sıraya bağlı değildir, bu yüzden etkilenmez. Ama "stok eşiğin altına **ilk ne zaman** düştü" gibi sıraya bağlı sorular etkilenir.

## 4. Öneri

| Nerede | Bölümleme | Gerekçe (ölçüme dayalı) |
|---|---|---|
| S3 / Delta toplu tablo | `tarih` | 14 dosya, ~2 MB. Tarih filtreleri bölüm budamayı kullanıyor. Saklama süresi bölüm silerek uygulanabiliyor (`docs/depolama.md` §4) |
| Spark `groupBy` / `join`, ürün bazında | Gerekirse sıcak ürünlerde tuzlama | `urun_id` için oran 2,16. Tuzlamayla 1,00–1,18 |
| Kafka anahtarı | Şimdilik `urun_id` (kitin seçimi) | Ürün başına sıra korunur. Bunun bedeli bölüm 7'deki sıcak nokta (oran 2,10) |

**Grup kararı:**
- Kafka anahtarı `urun_id` kalırsa: Bölüm sayısı, sıcak bölümün yükü düşünülerek seçilmeli. Bölüm başına işlem hacmi Adım 11'de ölçülecek.
- `(urun_id, magaza_id)` bileşik anahtarına geçilirse: Oran 1,15'e iner. Ama aynı ürünün mağazalar arasındaki sırası kaybolur.

## 5. Tekrarlar ve idempotentlik

Kaynak: `kanit/kirli_tekrar_sayim.txt`. Ham JSONL satırları tek tek okundu.

| Ölçüm | Değer |
|---|---|
| Ham satır | 3.000.000 |
| Farklı satır | 2.994.123 |
| Birebir tekrar eden olay | **5.877**. Her biri tam **2** kez geçiyor. Üreticinin raporladığı "içinde 5.877 tekrar" ile **aynı** |
| Tekrar oranı | %0,196 (kodda %0,2) |
| Aynı `siparis_id`'li birden çok satır | 5.876 `siparis_id`. Bir tekrarlanan satırda `siparis_id` eksik ya da null olduğu için 5.877'den 1 az |
| Hem kirli hem tekrar eden olay | 12 |

**Bir olay iki kez gelirse ne olur?**
- **Ayıklanmazsa:** Satış adedi, ciro ve stok azalışı iki kez sayılır.
- **Toplu hat:** Birebir aynı satırlar `dropDuplicates()` ile atılabilir. Kitin iskeleti bunu yapıyor ve 5.877 satır gidiyor.
- **Akış:** Tekrarı ayıklamak için olayın kimliği (bütün alanlar ya da `siparis_id` + `olay_zamani`) bir süre durumda (state) tutulmalı.
  - Bu süre en az geç veri süresi kadar olmalı: kartta 30 dk (`dropDuplicatesWithinWatermark`, Z8).
  - `siparis_id` tek başına yetmez, çünkü her üretici çalıştırmasında sayaç sıfırlanıyor (`docs/veri_sozlugu.md` §6).
- **Servis deposu:** Sonuçlar anahtar üzerinden upsert (idempotent yazma) ile yazılırsa, aynı yığının yeniden işlenmesi sonucu bozmaz (`docs/garanti_tablosu.md` O8).

## 6. Eksik ve kirli kayıtlar

Spark ya da DuckDB okurken "alan hiç yok" ile "alan null" arasındaki fark kaybolur, ikisi de null olur. Bu yüzden sayım ham satırlar üzerinden yapıldı.

| Alan | Eksik (anahtar yok) | Null | Toplam |
|---|---|---|---|
| olay_zamani | 0 | 0 | 0 |
| siparis_id | 510 | 526 | 1.036 |
| magaza_id | 568 | 497 | 1.065 |
| urun_id | 539 | 485 | 1.024 |
| adet | 496 | 499 | 995 |
| birim_fiyat | 502 | 513 | 1.015 |
| tur | 540 | 530 | 1.070 |
| **Toplam** | **3.155** | **3.050** | **6.205** |

- En az bir alanı kusurlu satır: **6.205** (%0,207). Her kirli satırda tam olarak bir alan kusurlu (`uretici.py` satır 258–266).
- `olay_zamani` hiçbir zaman bozulmuyor. Kod bu alanı bilerek dışarıda bırakıyor.
- Ne yapılacağı (atmak, düzeltmek ya da ayrı tabloya almak) Z10'da kararlaştırılacak. Örneğin `birim_fiyat` ürün başına sabit olduğu için diğer olaylardan doldurulabilir.
