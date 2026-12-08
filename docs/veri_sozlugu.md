# Veri sözlüğü — satış şablonu (grup B231210383)

Bu belgedeki her alan, tip ve örnek **gerçek veriden** alındı. Hiçbir alan uydurulmadı.

**Kaynaklar**

| Ne | Nereden |
|---|---|
| Kaynak kod | `araclar/uretici.py`, `araclar/grup.py`, `araclar/ortak.py` (satır numaraları aşağıda) |
| Akış örneği | `uretici.py --grup B231210383 --sablon satis --hiz 5 --sure 10` → 50 olay. Çıktılar: `kanit/uretici_akis_ornek.txt`, `kanit/kafka_satislar_ornek.txt`, `kanit/kafka_satislar_ornek.jsonl`, `kanit/kafka_satislar_describe.txt` |
| Toplu örnek | `uretici.py --grup B231210383 --sablon satis --toplu 20000 --gun 2` → 20.000 satır (içinde 41 tekrar). Çıktı: `kanit/uretici_toplu_ornek.txt` |
| Ölçümler | `analiz/veri_inceleme.py` → `kanit/veri_inceleme_cikti.txt`, `kanit/kusur_ornekleri.txt` |

> ⚠️ **Toplu örnek geçicidir.** Bu küçük örnek (20.000 satır, 2 gün) yalnızca veriyi tanımak için üretildi.
> Asıl toplu üretim (Adım 6: `--toplu 3000000 --gun 14`) `s3://ham/satis/` altındaki eski dosyaları siler
> (`uretici.py` satır 326–329) ve yerine yenisini yazar.

---

## 1. Satış olayı (Kafka `satislar` konusu ve `s3://ham/satis/`)

- **Kafka:** konu `satislar` (`ortak.py`). 3 bölüm, replication factor 1 (`kanit/kafka_satislar_describe.txt`).
- **Mesaj anahtarı:** `urun_id` değerinin metin hâli (`uretici.py` satır 294). `urun_id` eksik olan kirli kayıtta anahtar boş metin olur, `null` olan kirli kayıtta `"None"` olur.
- **Biçim:** Her mesaj bir JSON nesnesidir. Toplu kipte aynı JSON satırları `s3://ham/satis/tarih=YYYY-MM-DD/parca-xxxxxxxx.jsonl` dosyalarına yazılır (JSON Lines).
- **Saat:** `olay_zamani` UTC'dir. Türkiye saati = UTC + 3.

| Alan | Tip (DuckDB) | Anlam | Değer aralığı (gerçek ölçüm, toplu örnek) | Örnek | Kaynak |
|---|---|---|---|---|---|
| `olay_zamani` | VARCHAR (ISO-8601, UTC, milisaniyeli, `Z` ile biter) | Olayın gerçekleştiği an | toplu: `2026-11-17T06:00:20.984Z` … `2026-11-18T19:59:43.175Z` | `"2026-11-19T10:03:35.191Z"` | satır 292 |
| `siparis_id` | VARCHAR | `S` + 9 haneli sayaç. **Sipariş değil, olay sayacıdır** (her olay yeni numara alır) | `S000000001` … | `"S000000001"` | satır 181 |
| `magaza_id` | BIGINT | Mağaza numarası | 1 … 20 (20 farklı) | `16` | satır 182; `grup.py` 47–51 |
| `urun_id` | BIGINT | Ürün numarası, aynı zamanda Kafka anahtarı | 1 … 500 (örnekte 499 farklı) | `132` | satır 163, 179 |
| `adet` | BIGINT | Miktar | `satis` ve `iade`: 1 … 5 · `stok_girisi`: 20 … 200 | `5` | satır 183 |
| `birim_fiyat` | DOUBLE | Ürünün satış fiyatı (TL varsayımı, kodda para birimi yazmıyor) | 20.21 … 2492.44. Kodda 15 … 2500 aralığından ürün başına **bir kez** seçilir. Örnekte birden çok fiyatı olan ürün sayısı: 0 | `446.15` | satır 164 |
| `tur` | VARCHAR | Olay türü (bölüm 1.1) | `satis`, `iade`, `stok_girisi` | `"satis"` | satır 180 |

DuckDB `read_json_auto` S3 yolundaki `tarih=...` klasörünü ayrıca bir **`tarih` (DATE)** sütunu olarak ekler.
Bu sütun olayın içinde **yok**, klasör adından gelir.

### 1.1 `tur` alanının değerleri

Kaynak kodda yalnızca **üç değer** var (`uretici.py` satır 180):
`r.choices(["satis", "iade", "stok_girisi"], [90, 4, 6])`

| Değer | Kodda ağırlık | Toplu örnekte gerçek sayı | Stoka etkisi | `adet` |
|---|---|---|---|---|
| `satis` | 90 | 17.969 (%89,84) | azaltır | 1–5 |
| `iade` | 4 | 758 (%3,79) | artırır (müşteri ürünü geri getirir) | 1–5 |
| `stok_girisi` | 6 | 1.269 (%6,34) | artırır (depoya mal girişi) | 20–200 |
| *(null)* | — | 4 (%0,02) | — | kirli kayıt |

Başka bir olay türü (ör. transfer, sayım) veride **yoktur**.

### 1.2 Zaman deseni (toplu kip)

Olaylar Türkiye saatine göre ağırlıklandırılır (`uretici.py` satır 108 ve 340). TR 00:00–08:59 ile 23:00–23:59
arasında olay **yoktur**. Toplu örnekte saatlere göre olay sayısı (TR saati):

| Saat | 09 | 10 | 11 | 12 | 13 | 14 | 15 | 16 | 17 | 18 | 19 | 20 | 21 | 22 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Olay | 552 | 944 | 1361 | 1626 | 1493 | 1317 | 1295 | 1493 | 1640 | 1936 | 2190 | 1877 | 1454 | 822 |

Haftanın günlerine göre de ağırlık var. Bu grupta Pzt…Paz ağırlığı `[0.9, 1.0, 1.0, 1.0, 1.7, 1.5, 1.1]`
(`grup.py` satır 52–54, grup koduna göre seçilir). En yoğun günler Cuma ve Cumartesi.

---

## 2. Başlangıç stoku — `s3://ham/satis_baslangic_stok.csv`

Yalnızca **toplu** kipte yazılır (`uretici.py` satır 330–333).
Formül: `stok_taban + (urun_id × stok_adim) mod 160`. Bu grup için `stok_taban = 50`, `stok_adim = 37` (`grup.py` satır 55, `uretici.py` satır 255).

| Alan | Tip | Anlam | Örnek |
|---|---|---|---|
| `urun_id` | BIGINT | Ürün numarası (1–500) | `1` |
| `baslangic_stok` | BIGINT | Dönem başındaki stok adedi | `87` |

- **Satır sayısı:** 500.
- **Dağılım:** en az **50**, en çok **209**, ortalama 129,4, medyan 129.
- **İlk satırlar:** `1,87` · `2,124` · `3,161` · `4,198` · `5,75`
- Stok **ürün başınadır**. Dosyada mağaza kırılımı yoktur.

## 3. Ürünler — `s3://ham/boyut/satis/urunler.csv`

| Alan | Tip | Anlam | Örnek |
|---|---|---|---|
| `urun_id` | BIGINT | Join anahtarı | `1` |
| `kategori` | VARCHAR | 8 kategori: gıda 75, kozmetik 66, kırtasiye 65, giyim 65, ev 60, elektronik 59, spor 56, oyuncak 54 | `elektronik` |
| `marka` | VARCHAR | `marka-01` … `marka-40` | `marka-02` |
| `birim_maliyet` | DOUBLE | Ürünün maliyeti = `birim_fiyat` × (0,45–0,80) (`uretici.py` satır 169) | `739.72` |

- **Satır sayısı:** 500.
- **İlk satırlar:** `1,elektronik,marka-02,739.72` · `2,ev,marka-01,668.07`
- **Not:** Ders yönergesinde bu sütun "maliyet" olarak anılıyor. Gerçek sütun adı **`birim_maliyet`**.

## 4. Mağazalar — `s3://ham/boyut/satis/magazalar.csv`

| Alan | Tip | Anlam | Örnek |
|---|---|---|---|
| `magaza_id` | BIGINT | Join anahtarı (1–20) | `1` |
| `sehir` | VARCHAR | Kocaeli 4, Antalya 4, Eskişehir 3, İzmir 2, Ankara 2, Konya 2, Adana 2, İstanbul 1 | `Antalya` |
| `metrekare` | BIGINT | Mağaza alanı. Büyük mağazalar daha geniştir (`uretici.py` satır 173) | `583` |

- **Satır sayısı:** 20.
- **İlk satırlar:** `1,Antalya,583` · `2,Eskişehir,414` · `3,İzmir,455`

---

## 5. Bilerek konmuş dört kusur

Tüm örnekler `kanit/kusur_ornekleri.txt` dosyasında. Aşağıda özetleri var.

### 5.1 Çarpık anahtar
- **Kaynak:** `urun_id`, Zipf dağılımıyla seçilir (`uretici.py` satır 163; bu grupta üs `zipf_us = 1.12`). Mağazalarda 2 büyük mağaza 3 kat, 4 orta mağaza 2 kat ağırlık alır (`grup.py` satır 47–51; bu grupta büyükler 10 ve 13).
- **Gerçek ölçüm (toplu örnek):**
  - `urun_id 1` olayların **%20,08**'ini, `urun_id 2` ise %9,14'ünü üretiyor.
  - İlk 10 ürün olayların **%53,52**'sini üretiyor. 500 ürün eşit dağılsaydı bu pay %2 olurdu.
  - En az olaylı ürünün yalnızca 1 olayı var.
  - Mağazalarda 10 (%10,92) ve 13 (%10,51) en yoğun. Eşit dağılımda her mağazanın payı %5 olurdu.
- **Sonuç:** Kafka anahtarı `urun_id` olduğu için `urun_id 1`'in bütün olayları **aynı bölüme** gider. Bu bir sıcak nokta oluşturur. Akış örneğinde bölüm dağılımı 17 / 19 / 14 mesaj, ama 50 mesaj bu etkiyi göstermek için az.

### 5.2 Geç olay (yalnızca akışta)
- **Kaynak:** `uretici.py` satır 287–288. Olayların `gec_orani` kadarı (kartta **%5**) için `olay_zamani`, gönderim anından **30 sn … 30 dk** (düzgün dağılımla) geriye çekilir. Toplu kipte geç olay **yoktur**.
- **Gerçek ölçüm:** Akış örneğinde 50 mesajdan **3**'ü 30 sn'den geç geldi (Kafka `CreateTime` − `olay_zamani`):
  - `S000000049`: 1215,0 sn (**20,3 dk**) geç
  - `S000000010`: 1122,2 sn (18,7 dk) geç
  - `S000000013`: 224,0 sn (3,7 dk) geç

### 5.3 Tekrarlanan olay
- **Kaynak:** Olayların %0,2'si **birebir aynı JSON** olarak ikinci kez gönderilir ya da yazılır (`uretici.py` satır 296–297 akış, 347–348 toplu). Üreticinin yazdığı "gönderilen" sayısına tekrarlar **dahil değildir**.
- **Gerçek ölçüm:**
  - Toplu örnekte **41** olay iki kez yazılmış (üretici de "içinde 41 tekrar" yazdı).
  - Akış örneğinde (50 mesaj) tekrar **yok**. Oran %0,2 olduğu için 50 mesajda görülmemesi beklenen bir durum.
- **Örnek:** `{"olay_zamani": "2026-11-17T09:24:54.447Z", "siparis_id": "S000000318", "magaza_id": 2, "urun_id": 3, "adet": 4, "birim_fiyat": 195.62, "tur": "satis"}` × 2

### 5.4 Eksik ya da kirli kayıt
- **Kaynak:** `kirlet()` (`uretici.py` satır 258–266). Kayıtların %0,2'sinde `olay_zamani` dışındaki **bir** alan rastgele seçilir. Yarı yarıya ya **silinir** ya da **null** yapılır.
- **Gerçek ölçüm (toplu örnek):** **47 / 20.000** satır kirli (%0,23). Akış örneğinde kirli mesaj yok.

| Alan | Eksik | Null |
|---|---|---|
| olay_zamani | 0 | 0 |
| siparis_id | 5 | 1 |
| magaza_id | 7 | 4 |
| urun_id | 7 | 4 |
| adet | 1 | 3 |
| birim_fiyat | 6 | 5 |
| tur | 2 | 2 |

- **Örnekler:**
  - `{"olay_zamani": "2026-11-17T18:00:35.294Z", "siparis_id": "S000001330", "magaza_id": 14, "urun_id": 1, "adet": 3, "birim_fiyat": 1041.81, "tur": null}` (null `tur`)
  - `{"olay_zamani": "2026-11-17T06:13:57.208Z", "siparis_id": "S000003412", "magaza_id": 13, "adet": 2, "birim_fiyat": 1041.81, "tur": "satis"}` (`urun_id` yok)

---

## 6. Dikkat edilecek tuzaklar

1. **`siparis_id` benzersiz değildir.**
   - Sayaç her üretici çalıştırmasında `S000000001`'den yeniden başlar (`uretici.py` satır 176–181).
   - Akış örneğindeki 50 `siparis_id`'nin **50'si** de toplu örnekte farklı olaylar olarak tekrar geçiyor. Örneğin `S000000001` akışta ürün 132 / mağaza 16, toplulukta ürün 3 / mağaza 13.
   - Ayrıca bir grup aynı grup koduyla hep **aynı rastgele diziyi** üretir. Akışı iki kez çalıştırmak aynı olayları (yeni zaman damgalarıyla) tekrar gönderir.
   - **Sonuç:** Tekrar ayıklarken yalnızca `siparis_id`'ye güvenmeyin. Olayın bütün alanlarını (ya da `siparis_id` + `olay_zamani`) kullanın ve akış ile toplu veriyi ayrı tutun.
2. **Kirli kaydın anahtarı.** `urun_id`'si null olan mesajın Kafka anahtarı `"None"`, eksik olanınki boş metindir. İkisi de ayrı bir bölüme gider.
3. **`birim_fiyat` ürün başına sabittir.** Fiyat zamanla değişmez. Ciro hesabında `birim_fiyat` eksik ya da null ise ürünün diğer olaylarından doldurulabilir. Bu bir temizleme kararıdır ve raporda gerekçelendirilmelidir.
4. **Stok mağaza kırılımlı değildir.** `baslangic_stok` ürün başınadır. Mağaza bazında stok hesaplanamaz.
