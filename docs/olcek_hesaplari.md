# Ölçek hesapları — Z1 (grup B231210383, şablon satis)

Bu belgedeki her sayının yanında nereden geldiği yazıyor:

| Etiket | Anlamı |
|---|---|
| **[ölçüldü]** | Bu bilgisayarda gerçek veriyle ölçüldü. Kaynak dosya yanında |
| **[kart]** | Senaryo kartından (`kanit/senaryo.txt`) |
| **[hesaplandı]** | Formülle hesaplandı. Formül yanında |
| **[varsayım]** | Bizim varsayımımız. Gerekçesi yanında |
| **[henüz ölçülmedi (Adım N)]** | Değer yok, ileride ölçülecek |

**Birimler:**
- 1 kB = 10³ bayt
- 1 MB = 10⁶ bayt
- 1 GB = 10⁹ bayt
- 1 TB = 10¹² bayt (ondalık birimler)
- 1 GiB = 2³⁰ bayt, 1 TiB = 2⁴⁰ bayt (ikili birimler; ayrıca belirtildi)
- 1 gün = 86.400 sn

---

## 1. Girdiler

| Girdi | Değer | Kaynak |
|---|---|---|
| Ortalama olay hızı | 40 olay/sn | [kart] |
| Tepe çarpanı | 8 | [kart] |
| Tepe olay hızı | 40 × 8 = **320 olay/sn** | [hesaplandı] |
| Saklama süresi (ham veri) | 1095 gün (3 yıl) | [kart] |
| Olay JSON boyutu, ortalama (satır sonu hariç) | **153,33 bayt** (medyan 153, p95 160, en çok 163) | [ölçüldü] `kanit/olay_boyutu.txt`, 20.000 satır |
| Olay boyutu, diskteki JSONL (satır sonu dahil) | 3.086.592 bayt / 20.000 satır = **154,33 bayt/olay** | [ölçüldü] `kanit/olay_boyutu.txt` |
| Kafka mesaj değeri, ortalama | 153,40 bayt (anahtar 1,76 bayt) | [ölçüldü] 50 mesaj |

**Hesaplarda kullanılan boyut: `b = 154,33 bayt/olay`** (diskteki gerçek ham JSONL boyutu).

`tur`'a göre boyut az değişiyor:
- `stok_girisi`: 160,43 bayt
- `satis`: 152,89 bayt
- `iade`: 151,89 bayt

Ortalama bu karışımdan ölçüldü.

---

## 2. Bugünkü ölçek (1×)

| Büyüklük | Formül | Sonuç |
|---|---|---|
| Günlük olay | 40 olay/sn × 86.400 sn | **3.456.000 olay/gün** |
| Ortalama veri hızı | 40 × 154,33 B/sn | 6.173 B/sn ≈ **6,2 kB/sn** |
| Tepe veri hızı | 320 × 154,33 B/sn | 49.385 B/sn ≈ **0,049 MB/sn** |
| Tepe saatte gelen veri | 320 × 3.600 × 154,33 B | ≈ 0,178 GB/saat |
| Günlük ham veri | 3.456.000 × 154,33 B | 533.363.098 B ≈ **0,533 GB/gün** (0,497 GiB) |
| 14 günlük ham veri | 14 × 0,533 GB | ≈ **7,47 GB** |
| Saklama süresi (1095 gün) | 1095 × 0,533 GB | ≈ **584 GB = 0,584 TB** (0,531 TiB) |
| 1095 günde olay sayısı | 3.456.000 × 1095 | 3.784.320.000 olay |
| Kafka'da 7 günlük tutma | 7 × 0,533 GB | ≈ 3,73 GB. **[varsayım]** Tutma süresi 7 gün (Kafka'nın varsayılanı 168 saat). Kayıt başlığı ve sıkıştırma hariç |
| Kafka'da 7 günlük tutma, RF = 3 | 3 × 3,73 GB | ≈ **11,2 GB**. **[varsayım]** Üretim RF = 3 (kitte RF = 1) |
| 1095 gün ham veri, 3 kopya | 3 × 584 GB | ≈ **1,75 TB**. **[varsayım]** Üretimde S3 3 kopya |

**Kafka'nın diskte kapladığı yer:** Mesaj başına kayıt başlıkları, yığın başlıkları ve lz4 sıkıştırma etkisi **[henüz ölçülmedi (Adım 11)]**.
50 mesajlık örnekte konunun üç bölümü diskte toplam 2.079 + 2.146 + 1.897 = 6.122 bayt tuttu (`kafka-log-dirs.sh`). Ama bu kadar küçük bir örnek temsilî değil, bu yüzden hesapta kullanılmadı.

**Parquet boyutu: [ölçüldü]** `kanit/depolama_olcum.txt` · 3.000.000 satır, 14 gün, `tarih`'e bölümlü, temizlenmemiş ham satırlar.

| Kodek | Toplam | `p` = bayt/olay | `r` = JSON / Parquet | Günlük (1×) = 3.456.000 × `p` | 14 gün | 1095 gün | 1095 gün, 100× |
|---|---|---|---|---|---|---|---|
| JSON (ham) | 462.961.210 B | 154,32 | 1,00 | 533 MB | 7,47 GB | 584 GB | 58,4 TB |
| Parquet snappy | 55.434.184 B | 18,48 | 8,35 | 63,9 MB | 0,894 GB | 69,9 GB | 6,99 TB |
| **Parquet zstd** | 29.785.987 B | **9,93** | **15,54** | **34,3 MB** | **0,480 GB** | **37,6 GB** | **3,76 TB** (3 kopya: 11,3 TB) |
| Parquet gzip | 34.078.357 B | 11,36 | 13,59 | 39,3 MB | 0,550 GB | 43,0 GB | 4,30 TB |

Hesap: günlük = 3.456.000 olay × `p`; 14 gün ve 1095 gün = günlük × gün sayısı; 100× = ×100 **[hesaplandı]**.
`p` değerinin büyümeyle sabit kaldığı varsayıldı **[varsayım]**. Sıkıştırma oranı verinin içeriğine bağlıdır, gerçek sistemde yeniden ölçülmelidir.
**Sonuç:** zstd ile 3 yıllık 1× veri ~37,6 GB'a iniyor. Bu, 1× ölçeğin depolama açısından tek makineye rahatça sığdığını gösteriyor.

Delta tablolarının ek yükü (`_delta_log`, eski sürümler) de aynı adımda ölçülecek.

---

## 3. Büyüme: 10× ve 100×

| | 1× | 10× | 100× |
|---|---|---|---|
| Ortalama olay hızı | 40 olay/sn | 400 olay/sn | 4.000 olay/sn |
| Tepe olay hızı (× 8) | 320 olay/sn | 3.200 olay/sn | 32.000 olay/sn |
| Ortalama veri hızı | 6,2 kB/sn | 61,7 kB/sn | 0,617 MB/sn |
| Tepe veri hızı | 0,049 MB/sn | 0,494 MB/sn | **4,94 MB/sn** |
| Günlük olay | 3.456.000 | 34.560.000 | 345.600.000 |
| Günlük ham veri | 0,533 GB | 5,33 GB | **53,3 GB** (49,7 GiB) |
| 14 gün | 7,47 GB | 74,7 GB | 747 GB |
| 1095 gün | 0,584 TB | 5,84 TB | **58,4 TB** (53,1 TiB) |
| 1095 gün × 3 kopya [varsayım] | 1,75 TB | 17,5 TB | **175 TB** |
| Kafka 7 gün × RF 3 [varsayım] | 11,2 GB | 112 GB | 1,12 TB |

**Formül:** Her satır = (1× değeri) × büyüme çarpanı. Olay boyutunun (154,33 B) büyümeyle değişmediği varsayıldı **[varsayım]**.

---

## 4. Ortalamaya mı tepeye mi göre tasarlanmalı?

**Veride saat deseni var:** Toplu üretimde Türkiye saatiyle 23:00–08:59 arasında **hiç olay yok** (`uretici.py` satır 108).
Gerçek dağılım ([ölçüldü] 20.000 satırlık örnek, `docs/veri_sozlugu.md` §1.2):
- En yoğun saat 19:00: 2.190 olay (günün %10,95'i).
- En sakin dolu saat 09:00: 552 olay.

Kartın "ortalama 40 olay/sn" değerinin 24 saate mi, yalnızca açık saatlere mi göre olduğu kartta yazmıyor.
**[varsayım]** Biz 24 saat ortalaması kabul ettik. Günlük hacim böylece `40 × 86.400` oluyor.
Tepe değeri olarak kartın 8 katını kullanıyoruz. Örnekteki saat deseni kartın gerçek sistemini değil, kitteki küçültülmüş veriyi gösteriyor.

**Grup için öneri (karar grubun):**

| Neye göre | Hangi bileşenler | Neden |
|---|---|---|
| **Tepe (320 olay/sn)** | Toplama, Kafka (bölüm sayısı, broker kapasitesi), Spark Streaming (mikro-yığın süresi) | Akış tepe saatte geride kalırsa 120 sn uyarı sınırı aşılır **[kart]** |
| **Ortalama (40 olay/sn)** | Depolama hacmi (S3, Delta), saklama maliyeti | Disk günlük toplamla dolar. Günlük toplamı ortalama belirler |
| **Tepe (sorgu tarafında)** | Servis deposu (MongoDB) | p99 ≤ 200 ms **[kart]** en yoğun anda da sağlanmalı |

---

## 5. Eşik: tek makine mi, dağıtık mı?

> **TODO:** H1 ders notundaki eşik tablosu ile karşılaştırılacak.
> Ders notu elimizde olmadığı için burada bir eşik değeri **uydurmadık**.

Elimizdeki gerçek değerlerle düz bir karşılaştırma yapabiliyoruz:

| Bu bilgisayar | Değer | Kaynak |
|---|---|---|
| Disk (toplam / boş) | 926 GiB / 717 GiB | [ölçüldü] `df -h ~`, 2026-11-19 (Docker imajları kurulduktan sonra) |
| RAM | 24 GB (25.769.803.776 bayt) | [ölçüldü] `sysctl hw.memsize` |
| Docker'a ayrılan bellek | 7,748 GiB | [ölçüldü] `docker info` |
| CPU | Apple M5, 10 çekirdek | [ölçüldü] `sysctl`, `docker info` |

**Gözlemler:**

1. **1×:** 3 yıllık ham JSON (0,584 TB ≈ 544 GiB) bu bilgisayarın boş diskine (717 GiB) **tek kopya olarak** sığar. 3 kopya (1,75 TB) sığmaz.
   - **[hesaplandı, ölçülen p = 9,93 B/olay ile]** Parquet zstd ile 3 yıllık 1× veri ~37,6 GB (tek kopya), 3 kopya ~113 GB. İkisi de bu diske sığar (bkz. §2 Parquet tablosu).
   - Hacim açısından 1× tek güçlü bir sunucu sınırında. Dayanıklılık (3 kopya) için birden çok disk ya da düğüm gerekir.
2. **10×:** 3 yıllık ham veri 5,84 TB. Tek bir dizüstünü aşar.
3. **100×:** 3 yıllık ham veri 58,4 TB (3 kopyayla 175 TB), tepe veri hızı ~4,9 MB/sn. Bu hacim için **dağıtık depolama** (çok düğümlü S3) gerekir.
4. **Veri hızı:** Tepe ~4,9 MB/sn (100×) bayt cinsinden küçük bir hız. Kafka ve Spark'ın bu hızı tek bölüm ya da tek çekirdekle karşılayıp karşılayamayacağı **[henüz ölçülmedi (Adım 11)]**.

**Hangi bileşen önce tıkanır?** *Hipotez (Z11'de denenecek, gerçek değil):*
- **Spark Streaming'in durum (state) boyutu:** Tekrar ayıklama 30 dk geç veriyi tutmalı. 100× tepe hızda bu, bellekte ~32.000 × 1.800 ≈ 57,6 milyon olay demek.
- **`urun_id 1` sıcak noktası:** Olayların ~%20'si tek ürüne ait **[ölçüldü]**, bu yüzden tek bir Kafka bölümüne yığılıyor.
- Bölüm başına işlem hacmi ölçülmeden hangisinin önce tıkanacağı söylenemez.

**Kafka bölüm sayısı:** Bölüm başına işlem hacmine (olay/sn) bağlı ve bu değer **[henüz ölçülmedi (Adım 11)]**.
Formül hazır: `bölüm sayısı ≥ tepe olay hızı / bölüm başına ölçülen olay hızı`.
Çarpık anahtar yüzünden en yoğun bölümün yükü ortalamanın üstünde olacak. Örnekte tek ürün olayların %20,08'ini üretiyor **[ölçüldü]**. Bu da hesaba katılmalı.
