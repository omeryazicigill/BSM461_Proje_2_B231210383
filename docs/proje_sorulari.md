# Proje soruları — satış şablonu (grup B231210383)

Sorular yalnızca veride **gerçekten bulunan** alanları kullanır (bkz. [veri_sozlugu.md](veri_sozlugu.md)).
Örnek sayılar `analiz/veri_inceleme.py` ile ölçülen küçük örnekten alındı. Kesin değerler asıl veri
üretildikten sonra ölçülecek.

## Senaryo kartı (kanit/senaryo.txt)

| Koşul | Değer |
|---|---|
| Ortalama hız | saniyede 40 satış/iade/stok olayı |
| Tepe yük | ortalamanın 8 katı → saniyede ~320 olay |
| Uyarı süresi | akış sorusunun cevabı en geç **120 sn**'de çıkmalı |
| Geç veri | olayların %5'i en fazla **30 dk** geç gelir |
| Kayıp sınırı | geç kalıp atılan olaylar en fazla **%1** |
| Saklama | ham veri 1095 gün (3 yıl) |
| Servis sorgusu | p99 en fazla **200 ms** |

Sorular türce birbirinden farklı seçildi:
- **Akış soruları:** biri **eşik uyarısı** (Akış-1), diğeri **pencereli toplama ve eğilim** (Akış-2).
- **Toplu sorular:** biri **sıralama** (Toplu-1), diğeri **oran** (Toplu-2).

---

## Akış-1 — Kritik stok eşiğinin altına düşen ürünler hangileri?

**Ne kullanılır?**
- Kafka `satislar` konusundaki `urun_id`, `tur` ve `adet` alanları.
- Başlangıç değeri için `s3://ham/satis_baslangic_stok.csv`.

**Nasıl hesaplanır?**
1. Her ürün için anlık stok tutulur:
   `stok = baslangic_stok + Σ adet(stok_girisi) + Σ adet(iade) − Σ adet(satis)`
2. Bu, `urun_id` başına **birikimli bir durumdur** (stateful). Pencere gerekmez.
3. Stok `esik` değerinin altına indiği anda uyarı üretilir.
4. **Tekrar ayıklama şarttır.** Tekrarlanan bir satış stoku iki kez düşürür.
5. `urun_id`, `tur` ya da `adet` alanı eksik veya null olan kayıt stoka işlenemez. Bu kayıtlar ayrı sayılmalı ve raporlanmalıdır.

**Eşik değeri (`esik`)**
- Senaryo kartında eşik **yok**. Değer ayarlanabilir bir parametre olacak ve gerekçelendirilmesi gerekiyor.
- **Gerçek dağılım:** `baslangic_stok` en az 50, en çok 209 (medyan 129).
- **Öneri:** Başlangıç için `esik = 20`. Bu değer en küçük başlangıç stokunun yarısından da az. Gerekçesi asıl veriyle ölçülüp kesinleştirilecek.
- **Örnekten gözlem (2 günlük toplu örnek, tekrarlar ve eksik kayıtlar çıkarılarak):**
  - Dönem sonu stoku en düşük ürün 30: 200 → **12**. İkinci en düşük ürün 143: 61 → 16.
  - 20'nin altına inen ürün sayısı **2**. Eksiye düşen ürün yok.
  - Popüler ürünlerin stoku ise büyük ölçüde **artıyor**. Örneğin bir ürünün stoku 20.201'e çıktı. Bunun nedeni `stok_girisi` olaylarının %6 oranında ve 20–200 adetle gelmesi.
  - Yani eşik uyarısı daha çok **az satılan ürünlerde** tetiklenecek. Bu bulgu asıl veriyle doğrulanmalı.

**Senaryo kartına uyum**
- **Uyarı süresi:** Kart cevabın ≤ 120 sn'de çıkmasını istiyor. Stok toplamı olayların sırasından bağımsız olduğu için geç gelen olay da geldiği anda stoka eklenebilir. Bu yüzden uyarı için watermark beklemek gerekmez, bu soru 120 sn sınırına uyabilir.
- **Watermark:** Yalnızca tekrar ayıklama durumunu temizlemek için gerekir. Kart geç olay için 30 dk diyor, dolayısıyla tekrar ayıklama penceresi en az bu kadar olmalı.
- **Ölçülecek:** Uçtan uca gecikme ölçülecek (Z8).

---

## Akış-2 — Mağaza başına saatlik ciro ne kadar?

**Ne kullanılır?**
- `olay_zamani`, `magaza_id`, `tur`, `adet` ve `birim_fiyat` alanları.

**Nasıl hesaplanır?**
- `olay_zamani` üzerinde **1 saatlik sabit (tumbling) pencere** kullanılır, `magaza_id` başına toplanır.
- `ciro = Σ adet × birim_fiyat` (yalnızca `tur = satis`).
- **İade için bir karar verilmeli:**
  - (a) Brüt ciro: iadeler hariç tutulur.
  - (b) Net ciro: iadeler `−adet × birim_fiyat` olarak eklenir.
  - Başlangıçta (b) net ciro öneriliyor. Seçim raporda gerekçelendirilecek.
- `stok_girisi` ciroya dahil edilmez.
- Tekrar ayıklama gerekir, yoksa ciro şişer.
- `birim_fiyat` eksik veya null olan kayıtlar için iki seçenek var: atılır ya da ürünün sabit fiyatıyla doldurulur. Fiyat ürün başına sabit, örnekte bunun tersi görülmedi.

**Senaryo kartına uyum — gerilim var**
- **Geç olay:** Olayların %5'i 30 dk'ya kadar geç geliyor. Kodda gecikme 30 sn … 30 dk arasında düzgün dağılıyor (`uretici.py` satır 288).
- **Kayıp sınırı:** Atılan olay ≤ %1 olmalı.
  - Watermark `W` dakika seçilirse, kabaca `%5 × (30 − W) / 29,5` kadar olay atılır. Bu, koddaki dağılımdan yapılmış bir hesaptır, ölçüm değildir.
  - Bu oranın %1'in altında kalması için `W ≈ 24 dk` ya da daha fazlası gerekir.
- **Uyarı süresi:** Kart sonucun 120 sn içinde çıkmasını istiyor.
  - Saatlik pencerenin **kesin** sonucu ancak pencere bitiminden `W` dakika sonra çıkar (append kipi).
  - Bu da 120 sn sınırıyla çelişiyor.
- **Olası çözüm:**
  - **update** kipinde pencere sonucu erken yayınlanır.
  - Geç olay geldikçe sonuç düzeltilir.
  - Kesin değer daha sonra kesinleşir.
- Hangi koşuldan ödün verildiği **Z8 kararı** olarak ölçülüp raporlanacak. Kesin watermark değeri henüz **seçilmedi**.

**Tepe yük:** Saniyede ~320 olay tepe yükü, 20 mağaza × 1 saatlik pencere için küçük bir durum (state) demek. Asıl yük tekrar ayıklama durumunda oluşacak.

---

## Toplu-1 — En çok satan ürünler hangileri? (sıralama)

**Ne kullanılır?**
- `s3://ham/satis/` (ileride Parquet / Delta).
- Kategori ve marka için `urunler.csv`.

**Nasıl hesaplanır?**
1. Tekrarlar ve eksik `urun_id` / `adet` kayıtları ayıklanır.
2. Yalnızca `tur = satis` kayıtları alınır.
3. `urun_id` başına `Σ adet` (adetle) ve `Σ adet × birim_fiyat` (ciroyla) hesaplanır.
4. `urunler.csv` ile join yapılır, kategori ve marka kırılımı çıkarılır.
5. **İsteğe bağlı:** `birim_maliyet` ile brüt kâr = `Σ adet × (birim_fiyat − birim_maliyet)`.

**Beklenen:** Ürün dağılımı çarpık. Örnekte `urun_id 1` olayların %20,08'i, ilk 10 ürün %53,52'si. Sıralamanın tepesi birkaç ürüne yığılacak. Join ve gruplamada **çarpıklık** Spark UI'da görülebilir (H7).

**Senaryo kartına uyum:** Bu bir toplu sorgu, uyarı süresi sınırı yok. 3 yıl saklama, sorgunun tarih bölümleriyle (`tarih=`) budanmasını önemli kılıyor (Z4).

---

## Toplu-2 — En çok iade edilen ürünler ve mağazalar hangileri? İade oranı ne? (oran)

**Ne kullanılır?**
- `s3://ham/satis/` verisi.
- Şehir ve metrekare için `magazalar.csv`, kategori için `urunler.csv`.

**Nasıl hesaplanır?**
- **İade oranı** = `Σ adet(iade) / Σ adet(satis)`. Ürün başına ve mağaza başına ayrı hesaplanır.
- En yüksek oranlılar sıralanır. Az satılan ürünlerde oran yanıltıcı olabilir, bu yüzden en az satış adedi için bir alt sınır konmalı.
- `magazalar.csv` ile join yapılır, şehir bazında karşılaştırılır.

**Örnekten:** Toplu örnekte iade olayları %3,79. Kodda iade ağırlığı 4 / 100 ve ürün ya da mağazaya göre değişmiyor (`uretici.py` satır 180). Yani ürünler veya mağazalar arasında **gerçek bir iade farkı beklenmiyor**. Görülen farklar büyük olasılıkla **rastlantısaldır**. Rapor bunu dürüstçe belirtmeli, bir istatistiksel güven aralığıyla göstermeli ve "en çok iade" sıralamasını abartmamalıdır.

**Senaryo kartına uyum:** Toplu bir sorgu. Sonuçları servis deposuna (MongoDB) yazılıp p99 ≤ 200 ms ile sunulabilir (Z6).

---

## KVKK notu

**Veride kişisel veri var mı?** Veri setinin alanları incelendi (bkz. [veri_sozlugu.md](veri_sozlugu.md)).
Doğrudan kişiyi tanımlayan bir alan **yok**. Tabloda tek tek değerlendirme:

| Alan | Kişisel veri mi? | Gerekçe |
|---|---|---|
| `siparis_id` | Hayır | Üreticinin olay sayacı (`S000000001` …), bir müşteriye bağlı değil |
| `magaza_id`, `sehir`, `metrekare` | Hayır | İşletmeye ait bilgi, bir kişiyi tanımlamaz |
| `urun_id`, `kategori`, `marka`, `birim_maliyet` | Hayır | Ürün bilgisi |
| `adet`, `birim_fiyat`, `tur`, `olay_zamani` | Hayır (tek başına) | Bir müşteriye bağlanmadıkça kişiyi belirlemez |

- Veride müşteri adı, müşteri numarası, telefon, e-posta, IP adresi, kart numarası, kasiyer ya da çalışan bilgisi **bulunmuyor**.
- **Sonuç:** Bu veri seti KVKK kapsamında kişisel veri içermiyor. Anonimleştirme gerekmiyor.
- **Dikkat:** `birim_maliyet` ve mağaza cirosu **ticari sır** niteliğinde olabilir. Gerçek bir sistemde erişim yetkilendirmesi gerekir. Kitin güvenliği kapalı, şifre ve TLS yok (KIT_README.md bölüm 8).

**Veride bir müşteri alanı olsaydı:**
- Müşteri kimliği, işlemeden önce tuzlu özetleme (salted hash) ile **takma adlandırılırdı** (pseudonymization).
- Ad, telefon gibi doğrudan tanımlayıcılar ham veriye hiç yazılmaz ya da ayrı ve erişimi kısıtlı bir tabloda tutulurdu.
- **Amaçla sınırlılık:** Yalnızca soruların gerektirdiği alanlar işlenirdi.
- **Saklama süresi:** Kartta ham veri 1095 gün saklanıyor. Kişisel alanlar için bu sürenin gerekçesi yazılır ve süre dolunca silme ya da anonimleştirme uygulanırdı.
- **Küçük grup riski:** Panoda çok küçük gruplar (ör. bir mağazada bir saatte tek müşteri) gösterilmezdi, çünkü kişiyi yeniden tanımlama riski taşır.
