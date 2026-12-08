# MongoDB servis deposu — Z6 (grup B231210383, şablon satis)

**Kurulum:**
- Kitin `servis` profili kullanıldı: `mongo:7.0`, port 27017, birim `mongo-veri`.
- Tek düğüm, replica set yok, kimlik doğrulama yok.

```bash
docker compose --profile servis up -d
docker compose exec araclar python is/mongodb_yukle.py         # yükleme (tekrar çalıştırılabilir)
docker compose exec araclar python is/mongodb_sorgular.py      # sorgular + süreler
```

**Kurulum çıktısı** (`kanit/mongodb_kurulum.txt`):
- `ping {'ok': 1.0}`, sürüm **7.0.48**, depolama motoru wiredTiger.
- `replica set: yok`.
- `dogrula.py` → `✅ MongoDB 7.0.48`.

Bütün sayılar gerçek çalıştırmalardan alındı (2026-11-19). Ölçümler `kanit/olcumler.csv` dosyasında.

## 1. Erişim deseni (Adım 9.1)

Gecikme sınırı senaryo kartından geliyor: **servis sorgusu p99 ≤ 200 ms**. Kullanıcı ve sıklık sütunları **[varsayım]**: kartta yazmıyor, grubun tahmini.

| Sorgu | Kim kullanır [varsayım] | Sıklık [varsayım] | Koleksiyon / indeks |
|---|---|---|---|
| (a) Kritik stok eşiğinin altındaki ürünler | Mağaza / depo panosu | Her 10–30 sn'de bir | `stok` · `{guncel_stok: 1}` |
| (b) Tek ürünün güncel stoğu | Satış noktası, sipariş ekranı | Çok sık (her satışta) | `stok` · `_id` |
| (c) Mağaza bazlı ciro (sıralı liste / tek mağaza) | Yönetim panosu | Dakikada bir | `magaza_satis` · `{net_ciro: -1}`, `_id` |
| (d) En çok satan 10 ürün | Yönetim panosu | Dakikada bir | `urun_satis` · `{toplam_adet: -1}` |
| (e) Mağazanın saatlik cirosu | Pano (akış) | Her yeni pencerede | `magaza_saatlik_ciro` · `{magaza_id: 1, saat: 1}` benzersiz. **Şimdilik boş.** Akış hattı (Z8) dolduracak |

## 2. Koleksiyonlar ve gerçek belge örnekleri

**Kaynaklar:**
- S3 boyut dosyaları: `urunler.csv`, `magazalar.csv`, `satis_baslangic_stok.csv`.
- Spark toplu hat çıktıları: `analiz/cikti/a3`, `a5`, `a7`.
- Ürün başına satış toplamı: Spark'ın yazdığı temiz Parquet'ten DuckDB ile hesaplandı. Hesaplama `is/mongodb_yukle.py` içinde.

| Koleksiyon | Belge sayısı | Boyut (`collstats.size`) | Rolü |
|---|---|---|---|
| `urunler` | 500 | 49.690 B | Ürün boyutu (referans) |
| `magazalar` | 20 | — | Mağaza boyutu (referans) |
| `stok` | 500 | 98.190 B | Ürün başına güncel stok |
| `magaza_satis` | 20 | 4.579 B | Mağaza dönem sonuçları |
| `urun_satis` | 500 | 60.690 B | Ürün dönem toplamları |
| `kategori_satis` | 8 | — | Kategori toplamları |
| `magaza_saatlik_ciro` | 0 | — | Akış (Z8) dolduracak |

**Gerçek belgeler** (veritabanından okundu):

```json
// stok — ürün özeti GÖMÜLÜ, asıl ürün bilgisi urunler'de (_id = urun_id ile referans)
{"_id": 427, "baslangic_stok": 169, "guncel_stok": 1181, "net_hareket": 1012, "kaynak": "toplu (dönem sonu)",
 "kritik_esik": 20, "guncelleme_zamani": "2026-11-19 12:32:10.553000",
 "urun": {"kategori": "kırtasiye", "marka": "marka-13"}}

// urunler — referans koleksiyonu
{"_id": 427, "kategori": "kırtasiye", "marka": "marka-13", "birim_maliyet": 1141.2, "birim_fiyat": 1795.58}

// magaza_satis — mağaza bilgisi GÖMÜLÜ
{"_id": 13, "magaza": {"sehir": "Eskişehir", "metrekare": 1569}, "brut_ciro": 1012189546.25,
 "iade_tutari": 45609044.89, "net_ciro": 966580501.36, "satis_adet": 866836, "iade_adet": 38654,
 "iade_orani": 0.0446, "net_ciro_m2": 616048.76,
 "donem": {"bas": "2026-11-05 06:00:03.217000", "bit": "2026-11-18 19:59:58.926000"}}

// urun_satis
{"_id": 1, "toplam_adet": 1623645, "ciro": 1691529597.45, "iade_adet": 72051, "iade_orani": 0.0444,
 "kategori": "elektronik", "marka": "marka-02"}

// kategori_satis
{"_id": "elektronik", "satilan_adet": 2826649, "ciro": 2909741894.05, "brut_kar": 938548891.36}
```

**Alan açıklamaları:**
- **`guncel_stok`** = `baslangic_stok + Σ stok_girisi + Σ iade − Σ satis`. Değer Spark'ın dönem sonu stok çıktısından (`a7`) alınıyor.
  - Dikkat: Ürün 1'in stoğu **2.422.671**. Üretici en popüler ürüne de olayların %6'sı kadar stok girişi (20–200 adet) gönderdiği için stok birikiyor. Bu, kitin sentetik verisinin bir özelliği. Gerçek bir mağazada beklenmez.
- **`kritik_esik = 20`** senaryo kartında **yok**. Bu bir **grup kararı**, `--kritik-esik` ile değiştirilebiliyor.
  - Gerekçe: Gerçek başlangıç stokunda en küçük değer 50, medyan 129. 20, en küçük başlangıç stokunun %40'ı.
  - Z8'de akış verisiyle sınanacak.

### Tekrar çalıştırma güvenli (idempotent)

Her belge `_id` ile `ReplaceOne(upsert=True)` yazılıyor. Betik iki kez çalıştırıldı (`kanit/mongodb_yukleme.txt`):

| | 1. çalıştırma | 2. çalıştırma |
|---|---|---|
| `urunler` | eklenen 500 | eklenen 0 · aynı kalan 500 · koleksiyonda 500 |
| `stok` | eklenen 500 | eklenen 0 · değişen 500 · koleksiyonda 500 |
| `magaza_satis` / `urun_satis` / `kategori_satis` | eklenen 20 / 500 / 8 | eklenen 0 · aynı kalan 20 / 500 / 8 |

Belge sayıları değişmedi, kopya oluşmadı. `stok`'ta "değişen 500" görünmesinin sebebi `guncelleme_zamani` alanı: her çalıştırmada yeni zaman yazılıyor.

## 3. Sorgular, sonuçlar ve süreler

`is/mongodb_sorgular.py`, çıktısı `kanit/mongodb_sorgular.txt`. Her sorgu önce 20 kez ısıtıldı, sonra **1000 kez** çalıştırıldı. Süreler `araclar` kapsayıcısından ölçüldü.

| Sorgu | Plan (`explain`) | Sonuç | p50 | p95 | p99 | En büyük |
|---|---|---|---|---|---|---|
| (a) Kritik stok `guncel_stok < 20` | IXSCAN → FETCH | **0 ürün** | 0,082 ms | 0,109 ms | 0,158 ms | 0,445 ms |
| (a′) Aynı koşul, indekssiz alan (`baslangic_stok`) | COLLSCAN | 0 ürün | 0,126 ms | 0,145 ms | 0,154 ms | 0,170 ms |
| (b) Tek ürün stoğu (`_id`) | IDHACK | 1 | 0,074 ms | 0,089 ms | 0,105 ms | 0,166 ms |
| (c) Mağaza cirosu, 20 mağaza sıralı | IXSCAN → FETCH | 20 | 0,097 ms | 0,110 ms | 0,117 ms | 0,142 ms |
| (c′) Tek mağaza (`_id`) | IDHACK | 1 | 0,074 ms | 0,086 ms | 0,097 ms | 0,108 ms |
| (d) En çok satan 10 ürün | IXSCAN → FETCH → LIMIT | 10 | 0,086 ms | 0,099 ms | 0,107 ms | 0,124 ms |
| (e1) Stok + kategori, gömülü | IDHACK | 1 | 0,074 ms | 0,086 ms | 0,095 ms | 0,108 ms |
| (e2) Stok + kategori, `$lookup` | $match → $lookup | 1 | 0,093 ms | 0,108 ms | 0,121 ms | 0,146 ms |

**Sonuçlar:**
- **(a) Kritik stok:** Dönem sonunda hiçbir ürün eşiğin altında değil. En düşük 5 ürün: 427 = 1.181, 437 = 1.191, 470 = 1.231, 447 = 1.296, 387 = 1.491.
  - Dönem başı (yalnızca karşılaştırma): `baslangic_stok < 20` koşuluna uyan 0 ürün, `< 60` koşuluna uyan 31 ürün var.
  - Yani bu veride kritik stok uyarısı toplu sonuçta hiç tetiklenmiyor. Akışta (Z8) dönem içinde tetiklenip tetiklenmediği ölçülecek.
- **(c) Mağaza cirosu:**
  - Mağaza 13 (Eskişehir), net 966.580.501,36 TL.
  - Mağaza 10 (İzmir), net 963.788.007,43 TL.
  - Mağaza 12 (Konya), net 647.293.573,19 TL.
- **(d) En çok satan ürünler:** Ürün 1, 1.623.645 adet. Ürün 2, 750.905. Ürün 3, 474.544. Spark ve DuckDB sonuçlarıyla aynı (`kanit/capraz_dogrulama.txt`).

**Bu ölçüm neyi kanıtlıyor, neyi kanıtlamıyor?**
- ✅ **Kanıtlıyor:** Sorgular doğru indeksi kullanıyor (IXSCAN / IDHACK). Bu veri boyutunda p99, 200 ms sınırının **binde birinden** küçük (en büyük p99 0,158 ms).
- ❌ **Kanıtlamıyor:**
  - **Ağ yok:** İstemci ve sunucu aynı bilgisayarda. Gerçek bir ağ her isteğe milisaniyeler ekler.
  - **Veri küçük:** Koleksiyonlar birkaç yüz belge, hepsi bellekte.
  - **Yazma yükü yok:** Akış her saniye stok güncellerken (kartta ortalama 40, tepede 320 olay/sn) okuma süreleri ölçülmedi.
  - Bunlar Z8 ve Z11'de, akış çalışırken yeniden ölçülmeli.
- **İndeksin etkisi bu boyutta görünmüyor:** COLLSCAN (a′) ile IXSCAN (a) neredeyse aynı (p99 0,154 / 0,158 ms), çünkü 500 belge tamamen bellekte. Fark, milyonlarca belgede ortaya çıkar. Bu ölçümle kanıtlanmadı.

## 4. Gömme mi, referans mı?

| Karar | Seçim | Neden (bizim durumumuz) | Bedeli |
|---|---|---|---|
| Mağaza bilgisi `magaza_satis` içinde | **Gömme** (`magaza: {sehir, metrekare}`) | 20 mağaza, bilgi neredeyse hiç değişmiyor ve panoda ciroyla birlikte okunuyor. Tek okumada geliyor | Şehir değişirse iki yerde (`magazalar` ve `magaza_satis`) güncellenmeli: **güncelleme anomalisi** riski. Çok düşük, çünkü veri nadiren değişiyor |
| Ürün bilgisi `stok` içinde | **Referans + küçük gömülü özet** | Asıl ürün bilgisi `urunler`'de (`_id = urun_id`). Panonun ihtiyacı olan `kategori, marka` özet olarak gömülü | Özet eskiyebilir. Ürün bilgisi değişirse yükleyicinin yeniden çalıştırılması gerekir (idempotent olduğu için güvenli) |
| Ürün maliyet/fiyat | **Referans** (`urunler`) | Stok güncellemeleri sık. Büyük ve nadiren değişen alanları her stok belgesine kopyalamak gereksiz | Maliyet gerektiren sorguda `$lookup` gerekir |
| Mağaza saatlik ciro | **Ayrı koleksiyon** (mağaza başına sınırsız büyüyen dizi gömülmez) | 3 yıl saklamada mağaza başına ~15.000 saat oluşur. Bu kadar büyük bir dizi belgeye gömülmez (16 MB belge sınırı, büyük belge yeniden yazımı) | Mağaza bilgisi gerekirse ayrı okuma |

**Ölçüm (e1 / e2):**
- Gömülü okuma: p50 0,074 ms, p99 0,095 ms.
- `$lookup` ile referans: p50 0,093 ms, p99 0,121 ms.
- `$lookup` bu boyutta yaklaşık **%25 daha yavaş** (p50 0,093 / 0,074). Ama iki seçenek de sınırın çok altında.
- Seçimi süre değil, **okuma sıklığı ve güncelleme anomalisi** belirliyor.

## 5. Neden MongoDB?

- Erişim deseni: anahtarla tek belge okuma (b, c′) ve küçük, sıralı listeler (a, c, d).
- Mağaza ve ürün gibi farklı şekilli belgeler aynı veritabanında tutulabiliyor.
- Kitte hazır geliyor.

**Alternatifler (kısa karşılaştırma, ölçülmedi):**
- **Redis:** Tek ürün stoğu (b) için daha hızlı olurdu. Ama "eşiğin altındaki ürünler" ya da sıralı liste gibi ikincil indeksli sorgular için ek yapılar ister. Kalıcılık ayarı da gerekir.
- **Cassandra:** Çok yüksek yazma hızı ve çok düğüm için uygun. Ama sorgu tasarımı tabloya gömülü olmalı, `guncel_stok < eşik` gibi aralık sorguları zor. 1× ölçek için gereğinden büyük.
- **PostgreSQL:** Bu veri boyutunda tamamen yeterli olurdu. Join ve aralık sorguları güçlü. Yatay ölçeklenmesi (sharding) MongoDB kadar yerleşik değil.

## 6. Shard anahtarı

**Bu bölüm bir ölçüm değil, akıl yürütmedir.**

| Aday | Değerlendirme |
|---|---|
| `urun_id` (hashed) | Yazmaları parçalara iyi dağıtır, kardinalite 500. **Ama sıcak nokta var:** ürün 1 olayların %20,11'ini üretiyor (`docs/bolumleme.md`). Akışta stok güncellemelerinin beşte biri **tek bir belgeye** gider. Hash bunu dağıtamaz: aynı anahtar her zaman aynı parçaya düşer |
| `magaza_id` | Yalnızca 20 değer (düşük kardinalite). En fazla 20 parça olabilir, büyük mağazalar (10, 13: %10,7'şer) daha çok yük taşır |
| `olay_zamani` / `siparis_id` / `ObjectId` | **Monoton artan.** Yeni belgelerin hepsi aralığın sonuna, yani son parçaya yazılır → **tek sıcak shard**. Ayrıca `siparis_id` her üretici çalıştırmasında sıfırlanıyor (`docs/veri_sozlugu.md` §6) |
| `{magaza_id: 1, saat: 1}` (`magaza_saatlik_ciro` için) | Mağaza önekiyle sorgu tek parçaya yönlenir. Ama `saat` monoton olduğu için her mağazanın yazmaları kendi son parçasına gider |

**Öneri:**
- **`stok`** ve **`urun_satis`** için hashed `_id` (`urun_id`). Sorgu desenimiz `_id` ile nokta okuma, hashed anahtar bunu tek parçaya yönlendirir.
- **`magaza_saatlik_ciro`** için `{magaza_id: "hashed"}`.
- Ürün 1 sıcak noktası shard ile çözülmez. Akış tarafında ürün 1'in stok güncellemeleri birleştirilip (mikro-yığın başına tek `$inc`) yazılmalı. Bu, Z8'de denenecek.
- **1× ölçekte shard'a gerek yok:** Bütün koleksiyonlar < 100 kB. Shard ancak 100× ölçekte ya da yazma hızı tek düğümü aştığında düşünülmeli.

## 7. Kitin sadeleştirmeleri ve üretim

| Kitte | Sonucu | Üretimde |
|---|---|---|
| Tek düğüm, replica set yok | Düğüm durursa servis durur. Çoğaltma ve otomatik devralma yok | 3 üyeli replica set |
| Yazma onayı: tek düğümde yalnızca o düğümün onayı | Bölünmede ya da çökmede onaylanmış yazı kaybolabilir | `writeConcern: majority` |
| Kimlik doğrulama yok, TLS yok | Ağdaki herkes okuyup yazabilir | Kullanıcı/rol, TLS, ağ kısıtı |
| Yedek yok | Birim (`mongo-veri`) silinirse veri gider. Ancak toplu hattan yeniden üretilebilir (yükleyici idempotent) | Düzenli yedek ya da noktasal geri yükleme |
