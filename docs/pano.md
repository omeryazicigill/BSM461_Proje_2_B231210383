# Pano — Z9 (Elasticsearch + Kibana, "Satış ve Stok Takibi")

**Kodlar ve dosyalar:**
- `pano/indeksler/*.json`: 4 indeksin ayarı ve eşlemesi (mapping).
- `analiz/es_aktar.py`: MongoDB + S3 Parquet → Elasticsearch eşitlemesi (`--dongu N` ile N saniyede bir).
- `pano/pano_olustur.py`: Veri görünümleri, 8 görsel ve panoyu saved objects API ile kurar, dışa aktarır.
- `pano/kibana_pano.ndjson`: Panonun dışa aktarımı (14 nesne). Başka bir Kibana'ya `Stack Management → Saved objects → Import` ya da `POST /api/saved_objects/_import` ile yüklenir.
- Kanıtlar: `kanit/es_kurulum.txt`, `kanit/es_aktarim.txt`, `kanit/es_canli_demo.txt`, `kanit/es_sorgu.txt`, `kanit/kibana-pano-tam.png`, `kanit/kibana-pano-akis.png`.

Sürümler: Elasticsearch 8.15.3 ve Kibana 8.15.3 (tek düğüm, `xpack.security.enabled: false`, ES yığını `-Xms768m -Xmx768m`; kitin `docker-compose.yml` ayarları, değiştirilmedi).
Bütün sayılar 2026-11-20'de bu bilgisayarda yapılan gerçek çalıştırmalardan.

---

## 1. Veri akışı

```
TOPLU (05–18 Kasım)                                     AKIŞ (canlı)
S3 ham CSV ─ Spark toplu iş (Z5) ─▶ s3://islenmis/satis/   uretici.py ─▶ Kafka "satislar" (6 bölüm)
        │                         (temiz Parquet)                         │
        └─▶ MongoDB bsm461 (Z6):          │                Spark Structured Streaming (Z8, tetik 30 sn)
            urun_satis, magaza_satis,     │                  ├─▶ Delta tabloları
            stok                          │                  └─▶ MongoDB stok_canli, kritik_stok,
                 │                        │                      magaza_saatlik_ciro (replace _id)
                 ▼                        ▼ DuckDB (mağaza × saat)            │
           ┌────────────── analiz/es_aktar.py (--dongu 30) ◀─────────────────┘
           │  _id = "<kaynak>|<anahtar>" → bulk index (upsert), kaynak = toplu | akis
           ▼
   Elasticsearch: satis_stok · satis_magaza_saatlik · satis_urun_ozet · satis_magaza_ozet
           ▼  (refresh_interval 5 sn)
   Kibana "Satış ve Stok Takibi" (otomatik yenileme 30 sn)
```

- **Toplu kısım** bir kez yazılır (dönem kapandı, değişmez). `satis_magaza_saatlik`'in toplu belgeleri MongoDB'de olmadığı için Spark'ın yazdığı temiz Parquet'ten DuckDB ile hesaplanır: `tur = 'satis'` → brüt ciro ve satış adedi, `tur = 'iade'` → iade tutarı ve adedi, net = brüt − iade. Tanımlar akış hattıyla aynı.
- **Saat dilimi: UTC.** DuckDB'de `SET TimeZone='UTC'` ile `date_trunc('hour', olay_zamani)`. Akış işi `spark.sql.session.timeZone = UTC`. ES'e `...Z` ekiyle yazılır. Kibana saatleri **tarayıcının saat diliminde** gösterir (bu bilgisayarda Türkiye, UTC+3). Ekran görüntüsünde "14:00" görünen kova `11:00Z` kovasıdır.
- **Akış kısmı** her turda yeniden okunur. Spark MongoDB'ye mutlak değer yazar (birikmiş fark değil), `es_aktar` de aynı belgeyi aynı `_id` ile üzerine yazar. Bu yüzden eşitleme kaç kez çalışırsa çalışsın belge sayısı değişmez. Kanıt: `kanit/es_aktarim.txt` (iki çalıştırma, aynı sayılar) ve `kanit/es_canli_demo.txt` (10 tur).

### Neden Kibana MongoDB'yi doğrudan okumuyor da ES'e eşitliyoruz?

1. **Kibana yalnızca Elasticsearch okur.** Kibana'nın MongoDB bağlayıcısı yok. Panonun her görseli ES sorgusu (terms, sum, date_histogram, filters) ya da ES üzerinde çalışan Vega'dır.
2. **İşlem verisi ile pano yükü ayrılır.** MongoDB akış işinin yazdığı işlem deposudur. 30 sn'de bir yenilenen, birden çok kişinin açtığı bir pano bu yükü ES'e taşır. Eşitleme betiği MongoDB'yi 30 sn'de bir **bir kez** okur. Kaç pano açık olursa olsun bu değişmez.
3. **Toplamalar ES'te ucuzdur.** Tüm görseller `doc_values` üzerinde toplama yapar. Ölçülen süre `kanit/es_sorgu.txt` içinde (arama 3 ms, toplama 1 ms).
4. **ES yeniden kurulabilir bir izdüşümdür.** Asıl kaynak MongoDB ve S3'tür. İndeks silinse bile `es_aktar.py` ile birkaç saniyede yeniden dolar (toplu + akış 5.429 belge, ~0,4 sn).

**Bedeli:** Veri iki yerde durur (çift kopya). Panodaki değer en kötü durumda yaklaşık 30 (Spark tetiği) + 30 (eşitleme) + 5 (ES refresh) + 30 (Kibana yenileme) ≈ **95 sn** geride kalır. ES ve Kibana birlikte ~2 GiB bellek kullanır (§5).

---

## 2. İndeksler ve eşlemeler

| İndeks | Belge = | `_id` | Toplu / akış belge sayısı (demodan sonra) |
|---|---|---|---|
| `satis_stok` | bir ürünün stok durumu | `toplu\|<urun_id>`, `akis\|<urun_id>` | 500 / 500 |
| `satis_magaza_saatlik` | bir mağazanın bir saatlik cirosu | `<kaynak>\|<magaza_id>\|<saat>` | 3.920 / 62 |
| `satis_urun_ozet` | bir ürünün 14 günlük satış özeti | `toplu\|<urun_id>` | 500 / – |
| `satis_magaza_ozet` | bir mağazanın 14 günlük özeti | `toplu\|<magaza_id>` | 20 / – |

Ortak kararlar:
- **`dynamic: strict`.** Eşlemede olmayan bir alan gelirse ES belgeyi reddeder. `es_aktar` hata sayısını yazar (`hata 0`). Böylece yanlış yazılmış bir alan adı sessizce yeni bir alan açamaz ve Kibana'nın alan listesi sabit kalır. Yeni alan eklemek bilinçli bir eşleme değişikliği gerektirir.
- **1 birincil bölüm (shard), 0 kopya (replica).** Küme tek düğümlüdür. Kopya aynı düğüme yerleşemez, atanmamış kalır ve küme `yellow` olur. Tüm veri ~1,2 MB'tır (önerilen bölüm boyutu onlarca GB). Birden çok bölüm burada yalnızca ek yük getirir.
- **`refresh_interval: 5s`.** Varsayılan 1 sn yerine 5 sn seçildi. Pano zaten 30 sn'de bir yenileniyor, daha seyrek refresh daha az segment demektir.
- **Kimlikler ve kategoriler `keyword`** (`kaynak`, `kategori`, `marka`, `sehir`, `magaza_adi`, `urun_adi`). Hepsi `terms` toplamasında ve filtrede kullanılır, tam metin aramaya gerek yok. Sayısal kimlikler (`urun_id`, `magaza_id`) `integer` tutuldu. `term` sorgusu ve sıralama çalışır.
- **Para `double`** (`ciro`, `brut_ciro`, `net_ciro`, `iade_tutari`). Değerler kaynakta 2 basamağa yuvarlanır. Toplamlar MongoDB ve DuckDB toplamlarıyla kuruşu kuruşuna aynı (`kanit/es_sorgu.txt`, çapraz kontrol: net 9.005.700.755,29). `scaled_float` da düşünüldü ama `double` yeterli ve hatasız çıktı.
- **Adetler `long`/`integer`.** `guncel_stok` `long` ve **negatif olabilir** (akışta olabiliyor, §5).
- **Zaman alanları `date`.** `saat` saatlik kovanın başlangıcıdır (UTC). `guncelleme_zamani` verinin ne zaman tazelendiğini gösterir, panoda "son güncelleme" sütununda görünür.
- **`kaynak` alanı (`toplu` | `akis`)** ve tek indeks. İki kaynağı ayrı indekslere koymak yerine aynı eşlemeyi paylaşıp bir alanla ayırdık. Böylece bir görsel ikisini yan yana gösterebilir ("Toplam ciro", "İade oranı"). Filtreyle de yalnızca biri seçilebilir (`kaynak : akis`, `kanit/kibana-pano-akis.png`).
- **Ek alanlar** (`net_hareket`, `hareket_sayisi`, `gecikme_sn`, `kesin`, `olay_sayisi`, `iade_tutari`, `net_ciro_m2`, `donem_bas/bit`...) zorunlu alan listesine ek olarak saklanır. `kesin = false` ciro kovası henüz watermark'ı geçmemiş geçici değerdir (Z8). `gecikme_sn` stok uyarısının olaydan ne kadar sonra yazıldığını gösterir.

---

## 3. Paneller

Pano: `http://localhost:5601/app/dashboards#/view/satis-ve-stok-takibi` · varsayılan zaman aralığı **son 3 gün** · otomatik yenileme **30 sn** (panoyla kaydedildi, `refreshInterval: {pause: false, value: 30000}`).

Zaman seçicisi yalnızca saatlik çizgi grafiğini etkiler. Diğer görseller ya zaman alanı olmayan veri görünümünü kullanır ya da indeksin kendisinde zaman alanı yoktur. Sebebi: 1 saatlik kovalı çizgi grafiği 14 günü (336 kova) Kibana'nın varsayılan 100 kova sınırını aşmadan gösteremez. Bu yüzden pano 3 günle açılıyor. "Toplam ciro" ise seçilen aralıktan bağımsız olarak tüm dönemi göstermeli.

| # | Görsel | Index (veri görünümü) | Alan / toplama | Kaynak | Güncelleme sıklığı |
|---|---|---|---|---|---|
| 1 | Toplam ciro (metric) | `satis_magaza_saatlik` (zamansız görünüm) | `sum(net_ciro)`, `sum(brut_ciro)`, `terms(kaynak)` | toplu: S3 Parquet → DuckDB · akış: Mongo `magaza_saatlik_ciro` | toplu bir kez · akış ≤ ~95 sn |
| 2 | Mağaza başına saatlik net ciro (çizgi) | `satis_magaza_saatlik` (zaman alanı `saat`) | `date_histogram(saat, 1h)` × `sum(net_ciro)` × `terms(magaza_id, 20)` | aynı | aynı |
| 3 | Kritik stoktaki ürünler (tablo) | `satis_stok` | sorgu `kritik : true` · `terms(kaynak)` → `terms(urun_id, 100)` · `min(guncel_stok)`, `max(kritik_esik)`, `max(guncelleme_zamani)`. En düşük stok üstte | toplu: Mongo `bsm461.stok` · akış: Mongo `stok_canli` | akış ≤ ~95 sn |
| 3b | Kritik ürün sayısı (metric) | `satis_stok` | `filters`: `kaynak:toplu and kritik:true`, `kaynak:akis and kritik:true` → `count`. Toplu tarafta 0 satır olduğunu **açıkça "0" olarak** gösterir. Tablo boş kovayı göstermez | aynı | aynı |
| 4 | En çok satan 10 ürün (yatay çubuk) | `satis_urun_ozet` | `terms(urun_adi, 10)` sıralama `sum(toplam_adet)` | Mongo `bsm461.urun_satis` | bir kez (dönem kapalı) |
| 5 | En çok iade edilen 10 ürün (yatay çubuk) | `satis_urun_ozet` | `terms(urun_adi, 10)` sıralama `sum(iade_adet)` | aynı | bir kez |
| 6 | Mağaza bazlı satış karşılaştırması (çubuk) | `satis_magaza_ozet` | `terms(magaza_adi, 20)` sıralama `sum(net_ciro)` | Mongo `bsm461.magaza_satis` | bir kez |
| 7 | İade oranı (Vega-Lite) | `satis_magaza_saatlik` (Vega kendi sorgusunu yapar) | `terms(kaynak)` → `terms(magaza_id)` → `sum(iade_adet)`, `sum(satis_adet)`. Oran = Σ iade adet / Σ satış adet. Kesikli çizgi kaynağın genel oranı (`joinaggregate`) | toplu + akış | Kibana yenilemesinde |

Klasik görseller iki toplamın oranını hesaplayamadığı için İade oranı Vega-Lite ile yapıldı. Oran adetten hesaplanır. Toplu işteki (`toplu_is.py`: `iade_adet / satilan_adet`) ve MongoDB'deki `iade_orani` tanımıyla aynıdır. Çapraz kontrol: toplu genel oran ES'te 0,0444, `satis_magaza_ozet` toplamından da 0,0444.

### Ekran görüntüleri (headless Chrome, gerçek pano)

Tüm pano, son 3 gün (toplu + akış):

![Satış ve Stok Takibi — tüm pano](../kanit/kibana-pano-tam.png)

Aynı pano, sorgu çubuğunda `kaynak : akis`, son 6 saat. Yalnızca canlı akış verisi kalır. Ürün ve mağaza özetleri yalnızca toplu kaynaktan geldiği için bu filtrede "No results found" görünür. Bu doğru sonuç:

![Satış ve Stok Takibi — yalnızca akış](../kanit/kibana-pano-akis.png)

Görüntülerden okunan değerler (demodan sonra):
- Toplam net ciro: toplu **9.005.700.755,29**, akış **210.310.294,92**. Brüt: 9.425.134.101,49 / 219.513.971,72.
- Kritik ürün: toplu **0** (18 Kasım sonu stokta eşiğin altında ürün yok, MongoDB'de de `$expr: guncel_stok < kritik_esik` → 0). Akış **53**. En düşük: ürün 31 (−199), 48 (−169), 117 (−130).
- İade oranı: toplu **%4,44**, akış **%4,22**.

---

## 4. Canlı demo (2026-11-20, 11:28–11:34 UTC)

Ayrıntı: `kanit/es_canli_demo.txt`. Üç süreç aynı anda çalıştı:

1. `spark-submit --conf spark.jars.packages=<README'deki tam liste> is/akis_iskelet.py --sablon satis --cikti tam --etiket pano --mongo-db bsm461_canli --sure 330`
2. `uretici.py --grup B231210383 --sablon satis --hiz 50 --sure 240` → **12.000 olay**
3. `es_aktar.py --yalniz-akis --akis-db bsm461_canli --dongu 30` → **10 tur**, her tur 0,0–0,1 sn, hata 0

| | Önce (11:27:58Z) | Sonra (11:34:54Z) |
|---|---|---|
| `satis_stok` akış | 449 belge, son güncelleme 09:11:08Z (Z8 deneyi) | **500** belge, son güncelleme **11:33:00Z**, 53 kritik |
| `satis_magaza_saatlik` akış | 40 belge, son güncelleme 09:11:08Z | **62** belge, son güncelleme **11:33:02Z**, Σ net 210.310.294,92 |
| toplu belgeler | 500 / 3.920 / 500 / 20 | değişmedi |

Notlar:
- Demodan önceki 489 akış belgesi, Z8 yeniden başlatma deneyinin ayrı konusundan (`deney-yb`, MongoDB `bsm461_deney`) gelmişti. Asıl `satislar` konusuyla karışmasın diye demo **ayrı bir MongoDB veritabanına** (`bsm461_canli`) ve ayrı bir checkpoint'e (`--etiket pano`) yazdı. Eski akış belgeleri ES'ten `_delete_by_query kaynak:akis` ile silindi. MongoDB `bsm461_deney`'e dokunulmadı, `es_aktar.py --akis-db bsm461_deney` ile geri yüklenebilir. Asıl hattın checkpoint'i ve Delta tabloları da değişmedi.
- Akış belge sayısı her turda 500 + 62'de sabit kaldı. Değişen değerler ve `guncelleme_zamani`. Belge yalnızca yeni bir mağaza-saat kovası açılınca artıyor: 40 → 60 → 62.
- Üç süreç de temiz durdu: Spark `--sure` dolunca "süre doldu, sorgular durduruldu", üretici "toplam 12.000 olay" yazdı. `es_aktar` ilk denemede SIGINT ile Traceback basarak çıktı. Betiğe bekleme sırasında Ctrl+C yakalama eklendi, sonraki çalıştırma "durduruldu (2 tur)" yazarak çıktı.

---

## 5. Sınırlar

**Bellek (docker stats, demodan sonra, Spark işi kapalıyken; Docker'a ayrılan 7,75 GiB):**

| Kapsayıcı | Bellek |
|---|---|
| bsm461-es | 1,425 GiB (yığın 768 MiB + Lucene/JVM yerel bellek) |
| bsm461-kibana | 665,6 MiB |
| bsm461-kafka | 669 MiB |
| bsm461-s3 | 508,3 MiB |
| bsm461-araclar | 189,2 MiB |
| bsm461-mongo | 117,2 MiB |
| bsm461-spark (boşta) | 12,9 MiB |
| **toplam** | **≈ 3,5 GiB** |

İlk açılışta (`kanit/es_kurulum.txt`) ES 1,228 GiB, Kibana 677,4 MiB. **ES ve Kibana birlikte ~2,1 GiB**, yani 7,75 GiB'ın %27'si. Bu, pano için yığının geri kalanının toplamından fazla. Spark akış işi (sürücü 1 GiB) demo sırasında bunlarla birlikte çalıştı ve sorun çıkmadı. Ancak **demo sırasında docker stats alınmadı**, o anki tepe bellek ölçülmedi. Kurulumda ES/Kibana açılırken Spark çalıştırılmadı.

Diğer sınırlar:
- **Akış stoğu negatif olabiliyor.** Akış işi stoğu açılış stoğu + `satislar` konusundaki **tüm** hareketlerin toplamı olarak hesaplar. Yeni checkpoint baştan okudu: önceki çalıştırmalardan 57.714 kayıt + demodaki 12.000 olay. Konuya bugün birden çok üretici çalıştırması yazdı, açılış stoğu ise tek. Bu yüzden çok satan ürünlerde stok eşiğin altına, sıfırın da altına iner (ürün 31: −199). Bu bir pano hatası değil. Veri kaynağının (tek açılış stoğu, çok kez çalıştırılan üretici) gerçek sonucu. Gerçek bir sistemde stok girişi (`tur = 'stok_giris'` vb.) bunu dengelerdi.
- **Silinen kaynak belgeleri ES'te kalır.** `es_aktar` yalnızca ekler ya da üzerine yazar. MongoDB'den silinen bir belge ES'ten silinmez. Bu demoda elle `_delete_by_query` gerekti. Çözüm: her turda kaynakta olmayan `_id`'leri silmek ya da indeks takma adı (alias) ile yeni indekse yazıp atomik geçiş.
- **Saatlik çizgide boşluk birleşiyor.** Toplu dönem 18 Kasım 20:00Z'de bitiyor, akış 20 Kasım sabahı başlıyor. Arada veri yok, ama klasik çizgi grafiği iki noktayı düz çizgiyle bağlıyor (`min_doc_count: 0` denendi, yine birleştiriyor). Okurken o aralıkta satış olduğu sanılmamalı. Geceleri (mağazalar kapalı) de çizgi düşük değerlerle birleşiyor.
- **Vega paneli sorgu çubuğunu ve zaman seçicisini izlemiyor.** Sorgu sabit, her zaman tüm dönemi gösterir. `kaynak : akis` filtresinde de iki kaynağı göstermeye devam eder (ikinci görüntü).
- **Ürün adı yok.** Üreticinin `urunler.csv` dosyasında ad sütunu yok (`urun_id, kategori, marka, birim_maliyet`). Panoda "ürün N" görünür. En çok satan ve en çok iade edilen listelerin ikisinde de ürün 1–10 çıkıyor: üretici ürünleri Zipf dağılımıyla seçiyor (`araclar/uretici.py` `zipf_secici`: küçük numaralar çok daha sık), iade adedi de satılan adetle orantılı.
- **Güvenlik kapalı** (`xpack.security.enabled: false`, kitin yerel ayarı). Kibana'nın "Your data is not secure" ve kullanım verisi bildirimleri ekran görüntülerinde görünüyor. Bunları kapatmak Kibana ayarı değiştirmek olacağı için dokunulmadı.
- **Tek düğüm, kopya yok.** ES kapsayıcısının diski giderse indeksler gider. Bu kabul edilebilir, çünkü ES türetilmiş bir izdüşüm ve `es_aktar.py` ile yeniden kurulur.
- **Gecikme.** Panodaki akış değeri en kötü ~95 sn geride kalabilir (§1). Senaryo kartının "uyarı ≤ 120 sn" şartı Spark → MongoDB uyarısı için ölçülmüştü (Z8). Panodaki görünüm buna ~65 sn daha ekleyebilir.

---

## 6. Yeniden çalıştırma

```bash
docker compose --profile servis --profile arama --profile pano up -d
```

```bash
docker compose exec araclar python analiz/es_aktar.py                       # indeksleri kurar + toplu + akış (bsm461_deney)
```

```bash
docker compose exec araclar python analiz/es_aktar.py --yalniz-akis --akis-db bsm461_canli --dongu 30   # canlı
```

```bash
python3 pano/pano_olustur.py                                                # panoyu kurar, pano/kibana_pano.ndjson'a aktarır
```

```bash
docker compose --profile arama --profile pano stop kibana elasticsearch     # bellek geri gelsin (verisi silinmez)
```
