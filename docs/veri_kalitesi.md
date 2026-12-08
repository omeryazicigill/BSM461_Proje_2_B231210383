# Veri kalitesi — Z10 (grup B231210383, şablon satis)

**Kodlar:**
- `analiz/veri_kalitesi.py`: Ham toplu veriyi (3.000.000 satır) ve Kafka `satislar` konusunu satır satır sayar. Toplu hattın temizleme kuralını aynen uygular ve sonucu gerçek tablolarla karşılaştırır. Çıktı: `kanit/veri_kalitesi_sayim.txt`, `analiz/cikti/z10_kusur_sayilari.csv`.
- `analiz/z10_grafikler.py`: Grafik 3 ve 4 (bilgisayarın Anaconda Python'unda çalışır). Bulgular: `analiz/cikti/bulgular_z10.txt`.
- `analiz/grafikler.py`: Grafik 1 ve 2 (Z5'te üretildi). Bulgular: `analiz/cikti/bulgular.txt`.
- Daha önceki sayım: `analiz/kirli_sayim.py` → `kanit/kirli_tekrar_sayim.txt` (2026-11-19). Bugünkü sayım bununla birebir aynı çıktı.

Bütün sayılar 2026-11-20'de bu bilgisayarda yapılan gerçek çalıştırmalardan. Her sayının yanında kaynak dosyası yazılı.

---

## 1. Kusurlar nereden geliyor? (üreticinin kuralı)

`araclar/uretici.py` kasıtlı olarak üç tür kusur ekler:

| Kusur | Kural (kod) | Varsayılan oran |
|---|---|---|
| **Eksik kayıt** | `kirlet()` satır 258–266. Olayların %0,2'sinde `olay_zamani` dışındaki alanlardan **biri** seçilir. Yarı olasılıkla anahtar **silinir** (`o.pop(alan)`, satır 263) | `--kirli-orani 0.002` |
| **Boş alan** | Aynı fonksiyon. Diğer yarıda anahtar kalır, **değeri null** olur (`o[alan] = None`, satır 265) | aynı |
| **Tekrar** | Olay **aynı baytlarla** ikinci kez yazılır: toplu satır 347, akış satır 296–297 | `--tekrar-orani 0.002` |

Bu kurala göre beklenenler: her kirli satırda tam **bir** alan bozuk, `olay_zamani` hiç bozulmaz, eksik ve boş yaklaşık yarı yarıya. Ölçüm bu üçünü de doğruladı (§2).

"Eksik" ile "boş" ayrımı yalnızca ham JSON satırında görülür. Spark ve DuckDB okurken ikisi de `null` olur. Bu yüzden sayım ham metin üzerinden yapıldı.

---

## 2. Sayımlar

### 2.1 Toplu: `s3://ham/satis/` (14 dosya, 3.000.000 satır)

Kaynak: `kanit/veri_kalitesi_sayim.txt` (16 sn sürdü).

| Alan | Eksik kayıt (anahtar yok) | Boş alan (null) | Toplam |
|---|---:|---:|---:|
| `olay_zamani` | 0 | 0 | 0 |
| `siparis_id` | 510 | 526 | 1.036 |
| `magaza_id` | 568 | 497 | 1.065 |
| `urun_id` | 539 | 485 | 1.024 |
| `adet` | 496 | 499 | 995 |
| `birim_fiyat` | 502 | 513 | 1.015 |
| `tur` | 540 | 530 | 1.070 |
| **Toplam** | **3.155** | **3.050** | **6.205 satır (%0,207)** |

| Tekrar | Sayı |
|---|---:|
| Birden çok kez geçen olay | 5.877 |
| Fazladan kopya (atılması gereken) | **5.877 (%0,196)** |
| Bir satırın en çok geçme sayısı | 2 |
| Hem kirli hem tekrar eden olay | 12 (`kanit/kirli_tekrar_sayim.txt`) |

- Üreticinin "içinde 5.877 tekrar" çıktısıyla aynı (`kanit/uretici_toplu_3m.txt`).
- 2026-11-19'daki ilk sayımla da aynı (`kanit/kirli_tekrar_sayim.txt`).

**Diğer kontroller (tekrarı ayıklanmış temiz satırlarda, ucuz olanlar):**

| Kontrol | Sonuç |
|---|---:|
| `tur` değeri `satis` / `iade` / `stok_girisi` dışında | 0 |
| `adet ≤ 0`, `birim_fiyat ≤ 0` | 0 |
| `urun_id` 1–500, `magaza_id` 1–20 dışında | 0 |
| Aynı ürüne birden çok fiyat | 0 ürün. Fiyat ürün başına sabit, bu yüzden doldurma güvenli (§3) |
| `olay_zamani` dönem dışı | Yok. 2026-11-05 … 2026-11-18, 14 gün |
| **Aynı içerik, farklı `siparis_id`** (aynı ms, mağaza, ürün, adet, fiyat, tür) | **4 grup** |

Son satır önemli. Bu 4 grup birbirinin kopyası değil, ayrı satışlar. İçerik `siparis_id` dışında birebir aynı. Tekrar ayıklama `siparis_id`'yi dışarıda bırakıp yapılsaydı bu meşru satışlar silinirdi (§4, risk 1).

### 2.2 Akış: Kafka `satislar` (6 bölüm, 69.740 mesaj)

Sayım 2026-11-20 12:15 UTC'de yapıldı. Konu, bugünkü birden çok üretici çalıştırmasını içeriyor (Z8 ve Z9 demoları). Kaynak: `kanit/veri_kalitesi_sayim.txt`.

| | Sayı |
|---|---:|
| Mesaj | 69.740 |
| Farklı mesaj (bayt) | 69.600 |
| Fazladan kopya | **140 (%0,201)** |
| Kirli mesaj (eksik + boş) | **122 (%0,175)**: eksik 71, boş 51 |
| Karantina kuralına takılan | 69: `adet` boş 27, `tur` boş 25, `urun_id` boş 17 |
| Aynı `siparis_id`, farklı içerik | **19.174 siparis_id** |
| Aynı içerik, farklı `siparis_id` | **1.066 grup** |

- Akışta tekrar ve kirli oranı toplu veriyle aynı düzeyde (%0,2). Bu beklenen sonuç, iki kipte de aynı `kirlet()` kullanılıyor.
- **19.174 siparis_id birden çok farklı olayda geçiyor.** Üretici sayacı her çalıştırmada `S000000001`'den başlatıyor (`docs/veri_sozlugu.md`: "sipariş değil, olay sayacıdır"). Tekrar ayıklama `siparis_id` ile yapılsaydı akışta yaklaşık 19 bin meşru olay silinirdi.
- **1.066 grup aynı içerikle farklı `siparis_id` taşıyor.** Üretici bir saniyelik olayları döngüde art arda üretiyor. Aynı milisaniyede, aynı popüler ürüne (Zipf, ürün 1), aynı mağazada, aynı adette iki satış olabiliyor. Bunlar meşru ayrı satışlar.

### 2.3 Akış hattında ayıklananlar (Z8 kanıtları)

| Deney | Kafka mesaj | Ayıklanan kopya | Defterde iki kez | Kayıp | Kaynak |
|---|---:|---:|---:|---:|---|
| deney-tepe (320 olay/sn × 180 sn) | 57.706 | 106 | 0 | 0 | `kanit/tekrar-etkisi.txt` |
| wm05 (geç oranı 0,05) | 15.032 | 30 | — | — | `kanit/watermark-deneyi.csv` |
| wm30 (geç oranı 0,30) | 15.027 | 23 | — | — | aynı |
| Z11-A Kafka 84 sn kesinti (40 olay/sn) | 9.619 | 19 | 0 | 0 | `kanit/kirilma-deneyi-kafka.txt` |
| Z11-C ~2.750 olay/sn | 360.678 | 678 | 0 | 0 | `kanit/kirilma-deneyi-hiz.txt` |

**Ayıklanmasaydı ne olurdu:** deney-tepe'de **51 ürünün stoğu yanlış** çıkardı. Toplam fark 631 adet, en büyük fark ürün 5'te +194 (`kanit/tekrar-etkisi.txt`).

---

## 3. Hangi kayıt silindi, düzeltildi, ayrı tutuldu?

Toplu hat (`is/toplu_is.py`) satır satır yeniden uygulandı. Sonuç gerçek tablolarla **birebir aynı** çıktı:
- `s3://islenmis/satis`: 2.991.041 satır
- `s3://islenmis/satis_karantina`: 3.082 satır

Sayım DuckDB ile yapıldı (`kanit/veri_kalitesi_sayim.txt`). Kontrol: **3.000.000 = 2.991.041 temiz + 5.877 tekrar + 3.082 karantina**.

| Kusur | Karar | Nerede (kod) | Toplu sayı | Akış sayısı (satislar) | Neden |
|---|---|---|---:|---:|---|
| Birebir tekrar (aynı bayt) | **Silindi**. İlk kopya kalır | toplu: `is/toplu_is.py:100` `dropDuplicates()` · akış: `is/akis_iskelet.py:150` ve `:164` `dropDuplicatesWithinWatermark(olay_id)`, `olay_id` = SHA-256(değer) (`:117–126`) + defter MERGE `is/stok_guncelle.py:113` | 5.877 | 140 | Kopya bir satış değil, iletim hatası. Sayılırsa stok ve ciro şişer (51 ürün yanlış, §2.3) |
| `olay_zamani`, `urun_id`, `tur` ya da `adet` boş veya eksik, ya da `tur` geçersiz | **Ayrı tutuldu: karantina**. Silinmez, ham değeriyle saklanır | toplu: `is/toplu_is.py:101–103`, yazma `:122` → `s3a://islenmis/satis_karantina/` · akış: `is/akis_iskelet.py:131` (aynı kural), `:195` → Delta `akis_karantina` | 3.082 (`tur` 1.068 · `urun_id` 1.021 · `adet` 993) | 69 | Bu alanlar olmadan olay ne stoğa ne ciroya yazılabilir. Tahmin edilemezler (hangi ürün? kaç adet? satış mı iade mi?). Saklanmaları, sonradan kaynak sistemden düzeltilebilmeleri için |
| `birim_fiyat` boş veya eksik | **Düzeltildi**: ürünün sabit fiyatıyla dolduruldu | `is/toplu_is.py:105–109` (`coalesce(birim_fiyat, urun_fiyati)`, `fiyat_dolduruldu` işareti) | 1.015 | 15 (akışta **doldurulmaz**: stoğa girer, ciroya girmez, `is/akis_iskelet.py:161`) | Fiyat ürün başına sabit (aynı ürüne birden çok fiyat: 0, §2.1). Doldurma bilgi uydurmaz. Akışta ürün fiyat tablosu yok, bu yüzden ciroya almamak daha güvenli |
| `magaza_id` boş veya eksik | **Tutuldu**. Mağaza analizlerinden (A3, A4, saatlik ciro) hariç | `is/toplu_is.py:118`, `:201` (`filter(magaza_id isNotNull)`) · akış `is/akis_iskelet.py:161` | 1.061 | 20 | Ürün, adet ve tür doğru. Stok ve ürün analizleri için geçerli bir olay. Mağaza tahmin edilemez |
| `siparis_id` boş veya eksik | **Tutuldu** | — (hiçbir analiz kullanmıyor) | 1.035 | 18 | `siparis_id` bir olay sayacı, iş anlamı yok |
| Akışta negatif stok | **Düzeltilmedi**, gösterildi | `is/stok_guncelle.py` (mutlak stok), pano `kritik` alanı | — | 53 kritik ürün, en düşük **−199** (ürün 31) | §4, risk 2 |

Toplu ve akış sayılarındaki küçük farklar şöyle açıklanıyor:
- Kirli 6.205 ile işlenen 3.082 + 1.015 + 1.061 + 1.035 = 6.193 arasındaki 12 fark: hem kirli hem tekrar olan 12 satır. Bunlar tekrar olarak silindi.
- `magaza_id` 1.065 → 1.061 ve `siparis_id` 1.036 → 1.035 farkı da aynı tekrar ayıklamasından geliyor.

---

## 4. Riskler

**Risk 1: Meşru, birebir aynı satışlar silinebilir.**
- Ayıklama "aynı bayt = aynı olay" varsayımına dayanıyor. `olay_zamani` milisaniyeli ve `siparis_id` içerdiği için tek bir üretici çalıştırması içinde iki meşru olayın baytları çakışmıyor. Kontrol: toplu veride "aynı içerik, farklı siparis_id" 4 grup var, bunlar **silinmedi**.
- Ama `siparis_id` her üretici çalıştırmasında `S000000001`'den başlıyor. Akış konusunda 19.174 siparis_id birden çok farklı olayda geçiyor.
- Bu yüzden:
  - `siparis_id` ile ayıklama **yanlış** olurdu: ~19 bin meşru olay silinirdi.
  - `siparis_id`'siz içerikle ayıklama da yanlış olurdu: 1.066 akış grubu, 4 toplu grup.
  - İki üretici aynı milisaniyede aynı içeriği aynı sayaçla üretirse, bayt ayıklaması bile meşru bir satışı silebilir. Kitte bunun olasılığı çok düşük ama sıfır değil.
- **Öneri:** Üretim sisteminde her olaya kaynakta küresel tekil bir kimlik verilmeli (UUID ya da `kasa_id + yerel sayaç`). Ayıklama o kimlikle yapılmalı.

**Risk 2: Akışta negatif stok.**
- Akış stoğu = açılış stoğu (tek dosya) + konudaki **tüm** hareketler. Konuya bugün birden çok üretici çalıştırması yazdı, açılış stoğu ise bir kez sayılıyor.
- Sonuç: Z9 demosunda 53 ürün eşiğin altında, 31'i sıfırın altında (MongoDB bsm461_canli.stok_canli, sorgu 12:20 UTC). En düşük ürün 31: −199 (`kanit/es_sorgu.txt`, `kanit/es_canli_demo.txt`).
- Toplu dönemde hiçbir ürün eksiye düşmüyor (en düşük 1.181, ürün 427, `docs/toplu_hat.md` A7).
- **Karar:** Negatif değer düzeltilmiyor, olduğu gibi gösteriliyor ve "kritik" sayılıyor. Sıfıra kırpmak hatayı saklardı. Gerçek sistemde negatif stok ya sayım hatası ya da karşılanmamış sipariş demektir. Bir uyarı ve el ile sayım tetiklemelidir.

**Risk 3: Karantina büyür ve unutulur.** Karantina silinmiyor ama kimse bakmıyorsa işe yaramaz. Öneri: Panoya "karantina satır sayısı / gün" eklemek. Oran %0,1'i aşarsa uyarı vermek (bugünkü oran: toplu %0,103, akış %0,099).

---

## 5. Grafikler ve bulgular (toplu analiz)

Grafik 1 ve 2 Z5'te üretildi (`analiz/grafikler.py`). Grafik 3 ve 4 bu adımda eklendi (`analiz/z10_grafikler.py`). Hepsi gerçek çıktılardan çizildi. Bulgular sayılardan kodla hesaplanıyor.

### Grafik 1: En çok satan 10 ürün

![Grafik 1](../analiz/cikti/grafik_1_en_cok_satan.png)

**Bulgu:**
- En çok satan ürün 1 (elektronik), 1.623.645 adetle ikinci üründen **2,16 kat** fazla satıyor.
- İlk 10 ürün, mağazası bilinen tüm satış adedinin **%53,0**'ını oluşturuyor. Talep çarpık.
- Kaynak: `analiz/cikti/a1_en_cok_satan_10_urun.csv`, `analiz/cikti/bulgular.txt`.

### Grafik 2: Mağaza başına iade oranı

![Grafik 2](../analiz/cikti/grafik_2_iade_orani.png)

**Bulgu:**
- İade oranları %4,31 (mağaza 18) ile %4,56 (mağaza 15) arasında. Genel ortalama %4,44, fark yalnızca 0,25 puan.
- Üretici kodunda iade olasılığı mağazaya bağlı değil (`uretici.py` satır 180). Bu farklar rastlantısal kabul edilmeli, mağaza sıralaması iş kararı için kullanılmamalı.
- Kaynak: `analiz/cikti/a4_magaza_iade_orani.csv`.

### Grafik 3: Ham veride kusur türleri

![Grafik 3](../analiz/cikti/grafik_3_kusur_turleri.png)

**Bulgu:**
- 3.000.000 ham satırın **6.205**'inde (%0,207) tam olarak bir alan eksik ya da boş. Ayrıca **5.877** satır (%0,196) birebir tekrar.
- Kusur alanlara neredeyse eşit dağılmış: alan başına 995–1.070. `olay_zamani` hiç bozulmamış. Eksik ve boş yarı yarıya: 3.155 / 3.050.
- Kusur tek bir alanda yoğunlaşmadığı için tek bir kural yetmiyor:
  - Kusurların yaklaşık yarısı (3.082) karantinaya gidiyor.
  - Kalanı düzeltiliyor (1.015 fiyat) ya da analize göre tutuluyor.
- Kaynak: `analiz/cikti/z10_kusur_sayilari.csv`.

### Grafik 4: Saatlik satış profili

![Grafik 4](../analiz/cikti/grafik_4_saatlik_satis.png)

**Bulgu:**
- Satış yalnızca 09:00–22:59 (Türkiye saati) arasında var.
- En yoğun saat **19:00**: 862.078 adet. En sakin saat **09:00**: 197.613 adet. Tepe / dip = **4,4 kat**.
- 18:00–20:59 arası üç saat, tüm satışların **%30,4**'ünü taşıyor. Eşit dağılsaydı bu oran %21,4 olurdu.
- 12:00'de ikinci bir tepe var: 660.012 adet.
- Akış hattının boyutlandırması ortalamaya değil bu akşam tepesine göre yapılmalı. Senaryo kartındaki "tepe = 8 × ortalama" ile birlikte düşünülmeli (`docs/kirilma_analizi.md` §C).
- Kaynak: `analiz/cikti/a6_saatlik_satis.csv`.

---

## 6. KVKK notu

İlk taslak: `docs/proje_sorulari.md` "KVKK notu". Bu bölüm o taslağı tamamlıyor.

**6.1 Hangi alanlar kişisel veri olabilir?**

- Veri setinde **müşteri kimliği yok**. Müşteri adı, numarası, telefonu, e-postası, kart bilgisi, IP adresi, kasiyer ya da çalışan bilgisi de yok. Bu, alan listesinden (`docs/veri_sozlugu.md`) ve 3 milyon satırın tamamının ayrıştırılmasından (§2) görülüyor: hiçbir satırda bu 7 alan dışında anahtar yok (`analiz/veri_kalitesi.py` "beklenmeyen alan içeren satır": toplu 0, Kafka 0).
- Tek başına hiçbir alan bir kişiyi belirlemiyor:
  - `siparis_id` bir olay sayacı, müşteriye bağlı değil.
  - `adet`, `birim_fiyat`, `tur`, `olay_zamani` işlem bilgisi.
- **Dürüst sonuç:** Bu veri seti, olduğu hâliyle KVKK anlamında kişisel veri içermiyor. Anonimleştirme zorunlu değil.

**6.2 Mağaza ve şehir düzeyi: dolaylı tanımlama riski**

- `magaza_id` + `olay_zamani` (milisaniye) + ürün + adet birlikte, belirli bir anda belirli bir kasada yapılmış tek bir işlemi gösterir. Mağazanın kamera kaydı ya da vardiya çizelgesi gibi bir dış veriyle birleşirse o anda kasada olan **çalışana** veya o işlemi yapan **müşteriye** bağlanabilir. Bu durumda veri kişisel veriye dönüşür.
- **Şehir düzeyinde toplama her zaman gizlemez:**
  - İstanbul'da tek mağaza var (mağaza 16). "İstanbul cirosu" = mağaza 16'nın cirosu.
  - Eskişehir'de 3, Antalya'da ve Kocaeli'nde 4'er mağaza var (`boyut/satis/magazalar.csv`).
- Bu yüzden raporlarda **en küçük grup ≥ 3 mağaza** kuralı önerilir. Tek mağazalı şehir, bölge düzeyinde birleştirilerek gösterilmeli.
- **Mağaza cirosu ve `birim_maliyet` ticari sırdır.** KVKK kapsamında değil ama erişim kısıtlanmalı.

**6.3 Saklama: 1095 gün (senaryo kartı, `kanit/senaryo.txt`)**

| Katman | Ne saklanıyor | Süre | Nasıl uygulanır |
|---|---|---|---|
| Ham S3 (`s3://ham/satis/`) | Olayın kendisi, ham | **1095 gün** (kart) | Tarih bölümleri (`tarih=`) gün gün silinir (`docs/depolama.md` §4). Kitte otomatik silme kurulmadı |
| Karantina | Kusurlu ham satır | **≤ 1095 gün**. Önerilen: düzeltme penceresi, ör. 90 gün | Kusurlu kayıt, ham kaydın sakladığından fazlasını saklamamalı |
| İşlenmiş Parquet ve Delta | Temiz olay | 1095 gün. Delta'da `VACUUM` ile eski sürümler de silinmeli | Delta'da silinen satır, `VACUUM` çalışana kadar eski sürümde kalır (`docs/delta_tablo.md`) |
| Kafka `satislar` | Akış tamponu | 7 gün (konu ayarı) | Kafka saklama ayarıyla otomatik |
| MongoDB ve Elasticsearch | Toplanmış sonuç (ürün, mağaza, saat) | Yeniden üretilebilir. Ayrı saklama gerekmez | İndeks / koleksiyon yeniden kurulabilir |

1095 günden sonra veri yalnızca **toplanmış** (mağaza × gün) olarak tutulmalı. Olay düzeyindeki satırlar silinmeli.

**6.4 Erişim ve panoda maskeleme / toplama**

- Kitte güvenlik **kapalı**: Elasticsearch, Kibana, MongoDB, S3 ve Kafka şifresiz ve TLS'siz (`KIT_README.md` §8). Gerçek sistemde en az şunlar gerekir:
  - Kibana ve ES'te rol tabanlı erişim. "Mağaza müdürü" rolü yalnızca kendi `magaza_id`'sini görür (ES belge düzeyi güvenlik ya da alan filtresi).
  - S3'te ham ve karantina kovalarına yalnızca veri mühendisi erişir. Analistler işlenmiş katmanı okur.
  - Erişim günlüğü: kim, hangi veriye, ne zaman.
- **Pano zaten toplanmış veri gösteriyor** (Z9, `docs/pano.md`):
  - En ince kırılım **mağaza × saat**. Tek bir işlem panoda hiç görünmüyor. ES'e olay düzeyinde satır yazılmıyor.
  - Ürün listeleri ürün kimliğiyle, toplam adetle gösteriliyor.
- **Öneri:** Saatlik panelde olay sayısı 5'in altındaki mağaza × saat kovaları gizlenmeli ya da "<5" olarak gösterilmeli. Tek işlemlik bir kova dolaylı tanımlamaya en açık yer. Bugün dönem içinde bu tür kova yok: 3.920 mağaza × saat kovasının en küçüğü 104 olay içeriyor, 5'in altında olan 0 (DuckDB, `s3://islenmis/satis`, 2026-11-20). Ama gece ya da açılış saatlerinde ortaya çıkabilir.
- Veride ileride bir müşteri alanı olursa:
  - Kimlik, işlemeden önce **tuzlu özetle takma adlandırılır**.
  - Doğrudan tanımlayıcılar ham katmana hiç yazılmaz.
  - Yalnızca soruların gerektirdiği alanlar işlenir (amaçla sınırlılık).
