<!--
  BSM461_Proje_2_B231210383 — sunum kaynağı (Markdown).
  Her "## " başlığı bir slayttır. PDF: ./calistir.sh pdf  →  teslim_taslak/BSM461_Proje_2_B231210383_sunum.pdf
  Bütün sayılar docs/rapor.md'den alındı (rapor sayıları analiz/rapor_sayi_kontrol.py ile denetlendi).
  Yönerge Bölüm 5: ilk slayt doldurulmuş omurga şeması.
-->

## Mimari: satış ve stok takibi {.kapak}

![](../kanit/mimari.png)

**BSM461 Büyük Veri · Proje 2** · Grup **B231210383** · Şube 2 · Şablon **satis** (bir mağaza zinciri)

Kadir Duyan · Metehan Köse · Ömer Yazıcıgil

## Senaryo kartı ve dört soru

| Kart koşulu | Değer |
|---|---|
| Ortalama hız / tepe | 40 olay/sn · en yoğun saatte 8 kat |
| Uyarı süresi | akış sorusunun cevabı en geç 120 sn |
| Geç veri / kayıp sınırı | %5'i en fazla 30 dk geç · atılan ≤ %1 |
| Saklama / servis | 1095 gün · p99 ≤ 200 ms |

- **Akış-1:** Hangi ürünlerin stoğu kritik eşiğin (20 adet) altında?
- **Akış-2:** Mağaza başına saatlik ciro (brüt, iade, net)
- **Toplu-1:** En çok satan ürünler, kategori ve marka kırılımı
- **Toplu-2:** Ürün ve mağaza başına iade oranı

## Ölçek ve eşik (Z1)

| | 1× | 10× | 100× |
|---|---|---|---|
| Tepe hız (hesap) | 320 olay/sn | 3.200 olay/sn | 32.000 olay/sn |
| 1095 gün ham JSON (hesap) | 0,584 TB | 5,84 TB | 58,4 TB |
| 1095 gün Parquet zstd (hesap) | 37,6 GB | 376 GB | 3,76 TB |

- Ölçülen olay boyutu **154,33 bayt**; Kafka, akış ve servis **tepeye**, depolama **ortalamaya** göre
- Tek tüketici 17.946 mesaj/sn, Spark akışı 25.211 satır/sn işledi → 1× tek makineye sığıyor
- Yine de **dağıtık**: 1095 gün saklama birden çok kopya ister; 10× ve 100× hacim tek makineyi aşıyor

## Depolama: JSON, Parquet, S3, Delta (Z2, Z4, Z7)

| 3.000.000 satır | Boyut | JSON'a göre | Tam tarama |
|---|---|---|---|
| JSON (JSONL) | 462.961.210 B | 1× | 0,79 sn |
| Parquet snappy | 55.434.184 B | 8,35× küçük | 0,26 sn |
| **Parquet zstd** | **29.785.987 B** | **15,54× küçük** | **0,14 sn** |

- S3 düzeni `tarih=` bölümlü: 14 dosya. `urun_id` ile bölümleyince **7.014** küçük dosya, yazma 4,5 → 68,7 sn
- **Delta:** `kill -9` ile kesilen overwrite'tan sonra 2.991.041 satır sağlam okundu; düz Parquet okunamaz kaldı, eski veri de kayboldu
- Zaman yolculuğu: `RESTORE TO VERSION AS OF 0` hatalı yüklemeyi geri aldı (3.173.450 → 2.991.041)

## Bölümleme ve sıcak nokta (Z3)

| Aday (8 kova) | En büyük anahtarın payı | En dolu ÷ ortalama |
|---|---|---|
| `urun_id` | **%20,11** (ürün 1) | 2,16 |
| `tur` | %89,95 | 7,52 |
| `(tarih, magaza_id)` | %1,12 | **1,15** |

- **Sıcak nokta:** ürün 1 verinin beşte biri; Kafka anahtarı `urun_id` olduğu için hep aynı bölüme gider
- Kafka **6 bölüm**: en dolu bölümün payı 3 bölümde %41,21, 6 bölümde %27,59
- Karar: S3/Delta için `tarih`, Kafka için `urun_id` (ürün başına sıra korunur); CAP'te Kafka'da tutarlılık (`min.insync.replicas=2` önerisi)

## Toplu hat: Spark (Z5)

- Ham **3.000.000** → tekrar 5.877 → karantina 3.082 → temiz **2.991.041** satır
- Sonuçlar DuckDB ile bağımsız kodla yeniden hesaplandı: **6 / 6 kontrol eşleşti**
- Fiziksel plan: 4 shuffle (Exchange), 2 yayın join'i, SortMergeJoin yok
- **Önbellek:** temiz veri 7 analizde ve 2 yazmada kullanılıyor; tek değişen `--onbellek` bayrağı

| İşin tamamı | 1. | 2. | 3. | Ortalama |
|---|---|---|---|---|
| Önbellek kapalı | 102,7 sn | 101,2 sn | 96,5 sn | **100,1 sn** |
| Önbellek açık | 29,0 sn | 28,8 sn | 33,0 sn | **30,3 sn** |

**3,31 kat hızlanma** (hesap). Spark UI ekranları: `kanit/spark-ui-*.png`

## Akış hattı: Kafka + Structured Streaming (Z8)

- **Tekrar ayıklama:** `olay_id = SHA-256(mesaj baytları)`; ayıklanan kopya = Kafka'daki fazladan kopya (tepe 106 / 106)
- **Watermark ciro için W = 25 dk**; stok ayıklaması Kafka zamanında (geç olay atılmaz)

| Geç oranı | W | Atılan | Kart (≤ %1) |
|---|---|---|---|
| %5 (kart) | **25 dk** | **%0,60** | ✅ |
| %5 | 2 dk (kit varsayılanı) | %4,18 | ❌ |
| %30 | 25 dk | %3,67 | ❌ |

- Stok uyarısı tepe yükte en çok **37,0 sn** (sınır 120 sn)
- **Yeniden başlatma** (`kill -9`): 18.036 mesaj, kayıp 0, iki kez 0, stok toplamı 132.621 = 132.621

## Servis deposu ve pano (Z6, Z9)

:::::: {.iki}
![](../kanit/kibana-pano-tam.png){.dik}

::: {.yan}
- **MongoDB 7.0.48:** en büyük p99 **0,158 ms** (sınır 200 ms)
- `_id` ile `ReplaceOne` → ikinci yüklemede eklenen 0
- **Elasticsearch + Kibana 8.15.3:** `es_aktar.py` 30 sn'de bir MongoDB'yi 4 indekse taşıyor
- Pano: 8 görsel, toplu + akış; kritik ürün akışta 53
- Panodaki akış değeri en kötü ~95 sn geride (hesap)
:::
::::::

## Veri kalitesi ve KVKK (Z10)

![](../analiz/cikti/grafik_4_saatlik_satis.png){.orta}

- **Bulgu:** en yoğun saat 19:00 (862.078 adet), en sakin 09:00 (197.613); 18:00–20:59 satışların %30,4'ü → akış tepeye göre boyutlanmalı
- Kirli veri: zorunlu alanı boş 3.082 satır **karantinada**, `birim_fiyat` 1.015 satırda düzeltildi
- **KVKK:** müşteri kimliği yok; ama mağaza + milisaniyeli zaman dolaylı tanımlamaya açık → küçük grup ≥ 3 mağaza

## Bu sistem nerede kırılır? (Z11) {.kirilma}

![](../kanit/kirilma-deneyi.png){.genis}

| Deney | Ne oldu? |
|---|---|
| **A · Kafka 84 sn durdu** | İş çökmedi, yığın 78,3 sn bekledi; kayıp 0, iki kez 0. 5 dk'dan uzun kesintide üretici tamponu sessizce kaybolur |
| **B · S3 86 sn durdu** | Spark hata vermeden 103,0 sn bekledi; DuckDB 0,1 sn'de hata verdi |
| **C · ~2.750 olay/sn** | Spark kırılmadı (en uzun yığın 6,8 sn); konu yokken başlayan iş **çöktü** |

## Kırılmalardan çıkan dersler

- **D · Geç veri %30:** kayıp %3,67 → kart sınırı aşıldı. Çözüm: geç olayları ayrı düzeltme akışına yazmak
- **E · Aynı satış tekrar:** ayıklama her deneyde tam çalıştı; risk meşru, bayt bayt aynı iki satış
- **F · Kafka verisi `/tmp`'deydi** (kitin özgün ayarı): kapsayıcı yeniden oluşunca konular siliniyordu → düzeltildi
- Denenmeyenler açıkça yazıldı: ağ bölünmesi, 5 dk'dan uzun Kafka kesintisi, akış sırasında S3 kesintisi

## Yapay zekâ kullanım beyanı (Z12)

- **Claude (Anthropic) — Claude Code:** veri ve kit incelemesi, kurulum, kodlar (`is/`, `analiz/`, `pano/`), deneylerin çalıştırılması, belgeler ve rapor taslağı
- **İnsan denetimi:** Omer her aşamayı inceledi ve onayladı
- Yapay zekânın ürettiği her sayı bir kanıt dosyasına bağlı ve `analiz/rapor_sayi_kontrol.py` ile denetlendi: **588 sayı, bulunamayan 0**
- ⚠️ EKSİK: grubun kullandığı diğer araçlar ve grubun yapay zekâ payı

## Özet: üç bulgu

1. **Watermark kartın kayıp sınırını belirliyor.** W = 2 dk → %4,18 kayıp; W = 25 dk → %0,60 (sınır %1)
2. **Delta Lake yarıda kalan yazmayı görünmez yapıyor**, düz Parquet yapamıyor: Delta 2.991.041 satırı korudu, Parquet okunamadı
3. **Uçtan uca "etkin tam bir kez" ölçüldü:** `kill -9`, 84 sn Kafka kesintisi ve ~2.750 olay/sn yükte kayıp 0, iki kez 0, stok farkı 0

Depo: github.com/omeryazicigill/BSM461_Proje_2_B231210383 · Çalıştırma: `./calistir.sh yardim`
