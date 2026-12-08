# Depolama — Z2 (dosya biçimi) ve Z4 (nesne deposu)

Grup B231210383, şablon satis.

Bütün sayılar bu bilgisayardaki gerçek çalıştırmalardan alındı (2026-11-19). Ham çıktılar `kanit/` klasöründe, her ölçüm `kanit/olcumler.csv` dosyasında.

**Ortam:**
- Apple M5 bilgisayar.
- Docker'a ayrılan kaynak: 10 CPU, 7,7 GiB bellek.
- Spark `local[*]` modunda, sürücü belleği 1 GB.
- S3 tek düğümlü SeaweedFS. Spark ve S3 aynı bilgisayarda çalışıyor, yani ağ gecikmesi yok denecek kadar az.

## 1. Veri üretimi

```
docker compose exec araclar python araclar/uretici.py --grup B231210383 --sablon satis --toplu 3000000 --gun 14
```

| Ölçüm | Değer | Kaynak |
|---|---|---|
| Üretilen satır | 3.000.000 (içinde 5.877 tekrar) | `kanit/uretici_toplu_3m.txt` |
| Gün | 14 (2026-11-05 … 2026-11-18) | aynı |
| Süre | 17,65 sn (`time -p`, real) | aynı |
| Başlangıç stoku | `s3://ham/satis_baslangic_stok.csv`: 500 satır, başlık `urun_id,baslangic_stok`, 3.759 bayt | `kanit/s3_ham_duzen.txt` |
| Boyut tabloları | `urunler.csv`: 500 satır (`urun_id,kategori,marka,birim_maliyet`), 13.770 bayt · `magazalar.csv`: 20 satır (`magaza_id,sehir,metrekare`), 320 bayt | aynı |

Bu üretim, Adım 3'teki 20.000 satırlık geçici örneği sildi ve yerine yenisini yazdı. Bu davranış kitin tasarımında var (`uretici.py` satır 326–329).

## 2. Ham JSON — S3 dizin düzeni

```
s3://ham/
├── satis_baslangic_stok.csv
├── boyut/satis/urunler.csv · magazalar.csv
└── satis/tarih=YYYY-MM-DD/parca-<8 hex>.jsonl     ← her gün için 1 dosya (JSON Lines)
```

| | Değer |
|---|---|
| Nesne sayısı | 14 (her gün için 1) |
| Toplam | **462.961.210 bayt (463,0 MB)**, 3.000.000 satır |
| Satır başına | 154,32 bayt (Adım 3'teki küçük örnekte 154,33 bayttı) |
| Günlük dosya | En küçük 25,4 MB (164.634 satır) · en büyük 48,0 MB (310.975 satır) |

Günlere göre fark, grubun gün ağırlığından geliyor. Pazartesi'den Pazar'a ağırlıklar şöyle: `[0.9, 1.0, 1.0, 1.0, 1.7, 1.5, 1.1]`. En yoğun gün Cuma: 06.11 ve 13.11, ikisinde de 310.975 satır.

**`tarih=` klasör adı Hive tarzıdır.** Spark ve DuckDB bu adı okuyup `tarih` sütunu oluşturur. Bir sorguda `tarih = …` filtresi varsa, motor başka günlerin dosyalarını hiç açmaz (bölüm budama).

## 3. JSON ile Parquet karşılaştırması

Ölçüm betiği: `is/depolama_olcum.py`, çıktısı `kanit/depolama_olcum.txt`.

**Nasıl ölçüldü?**
- Aynı 3.000.000 ham satır **temizlenmeden** (tekrarlar ve kirli kayıtlar dahil, karşılaştırma adil olsun diye), elle verilen şemayla okundu.
- Veri `tarih`'e bölümlü Parquet olarak üç sıkıştırmayla yazıldı: `s3a://islenmis/kodek/<kodek>/`.
- Boyutlar Hadoop FileSystem listelemesiyle ölçüldü.

| Biçim | Toplam boyut | Olay başına | JSON'a göre | Dosya | Yazma süresi (JSON'dan) |
|---|---|---|---|---|---|
| JSON (ham JSONL) | 462.961.210 B (463,0 MB) | 154,32 B | 1,00× | 14 | — (üretici yazdı) |
| Parquet **snappy** | 55.434.184 B (55,4 MB) | 18,48 B | **8,35×** küçük | 14 | 5,6 sn ¹ |
| Parquet **zstd** | 29.785.987 B (29,8 MB) | 9,93 B | **15,54×** küçük | 14 | 2,4 sn |
| Parquet **gzip** | 34.078.357 B (34,1 MB) | 11,36 B | **13,59×** küçük | 14 | 2,8 sn |

¹ snappy ilk yazıldı. Süresine JVM ısınması ve ilk okuma da giriyor, bu yüzden yazma süreleri birbiriyle tam adil karşılaştırılamaz. Her yazma **bir kez** ölçüldü.

### Aynı sorgu, farklı biçimler

Her sorgu **3 kez** çalıştırıldı ve hepsinin süresi alındı. Sorgular her biçimde **aynı sonucu** verdi (betik bunu kontrol etti).

- **S1:** `tur = 'satis'` kayıtlarında `magaza_id` başına toplam ciro (`adet × birim_fiyat`). Tüm veriyi tarar.
- **S2:** Tek gün (`tarih = 2026-11-12`) ve tek mağaza (`magaza_id = 10`) için ciro. Bölüm budamayı ve filtre itmeyi (pushdown) gösterir.

| Biçim | S1 süreleri (sn) | S1 ortalama | S2 süreleri (sn) | S2 ortalama |
|---|---|---|---|---|
| JSON (elle şema) | 0,94 · 0,73 · 0,70 | **0,79 sn** | 0,12 · 0,09 · 0,09 | 0,10 sn |
| Parquet snappy | 0,47 · 0,15 · 0,16 | 0,26 sn | 0,06 · 0,05 · 0,05 | 0,06 sn |
| Parquet zstd | 0,14 · 0,14 · 0,14 | **0,14 sn** | 0,05 · 0,04 · 0,04 | **0,04 sn** |
| Parquet gzip | 0,15 · 0,18 · 0,18 | 0,17 sn | 0,06 · 0,06 · 0,06 | 0,06 sn |
| JSON, **şema çıkarımıyla** (1 kez) | Çıkarım 1,05 sn + S1 → toplam **1,81 sn** | | | |

**Yorum:**
- Tam taramada (S1) Parquet zstd, JSON'dan yaklaşık **5,6 kat** hızlı (0,79 / 0,14).
- Şema çıkarımı JSON'u bir kez daha okutuyor. Bu, sorgunun kendisinden bile uzun sürdü (1,05 sn). Bu yüzden şema elle verilmeli.
- Ölçek küçük: 463 MB, tek bilgisayar, ağ yok. Süreler saniyenin altında ve farkların bir kısmı ısınma etkisi. Mutlak süreler değil, **oranlar** anlamlı.

### Parquet neden hızlı? (`kanit/explain-0-format.txt`)

S1 için Parquet zstd planı:
```
Scan parquet
PushedFilters: [IsNotNull(tur), EqualTo(tur,satis)]
ReadSchema: struct<magaza_id:bigint,adet:bigint,birim_fiyat:double,tur:string>
```
- **ReadSchema:** Spark 7 sütunun yalnızca gereken 4'ünü okuyor (sütunlu biçim). `olay_zamani` ve `siparis_id` hiç okunmuyor.
- **PushedFilters:** `tur = 'satis'` filtresi okuyucuya itiliyor. Parquet satır gruplarının istatistikleriyle eşleşmeyen veri atlanabiliyor.

S2 planında buna ek olarak şu satır var:
```
PartitionFilters: [isnotnull(tarih#633), (tarih#633 = 2026-11-12)]
```
Bu, 14 günden yalnızca 1 günün klasörünün okunduğunu gösteriyor.

JSON planında da `PushedFilters` görünüyor. Ama JSON satır tabanlı olduğu için her satırın yine de tamamen ayrıştırılması (parse edilmesi) gerekiyor.

### Kodek önerisi: **zstd**

Ölçülen sayılara göre:
- **En küçük boyut:** JSON'dan 15,54× küçük. snappy'nin yaklaşık yarısı (29,8 MB'a karşı 55,4 MB).
- **En hızlı sorgu:** S1 0,14 sn, S2 0,04 sn.
- **En hızlı yazma** (ısınma etkisi dışarıda bırakılırsa): 2,4 sn.
- gzip boyutta zstd'ye yakın (34,1 MB), ama hem daha büyük hem sorguda daha yavaş.
- snappy Spark'ın varsayılanı ve kitin `toplu_is.py` dosyası da onu kullanıyor. Bizim ölçümümüzde hem en büyük hem en yavaş çıktı.

**Ölçeğe etkisi:** zstd ile 3 yıllık 1× veri yaklaşık **37,6 GB** (hesap: `docs/olcek_hesaplari.md` §2). JSON olarak bu 584 GB olurdu.

## 4. Nesne deposu — dosya düzeni ve küçük dosya sorunu (Z4)

Aynı 3.000.000 satır, farklı bölümleme sütunlarıyla Parquet zstd olarak yazıldı.

Kaynak: `is/bolumleme_olcum.py` §D, çıktısı `kanit/bolumleme_olcum.txt`. Her yazma 1 kez ölçüldü.

| Bölümleme | Dosya sayısı | Toplam | En küçük | Ortalama | En büyük | Yazma |
|---|---|---|---|---|---|---|
| `tarih` | **14** | 30,5 MB | 1.645 kB | 2.178 kB | 3,25 MB | 4,5 sn |
| `magaza_id` | 294 | 36,9 MB | 3,4 kB | 125,6 kB | 0,39 MB | 8,6 sn |
| `tarih, magaza_id` | 294 | 36,7 MB | 3,1 kB | 125,0 kB | 0,39 MB | 5,3 sn |
| `urun_id` | **7.014** | 49,7 MB | 2,7 kB | **7,1 kB** | 0,62 MB | **68,7 sn** |
| `urun_id` + önce `repartition("urun_id")` | 501 | 35,4 MB | 9,4 kB | 70,6 kB | 6,28 MB | 7,5 sn |

**Gözlemler:**
- **`urun_id` ile bölümlemek küçük dosya sorunu yaratıyor.**
  - 14 okuma görevinin her biri, gördüğü her ürün için ayrı bir dosya yazıyor: 14 × ~500 → 7.014 dosya.
  - Ortalama dosya 7,1 kB. Dosya başlıkları yüzünden toplam boyut %63 büyüyor (30,5 MB → 49,7 MB).
  - Yazma 15 kat uzun sürüyor (4,5 sn → 68,7 sn).
- **Yazmadan önce `repartition("urun_id")` yapmak** her ürünü tek göreve topluyor.
  - Sonuç: 501 dosya, 35,4 MB, 7,5 sn.
  - Ama çarpıklık yüzünden en büyük dosya (`urun_id = 1`) 6,28 MB, en küçüğü 9,4 kB.
- **Kıyas için referans:** HDFS'te tipik blok boyutu 128 MB'tır. Bu bir ölçüm değil, yalnızca karşılaştırma noktası. Bizim en iyi düzenimizde (`tarih`) bile dosyalar ~2 MB.
  - Veri 1× ölçekte küçük olduğu için küçük dosya kaçınılmaz.
  - Gerçek sistemde günlük Parquet ~34 MB (zstd) olur. Bu yüzden `tarih` başına tek dosya makul.
- **Öneri:** Toplu tablolarda bölümleme sütunu **`tarih`** olsun.
  - Sorgular çoğunlukla tarihe göre filtreliyor (S2, saatlik ciro, son N gün).
  - Dosya sayısı az kalıyor.
  - 3 yıl saklama, tarih bölümlerini silerek kolayca uygulanabiliyor.
  - `magaza_id` ya da `urun_id` sütun olarak kalıyor. Parquet istatistikleri ve filtre itme onlar için zaten çalışıyor (S2 planı).

### Nesne deposunda "yeniden adlandırma" yok

**Bu bölüm bir ölçüm değil, bir açıklamadır. Z7'de denenecek.**

- Spark, dosya sisteminde bir işi bitirirken önce geçici klasöre yazar, sonra klasörü **yeniden adlandırır** (commit).
- S3 benzeri nesne depolarında atomik "rename" yoktur. Rename, kopyala + sil olarak yapılır.
- Bu yüzden düz Parquet yazısı yarıda kesilirse klasörde yarım dosyalar kalabilir ve okuyucu bunları görebilir.
- Delta Lake bu sorunu `_delta_log` işlem günlüğüyle çözer. Okuyucu yalnızca commit edilmiş dosyaları görür (bkz. `docs/garanti_tablosu.md` O12–O13).

## 5. Kitin iskelet işi bir kez olduğu gibi çalıştırıldı

```
docker compose exec spark spark-submit is/toplu_is.py --sablon satis
```
Çıktı: `kanit/toplu_is_ilk_calisma.txt`.

| Ölçüm | Değer |
|---|---|
| Okunan ham satır | 3.000.000 (okuma 3,3 sn) |
| Parquet yazma | `s3a://islenmis/satis/`, snappy, `tarih`'e bölümlü (10,2 sn) |
| Delta tablosu | `s3a://tablolar/satis`, sürüm 0, `WRITE` |
| Toplam süre | 25,90 sn |
| Örnek sorgu (son 3 gün, ürün başına sayım) | 0,35 sn. `urun_id 1` = 106.970 satır |

- İskelet `dropDuplicates()` kullanıyor. Bu, 5.877 birebir tekrarı atar (bkz. `docs/bolumleme.md` §5).
- **İskeletin bir yanıltıcı noktası var:**
  - Betik "en büyük anahtarın payı: %3.6" yazdı.
  - Ama pay hesaplanırken pay kısmı (106.970) yalnızca **son 3 günden** sayılıyor, payda ise **tüm tablo** (14 gün).
  - Doğru pay %20,11 (bkz. `docs/bolumleme.md`).
  - Bu hata Adım 8'de iskelet düzenlenirken düzeltilmeli.
