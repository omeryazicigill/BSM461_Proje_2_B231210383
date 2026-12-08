# Toplu analiz hattı — Z5 (grup B231210383, şablon satis)

**Kod:** `is/toplu_is.py`. Kitin iskeletinden geliştirildi; kitin özgün hâli `kanit/toplu_is_kit_orijinal.py.txt`.

**Çalıştırma:**
```bash
docker compose exec spark spark-submit is/toplu_is.py --sablon satis                     # önbellek açık (varsayılan)
docker compose exec spark spark-submit is/toplu_is.py --sablon satis --onbellek kapali   # karşılaştırma için
docker compose exec spark spark-submit is/toplu_is.py --sablon satis --bekle 150         # Spark UI 150 sn açık kalır
```

**Kaynak ve ortam:**
- Bütün sayılar gerçek çalıştırmalardan alındı (2026-11-19). Ölçümler `kanit/olcumler.csv` dosyasında.
- Ortam: Apple M5, Docker 10 CPU / 7,7 GiB, Spark `local[*]`, sürücü belleği 1 GB, `spark.sql.shuffle.partitions = 8`.

## 1. Hat

```
s3a://ham/satis/tarih=*/…jsonl ─(elle şema)→ temizleme ─┬→ s3a://islenmis/satis_karantina/   (ayrılan kayıtlar)
                                                         ├→ s3a://islenmis/satis/  Parquet zstd, tarih'e bölümlü
                                                         ├→ s3a://tablolar/satis   Delta (overwrite = yeni sürüm)
                                                         └→ analizler A1–A7 (join: urunler, magazalar, baslangic_stok)
                                                              → analiz/cikti/*.csv · kanit/explain-1.txt
```

**Boyut tabloları:**
- `urunler.csv`: 500 satır
- `magazalar.csv`: 20 satır
- `satis_baslangic_stok.csv`: 500 satır

Üçü de elle verilen şemayla okunuyor. Betik her çalışmada CSV başlıklarının beklenen sütun adlarıyla aynı olduğunu `assert` ile kontrol ediyor.

## 2. Temizleme kararı (Z10) ve sayılar

Çıktı: `kanit/toplu_is_calisma.txt`. Sayılar 6 performans çalıştırmasının hepsinde aynı çıktı.

| Adım | Karar | Satır |
|---|---|---|
| Ham | — | **3.000.000** |
| Birebir tekrar | Biri kalır, diğerleri atılır (`dropDuplicates`) | **5.877** atıldı. Üreticinin raporladığı sayıyla aynı |
| Karantina | `olay_zamani`, `urun_id`, `tur` ya da `adet` boşsa veya `tur` geçersizse kayıt `s3a://islenmis/satis_karantina/` tablosuna ayrılır. Silinmez | **3.082** |
| Temiz | — | **2.991.041** |
| `birim_fiyat` dolduruldu | Ürünün sabit fiyatı kullanıldı (fiyat ürün başına sabit, `docs/veri_sozlugu.md` §1) | 1.015 |
| `magaza_id` eksik | Kayıt tutuldu. Ürün analizlerinde ve stokta kullanılıyor, mağaza analizlerinde (A3, A4) dışarıda kalıyor | 1.061 |

**Kontrol:** `ham = temiz + tekrar + karantina` → 3.000.000 = 2.991.041 + 5.877 + 3.082. Betik bunu `assert` ile doğruluyor.

## 3. Analizler ve sonuçlar

Spark'ın verdiği sonuçlar DuckDB ile, bağımsız yazılmış ayrı bir kodla yeniden hesaplandı (`analiz/satis_analiz.py`, çıktısı `kanit/capraz_dogrulama.txt`). Sonuç: **6 / 6 kontrol eşleşti**.

İlk denemede A6 kontrolü eşleşmemişti. Sebep doğrulama kodunun kendisiydi: DuckDB, Parquet'teki zamanı saat dilimsiz UTC olarak okuyor. Kodda +3 saat çevrimi eklendi, ardından eşleşti.

### A1 — En çok satan 10 ürün (`tur = satis`, adet)

| urun_id | Satılan adet | Ciro (TL) | Kategori | Marka |
|---|---|---|---|---|
| 1 | 1.623.645 | 1.691.529.597,45 | elektronik | marka-02 |
| 2 | 750.905 | 884.475.981,40 | ev | marka-01 |
| 3 | 474.544 | 92.830.297,28 | elektronik | marka-28 |
| 4 | 343.381 | 493.644.525,60 | elektronik | marka-40 |
| 5 | 268.468 | 108.232.874,20 | ev | marka-34 |
| … | | | | (tamamı `analiz/cikti/a1_en_cok_satan_10_urun.csv`) |

### A2 — En çok iade edilen 10 ürün

- İade oranı = iade adet / satılan adet.
- İlk sırada ürün 1: 72.051 iade, oran **0,0444**.
- İlk 10 üründe oranlar 0,0427 ile 0,0460 arasında. Bu oranlar ürünlerin satış hacmini izliyor (`a2_en_cok_iade_10_urun.csv`).

### A3 — Mağaza başına ciro (join: `magazalar`)

- Brüt ciro = Σ adet × birim_fiyat (`satis`).
- Net ciro = brüt ciro − iade tutarı.

| magaza_id | Şehir | Brüt ciro | Net ciro | m² | Net ciro / m² |
|---|---|---|---|---|---|
| 13 | Eskişehir | 1.012.189.546,25 | 966.580.501,36 | 1569 | 616.048,76 |
| 10 | İzmir | 1.009.531.789,54 | 963.788.007,43 | 1301 | 740.805,54 |
| 12 | Konya | 677.210.636,09 | 647.293.573,19 | 929 | 696.763,80 |
| … | | | | | (20 mağaza, `a3_magaza_ciro.csv`) |

Mağaza 10 ve 13'ün öne çıkması grubun "büyük mağaza" ayarından geliyor: bu iki mağazanın ağırlığı 3 (`grup.py` satır 47–51).

### A4 — Mağaza başına iade oranı

- İade oranı = Σ iade adet / Σ satış adet. Genel ortalama **%4,44**.
- Mağazalar arasındaki aralık: **%4,31** (mağaza 18) ile **%4,56** (mağaza 15). Fark 0,25 puan.

### A5 — Kategori bazlı satış (join: `urunler`)

- Brüt kâr = ciro − Σ adet × birim_maliyet.
- En yüksek ciro **elektronik**: 2.909.741.894,05 TL ciro, 938.548.891,36 TL brüt kâr.
- En düşük ciro **kozmetik**: 499.521.566,49 TL (`a5_kategori_satis.csv`).

### A6 — Eğilimler (Türkiye saati)

**Günlük:**
- Cuma günleri ciro en yüksek: 06.11'de 975,9 M TL, 13.11'de 977,1 M TL.
- En düşük gün Pazartesi (09.11): 518,1 M TL.

**Saatlik:**
- Satış yalnızca **09:00–22:59** arasında var.
- En yoğun saat **19:00**, en sakin saat **09:00** (`a6_saatlik_satis.csv`).

**Haftanın günü (gün başına ciro):**
- Cuma 976,5 M TL.
- Cumartesi 863,0 M TL.
- Pazartesi 518,1 M TL (`a6_haftanin_gunu_satis.csv`).

### A7 (ek) — Dönem sonu stok

Dönem sonu stok = başlangıç + stok_girisi + iade − satış (`a7_donem_sonu_stok.csv`).

- 14 günün sonunda en düşük stok ürün 427'de: **1.181**. Hiçbir ürün eksiye düşmüyor.
- Stok girişleri satışları aşıyor. Bu durum Adım 3'teki gözlemle aynı.
- **Akış-1 için anlamı:** "Kritik stok" uyarısı bu veride ancak dönemin başında, az satılan ürünlerde görülebilir. Bu, Z8'de ölçülecek.

## 4. Fiziksel plan ve Exchange (shuffle) adımları

Plan dosyası: `kanit/explain-1.txt`. Burada **A5 kategori sorgusunun** planı açıklanıyor (filter + join + groupBy + orderBy).

**Exchange** = shuffle. Verinin bölümler arasında yeniden dağıtılması demek. Ağ ve disk maliyeti en yüksek adım budur.

| Plan düğümü | Ne yapıyor? | Neden gerekli? |
|---|---|---|
| `(3) Scan json` | Ham JSON'u okur | ReadSchema: 7 alanın hepsi okunuyor, çünkü tekrar ayıklama bütün sütunlara bakıyor. **PushedFilters:** `IsNotNull(olay_zamani), IsNotNull(urun_id), IsNotNull(tur), IsNotNull(adet), In(tur, [iade,satis,stok_girisi])`. Temizlemedeki zorunlu alan koşulu okuyucuya kadar itilmiş |
| `(8) Exchange hashpartitioning(birim_fiyat, magaza_id, urun_id, tarih, olay_zamani, adet, siparis_id, tur, 8)` | **Shuffle 1**: tekrar ayıklama | `dropDuplicates()` birebir aynı satırları bulmak için tüm sütunların karmasıyla veriyi 8 bölüme dağıtıyor. Aynı satırların hepsi aynı bölüme düşüyor. Spark UI'da bu aşama (stage 15) 84,8 MiB / 2.991.041 kayıt shuffle yazdı |
| `(15) Exchange hashpartitioning(urun_id, 8)` | **Shuffle 2**: ürün fiyat tablosu | Eksik `birim_fiyat` değerini doldurmak için `groupBy(urun_id).max(birim_fiyat)` hesaplanıyor (ReadSchema yalnızca 5 sütun) |
| `(19) BroadcastExchange` → `(21) BroadcastHashJoin LeftOuter` | Fiyat tablosu yayınlanıyor | 500 satırlık fiyat tablosu (~1 MiB) her göreve kopyalanıyor. Büyük taraf karıştırılmıyor. Kodda `F.broadcast(...)` ile istendi |
| `(2) InMemoryRelation` / `(1) InMemoryTableScan` | **Önbellek** | Yukarıdaki adımlar (3–21) yalnızca önbellek ilk dolarken çalışıyor. Sonraki analizler veriyi bellekten okuyor (`TableCacheQueryStage`, 194,9 MiB, 2,99 M satır). Taramaya `tur = satis` filtresi uygulanıyor |
| `(41) Scan csv` → `(43) BroadcastExchange` → `(45) BroadcastHashJoin Inner BuildRight` | `urunler` join | `urunler.csv` küçük olduğu için Spark **kendiliğinden** yayın join'i seçti. Kodda ipucu yok; `autoBroadcastJoinThreshold` varsayılanı 10 MB. ReadSchema yalnızca `urun_id, kategori, birim_maliyet`: `marka` okunmuyor |
| `(47) HashAggregate` → `(48) Exchange hashpartitioning(kategori, 8)` → `(51) HashAggregate` | **Shuffle 3**: kategori toplamı | Her bölüm önce kendi kısmi toplamını alıyor (partial), sonra aynı kategori aynı bölüme gidip birleşiyor. AQE istatistiği: yalnızca 64 satır, 3,1 KiB shuffle. Kısmi toplama sayesinde 2,7 milyon satır yerine 64 satır taşınıyor |
| `(52) Exchange rangepartitioning(ciro DESC, 8)` → `(55) Sort` | **Shuffle 4**: sıralama | `orderBy(desc("ciro"))` genel bir sıralama. Veri değer aralıklarına göre bölünüyor (8 satır, 400 B) |

**Mağaza sorgusu (A3/A4):**
- Aynı önbellekten okuyor.
- `groupBy(magaza_id)` için `hashpartitioning(magaza_id, 8)` shuffle'ı var.
- 20 satırlık `magazalar` yayın join'iyle ekleniyor.
- Planda **SortMergeJoin yok**. Bütün join'ler `BroadcastHashJoin`.

**Join stratejisi ölçülmedi:** Yayın join'i hem kodda istendiği yerde hem otomatik olarak zaten kullanılıyor. Bu yüzden "broadcast ile hızlandı" diye ayrı bir iddiada bulunmuyoruz.

## 5. Performans iyileştirmesi: önbellek (`cache`)

**Neden önbellek?**
- Temiz veri 7 analizde, 5 sayımda ve 2 yazmada (Parquet + Delta) kullanılıyor.
- Spark tembel çalışıyor. Önbellek yoksa **her eylem** ham JSON'u (463 MB) S3'ten yeniden okuyor, yeniden ayrıştırıyor ve tekrar ayıklama shuffle'ını (Exchange 8) yeniden yapıyor.
- Önbellekte bu iş bir kez yapılıyor. Bunu plandaki `InMemoryTableScan` / `TableCacheQueryStage` düğümleri gösteriyor.
- Spark UI Storage bilgisi: önbellekteki temiz veri bellekte **103.470.216 bayt (~98,7 MiB)**, diskte 0 bayt, 8 bölüm (`kanit/spark-ui-stage15-ozet.txt`).

**Ölçüm (`kanit/performans.txt`):**
- Aynı veri ve aynı bayraklarla çalıştırıldı, yalnızca `--onbellek` değişti.
- Her biri işin tamamı: SparkSession açılışı dahil, okuma, temizleme, Parquet, Delta, 7 analiz ve explain.

| Sürüm | 1. çalışma | 2. çalışma | 3. çalışma | **Ortalama** |
|---|---|---|---|---|
| Önce: `--onbellek kapali` | 102,7 sn | 101,2 sn | 96,5 sn | **100,1 sn** |
| Sonra: `--onbellek acik` | 29,0 sn | 28,8 sn | 33,0 sn | **30,3 sn** |

**Sonuç:**
- **3,31 kat hızlanma.** Süre %69,7 azaldı.
- Sonuçlar 6 çalışmanın hepsinde aynı çıktı.
- **Bedeli:** ~99 MiB bellek. 1 GB'lık sürücüde sorun çıkarmadı, ama veri büyürse `persist(MEMORY_AND_DISK)` ya da Parquet'ten yeniden okuma düşünülmeli.

## 6. Spark UI gözlemleri

Görüntüler `--onbellek acik --bekle 150` ile çalıştırılan işten alındı:
- `kanit/spark-ui-jobs.png`
- `kanit/spark-ui-stages.png`
- `kanit/spark-ui-stage-detay.png`
- `kanit/spark-ui-sql.png`

**Genel:** İşte 115 aşama tamamlandı, 135 aşama atlandı ("skipped"). Atlananlar, sonucu daha önce hesaplanmış shuffle aşamaları. Spark bunları yeniden çalıştırmıyor.

**En ağır aşama: stage 15** (önbelleği dolduran `count`, tekrar ayıklamanın ilk yarısı).
- **Görevler:** 14 görev, her biri bir günün JSON dosyası.
- **Okunan veri:** Girdi 441,5 MiB / 2.998.486 kayıt, shuffle yazma 84,8 MiB.
- **Görev süreleri:** en az 1,07 sn, medyan 1,29 sn, en çok 2,35 sn.
  - Uzun süren görevler en büyük günler. Cuma dosyaları 45,8 MiB / 310.821 kayıt, en küçük gün 24,2 MiB.
  - Bu görevlerde bellek taşması (spill) da oluştu: 43 MiB bellek, 6,3 MiB disk.
  - Yani aşama içi dengesizliğin sebebi **günlerin boyut farkı**. Grubun gün ağırlığında Cuma 1,7, Pazartesi 0,9.
- **Çekirdek kullanımı:** 10 çekirdek, 14 görev. İki dalga halinde çalışıyor, bu yüzden en büyük dosyalar aşamanın süresini belirliyor.

## 7. Grafikler

`analiz/grafikler.py` bilgisayarın kendi Python'unda (Anaconda: pandas + matplotlib) çalışıyor, çünkü `araclar` imajında matplotlib yok. Bulgular `analiz/cikti/bulgular.txt` dosyasında:

1. **`grafik_1_en_cok_satan.png` (Toplu-1):**
   - En çok satan ürün 1 (elektronik), 1.623.645 adet. İkinci üründen 2,16 kat fazla satıyor.
   - İlk 10 ürün, mağazası bilinen tüm satış adedinin **%53,0**'ını oluşturuyor.
2. **`grafik_2_iade_orani.png` (Toplu-2):**
   - Mağaza iade oranları %4,31 ile %4,56 arasında, genel ortalama %4,44.
   - Üretici kodunda iade olasılığı mağazaya bağlı değil (`uretici.py` satır 180). Bu yüzden bu farklar **rastlantısal** kabul edilmeli.
   - Grafiğin ekseni bilerek 0'dan başlıyor. Kesik eksen 0,25 puanlık farkı olduğundan büyük gösterirdi.

## 8. Kit iskeletinde düzeltilen hata

- İskelet "en büyük anahtarın payı"nı hesaplarken payı **son 3 günden**, paydayı **tüm tablodan** alıyordu ve %3,6 yazıyordu.
- Düzeltilmiş kod ikisini de tüm temiz veriden alıyor: `urun_id = 1` için 601.616 / 2.991.041 = **%20,11**.
