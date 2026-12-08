# Delta Lake — Z7 (grup B231210383, şablon satis)

**Kodlar:**
- `is/delta_tablo.py`: Spark betiği. Adımlar: `gecmis`, `yeni-gun`, `surumler`, `hazirla`, `buyuk-delta`, `buyuk-parquet`, `kontrol`.
- `analiz/kesme_deneyi.sh`: Kesme deneyini yöneten betik.

Bütün çıktılar gerçek çalıştırmalardan alındı (2026-11-19) ve `kanit/` klasöründe. Ölçümler `kanit/olcumler.csv` dosyasında.

## 1. Yapılandırma ve konumlar

**Kitin `spark-defaults.conf` ayarları (değiştirilmedi):**
- `io.delta:delta-spark_2.12:3.2.1`
- `spark.sql.extensions = io.delta.sql.DeltaSparkSessionExtension`
- `spark.sql.catalog.spark_catalog = org.apache.spark.sql.delta.catalog.DeltaCatalog`
- S3 erişimi `s3a://` ile SeaweedFS'e gidiyor.

| Tablo | S3 konumu | Kim yazar |
|---|---|---|
| Ana satış tablosu | `s3a://tablolar/satis` | `is/toplu_is.py`. Her çalıştırma `overwrite` yapar, yani yeni bir sürüm oluşur |
| Yeni gün senaryosu | `s3a://tablolar/satis_z7_gun` | `delta_tablo.py --adim yeni-gun` |
| Hatalı yükleme + geri alma | `s3a://tablolar/satis_z7` | `delta_tablo.py --adim surumler` |
| Kesme deneyi | `s3a://tablolar/satis_kesme` (Delta) · `s3a://islenmis/satis_kesme_pq/` (düz Parquet) | `analiz/kesme_deneyi.sh` |

**Bir Delta tablosu iki parçadan oluşur:**
- **Veri:** `tarih=…/part-*.parquet` dosyaları (sıradan Parquet).
- **İşlem günlüğü:** `_delta_log/0000…000N.json`. Her commit bir dosyadır ve hangi Parquet dosyalarının tabloya **ait olduğunu** yazar.

**Kaynak veri:** Temiz satış verisi (`s3a://islenmis/satis/`, `is/toplu_is.py` çıktısı), 2.991.041 satır.

### Ana tablonun geçmişi (`kanit/delta_gecmis.txt`)

| Sürüm | Zaman (UTC) | İşlem | Satır |
|---|---|---|---|
| 0 | 12:03:05 | WRITE (Overwrite) | 2.994.123. Kitin özgün iskeleti, yalnızca `dropDuplicates` |
| 1 … 8 | 12:17:17 … 12:25:10 | WRITE (Overwrite) | 2.991.041. Geliştirilmiş `toplu_is.py`: 1 deneme + 6 performans + 1 Spark UI çalıştırması |

Tablo her sürümde 112 dosya içeriyor. Güncel satır sayısı 2.991.041.

## 2. İkinci yazma: yeni bir günün eklenmesi (`kanit/delta_yeni_gun.txt`)

- **Sürüm 0:** Son gün (2026-11-18) **hariç** bütün günler yazıldı (`overwrite`, `tarih`'e bölümlü).
- **Sürüm 1:** Son gün eklendi (`append`), "yeni bir gün geldi" senaryosu.

```
|version|timestamp          |operation|operationParameters                          |operationMetrics                                                      |
|      1|2026-11-19 12:37:31|    WRITE|{mode -> Append, partitionBy -> []}          |{numFiles -> 8, numOutputRows -> 182409, numOutputBytes -> 3218705}   |
|      0|2026-11-19 12:37:27|    WRITE|{mode -> Overwrite, partitionBy -> ["tarih"]}|{numFiles -> 33, numOutputRows -> 2808632, numOutputBytes -> 47457367}|
```

| | Satır |
|---|---|
| `versionAsOf 0` | **2.808.632** |
| Güncel sürüm (1) | **2.991.041** |
| Fark | **+182.409**. Kaynaktaki 2026-11-18 satır sayısıyla **aynı** (betik kontrol etti) |
| `timestampAsOf '2026-11-19 12:37:27'` (sürüm 0'ın zamanı) | 2.808.632 |

Gün gün karşılaştırmada 13 günün sayısı iki sürümde de aynı. **Yalnızca 2026-11-18 değişti:** 0 → 182.409.

## 3. Zaman yolculuğuyla hatanın geri alınması (`kanit/delta_surumler.txt`)

Senaryo: Son gün **yanlışlıkla iki kez** yüklendi.

| Sürüm | İşlem | Satır |
|---|---|---|
| 0 | WRITE Overwrite (temiz veri) | 2.991.041 |
| 1 | WRITE Append (2026-11-18 bir kez daha, **hata**) | 3.173.450 (+182.409) |
| 2 | **RESTORE** TO VERSION AS OF 0 | 2.991.041. Sürüm 0 ile aynı (betik kontrol etti) |

**Ayrıntılar:**
- `s1.exceptAll(s0)` = 182.409 satır. Hepsinin tarihi `2026-11-18`.
- O günün satırı sürüm 0'da 182.409, sürüm 1'de 364.818. Yani o gün iki kat sayılmış.
- RESTORE geçmişi silmiyor, yeni bir sürüm (2) ekliyor. Hatalı sürüm 1 hâlâ okunabilir. Günlükte üç commit dosyası var: `00000000000000000000.json`, `…01.json`, `…02.json`.

## 4. Yarıda kesilen yazma deneyi

**Yöntem (`analiz/kesme_deneyi.sh`):**
1. İki hedefe aynı temiz veri **tam olarak** yazıldı:
   - Delta: sürüm 0, 2.991.041 satır, 38 veri dosyası.
   - Parquet: 2.991.041 satır, 38 veri dosyası + `_SUCCESS`.
2. Her hedefte büyük bir **üzerine yazma** (`overwrite`) başlatıldı: temiz veri × 6 ≈ 17,9 milyon satır, 64 görev.
3. Hedef klasörde en az 20 yeni veri dosyası görünür görünmez, Spark süreci `pkill -9` ile öldürüldü.
   - Neden `kill -9`? Sürece temizlik yapma şansı vermez, makine çökmesi ya da elektrik kesintisi gibidir.
   - **Yazmanın gerçekten yarıda kaldığının kanıtı:** Kayıtlarda `BAŞLADI` satırı var ama `BİTTİ` satırı **yok**.
   - Not: Betiğin yazdığı "çıkış kodu 0", `docker compose exec`'in kendi kodu. Spark sürecinin değil.
4. **Yeni** bir Spark oturumunda iki hedef okundu.

### Zaman çizelgesi (UTC)

| Hedef | Başlatma | Kesme anında hedefteki .parquet | Kesme | Kesmeden sonra hedefte |
|---|---|---|---|---|
| Delta | 12:38:15 | 38 → 71 (33 yeni) | 12:38:28 | 76 dosya |
| Parquet | 12:38:29 | 38 → 96 | 12:38:41 | 103 dosya |

Kesmeden sonra dosya sayısının biraz artması, yolda olan S3 yüklemelerinin tamamlanmasından kaynaklanıyor.

### Sonuçlar (`kanit/kesme_deneyi_delta.txt`, `kanit/kesme_deneyi_parquet.txt`)

| | **Delta** (`satis_kesme`) | **Düz Parquet** (`satis_kesme_pq/`) |
|---|---|---|
| Okuma | ✅ **BAŞARILI**, **2.991.041 satır**. Kesmeden önceki tam sürüm | ❌ **HATA**: `[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for Parquet` |
| Sürüm / işaret | `DESCRIBE HISTORY` yalnızca sürüm 0'ı gösteriyor, **yeni commit yok**. `_delta_log`'da tek dosya: `…000.json` | `_SUCCESS` **YOK** |
| Dosyalar | S3'te 76 Parquet (65,3 MB). Güncel sürüm bunların **38'ini** kullanıyor | 103 dosyanın **103'ü** `_temporary/` altında. Kalıcı `.parquet` dosyası: **0** |
| Yarım veri | 38 **yetim** dosya (commit edilmemiş). Okuyucu bunları **görmüyor**. `VACUUM … DRY RUN` de aynı 38 dosyayı listeledi (hiçbir şey silinmedi) | Yarım veri `_temporary/` altında |
| Eski veri | **Korundu** | **KAYBOLDU**: `overwrite` önce eski 38 dosyayı sildi, yenisi tamamlanmadı |

**Yorum:**
- **Düz Parquet:**
  - Spark'ın `overwrite` kipi hedef klasörü önce boşaltıyor, sonra yeni veriyi `_temporary/` altına yazıyor. İş tamamlanınca dosyaları asıl yere taşıyıp `_SUCCESS` yazıyor.
  - İş ortada öldüğünde klasörde **ne eski ne yeni veri** kaldı. Tablo okunamaz hâle geldi.
  - Nesne deposunda atomik "yeniden adlandırma" olmadığı için (`docs/depolama.md` §4), taşıma adımı da tek seferde yapılamıyor.
- **Delta:**
  - Yeni dosyalar doğrudan tablo klasörüne yazıldı. Ama `_delta_log`'a commit dosyası yazılmadığı için tabloya **ait değiller**.
  - Okuyucu yalnızca günlükteki son commit'in listelediği dosyaları okuyor. Bu yüzden yarıda kalan yazma görünmez oldu.
  - Bedeli: S3'te 38 yetim dosya (yer kaplıyor). `VACUUM` ile temizlenebilir. Varsayılan bekleme süresi 7 gün, böylece eski sürümleri okuyan sorgular bozulmaz.

## 5. Delta Lake'in avantajları (bu projede gördüklerimizle)

1. **Atomik commit:** Bir yazma ya tamamen görünür olur ya hiç görünmez. Kesme deneyi: Delta 2.991.041 satırı sağlam okudu, Parquet okunamadı.
2. **Zaman yolculuğu:**
   - `versionAsOf` ve `timestampAsOf` ile eski sürüm okunabiliyor.
   - Yeni gün senaryosunda sürüm 0 → 2.808.632, sürüm 1 → 2.991.041.
   - Hatalı yükleme `RESTORE` ile geri alındı: 3.173.450 → 2.991.041.
3. **Denetim izi:** `DESCRIBE HISTORY` her yazmanın zamanını, kipini ve satır/dosya sayısını tutuyor. Ana tabloda 9 sürüm, her biri satır sayısıyla.
4. **Tablo biçimi olmadan ne olurdu?**
   - Yarıda kalan bir toplu iş tabloyu boşaltabilirdi; kesme deneyindeki Parquet klasörünün başına gelen buydu.
   - Okuyucular yarım dosyaları görebilirdi.
   - Hatalı bir yükleme ancak yedekten geri alınabilirdi.

## 6. Kısıtlar

- **Tek yazıcı varsayımı:**
  - Delta, S3'te varsayılan olarak `S3SingleDriverLogStore` kullanıyor. Bu, aynı tabloya **aynı anda tek bir Spark sürücüsü** yazdığını varsayıyor.
  - Bizim kurulumumuzda bu doğru (tek makine, sırayla çalışan işler).
  - Üretimde aynı tabloya akış ve toplu iş aynı anda yazacaksa çok kümeli bir LogStore gerekir: DynamoDB tabanlı ya da koşullu yazma destekleyen bir depo.
  - **Bunu denemedik.**
- **Sıkıştırma kodeği farkı:** Delta yazımları kodek belirtilmediği için **snappy** (dosya adları `…snappy.parquet`). Z2'de önerilen zstd yalnızca Parquet çıktısına uygulandı. Delta'ya da uygulanması bir sonraki iyileştirme.
- **Tablo büyüyor:** Ana tablonun eski sürümleri (8 overwrite) S3'te yer kaplıyor. Saklama politikasıyla birlikte `VACUUM` planlanmalı. **Ana tabloda VACUUM çalıştırmadık.**
