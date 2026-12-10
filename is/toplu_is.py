# -*- coding: utf-8 -*-
"""TOPLU HAT — ham JSON (S3) → temizleme → Parquet → Delta tablosu → analizler.

Çalıştırma (önce toplu veri üretin):
  docker compose exec araclar python araclar/uretici.py --grup B231210383 --sablon satis --toplu 3000000 --gun 14
  docker compose exec spark spark-submit is/toplu_is.py --sablon satis
  #   --onbellek acik|kapali  temiz veriyi bellekte tut (varsayılan acik) — performans kararı, bkz. bölüm 0
  #   --bekle 120             iş bitince Spark UI (http://localhost:4040) bu kadar saniye açık kalsın

Kitin iskeletinden geliştirildi (grup B231210383, şablon satis). Kitin özgün hâli:
kanit/toplu_is_kit_orijinal.py.txt. Bölüm numaraları ve çalışan adımlar korundu; TODO'lar satış şablonu
için dolduruldu. Diğer şablonlarda (log, iot, haber) iskeletin özgün yolu çalışır.
Bağlantılı haftalar: H2 (biçim) · H4 (nesne deposu) · H6–H7 (Spark, explain, çarpıklık) · H9 (tablo biçimi)

Çıktılar:
  s3a://islenmis/satis/            temiz veri, Parquet zstd, tarih'e bölümlü
  s3a://islenmis/satis_karantina/  temizlemede ayrılan kayıtlar (Parquet; silinmez)
  s3a://tablolar/satis             Delta tablosu
  /kit/analiz/cikti/*.csv          analiz sonuçları (küçük tablolar)
  /kit/kanit/explain-1.txt         fiziksel planlar (explain formatted)
  /kit/kanit/olcumler.csv          sayımlar ve süreler
"""
import argparse, contextlib, csv, io, os, time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

BASLANGIC = time.time()
ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--onbellek", default="acik", choices=["acik", "kapali"],
                help="temiz veriyi cache() ile bellekte tut (performans kararı)")
ap.add_argument("--bekle", type=int, default=0, help="iş bitince Spark UI'ı kaç saniye açık tut")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"toplu-{a.sablon}-onbellek-{a.onbellek}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

HAM = f"s3a://ham/{a.sablon}/"
PARQUET = f"s3a://islenmis/{a.sablon}/"
KARANTINA = f"s3a://islenmis/{a.sablon}_karantina/"
TABLO = f"s3a://tablolar/{a.sablon}"
CIKTI = "/kit/analiz/cikti"
EXPLAIN = "/kit/kanit/explain-1.txt"
OLCUMLER = "/kit/kanit/olcumler.csv"
BUGUN = datetime.now(timezone.utc).strftime("%Y-%m-%d")
olcumler = []


def olcum(bilesen, ne, deger, birim, veri, not_=""):
    olcumler.append([BUGUN, bilesen, ne, deger, birim, 1, veri, "kanit/toplu_is_calisma.txt", not_])


# ── 0. Performans kararı: önbellek (H6) ────────────────────────────────────
# Temizlenmiş veri 7 analizde, sayımlarda ve iki yazmada (Parquet + Delta) tekrar tekrar kullanılıyor.
# Spark tembel çalışır: önbellek yoksa HER eylem (count, write, collect) ham JSON'u S3'ten yeniden okur,
# yeniden ayrıştırır ve tekrar ayıklama için veriyi yeniden karıştırır (dropDuplicates → Exchange).
# --onbellek acik: temiz veri ilk hesaplandığında bellekte tutulur (cache), sonraki eylemler oradan okur.
# Ölçüm: aynı veriyle 3 × kapali, 3 × acik → kanit/performans.txt, docs/toplu_hat.md.

# Satış olayının şeması (docs/veri_sozlugu.md). H2: şemayı elle vermek, çıkarım için veriyi bir kez
# fazladan okumayı önler (ölçüldü: çıkarım 1,05 s — docs/depolama.md §3).
SEMA_SATIS = StructType([
    StructField("olay_zamani", StringType()), StructField("siparis_id", StringType()),
    StructField("magaza_id", LongType()), StructField("urun_id", LongType()),
    StructField("adet", LongType()), StructField("birim_fiyat", DoubleType()),
    StructField("tur", StringType()),
])
SEMA_URUN = StructType([StructField("urun_id", LongType()), StructField("kategori", StringType()),
                        StructField("marka", StringType()), StructField("birim_maliyet", DoubleType())])
SEMA_MAGAZA = StructType([StructField("magaza_id", LongType()), StructField("sehir", StringType()),
                          StructField("metrekare", LongType())])
SEMA_STOK = StructType([StructField("urun_id", LongType()), StructField("baslangic_stok", LongType())])

# ── 1. Ham veriyi oku ──────────────────────────────────────────────────────
t0 = time.time()
if a.sablon == "satis":
    ham = spark.read.schema(SEMA_SATIS).json(HAM)      # tarih=… klasöründen "tarih" sütunu da gelir
else:
    ham = spark.read.json(HAM)                          # diğer şablonlar: iskeletin özgün yolu
ham = ham.withColumn("olay_zamani", F.to_timestamp("olay_zamani")) \
         .withColumn("tarih", F.to_date("olay_zamani"))
ham_sayi = ham.count()
t_okuma = time.time() - t0
print(f"ham satır: {ham_sayi:,}   ({t_okuma:.1f} s)")

# ── 2. Temizle ─────────────────────────────────────────────────────────────
# Z10 kararları (satis). Sayılar her çalıştırmada yazdırılır ve kanit/olcumler.csv'ye eklenir.
#   a) Birebir aynı satırlar (üreticinin bilerek gönderdiği tekrarlar) → biri kalır, diğerleri atılır.
#   b) olay_zamani, urun_id, tur, adet olmadan olay hiçbir analizde kullanılamaz → KARANTİNA tablosuna
#      ayrılır (sessizce silinmez; s3a://islenmis/satis_karantina/).
#   c) tur yalnızca satis / iade / stok_girisi olabilir (uretici.py satır 180) → başka değer karantinaya.
#   d) birim_fiyat eksikse ürünün sabit fiyatıyla doldurulur: fiyat ürün başına sabittir (ölçüldü: birden
#      çok fiyatı olan ürün sayısı 0 — docs/veri_sozlugu.md §1). Atmak, ciroyu eksik gösterirdi.
#   e) magaza_id eksikse kayıt TUTULUR: ürün analizleri ve stok için gerekli; mağaza analizlerinde
#      (A3, A4) dışarıda kalır.
#   f) siparis_id hiçbir analizde kullanılmıyor → eksik olması sorun değil, kayıt tutulur.
if a.sablon == "satis":
    tekrarsiz = ham.dropDuplicates()
    zorunlu = (F.col("olay_zamani").isNotNull() & F.col("urun_id").isNotNull() & F.col("tur").isNotNull()
               & F.col("adet").isNotNull() & F.col("tur").isin("satis", "iade", "stok_girisi"))
    karantina = tekrarsiz.filter(~zorunlu)
    gecerli = tekrarsiz.filter(zorunlu)
    fiyat = (gecerli.filter(F.col("birim_fiyat").isNotNull())
                    .groupBy("urun_id").agg(F.max("birim_fiyat").alias("urun_fiyati")))
    temiz = (gecerli.join(F.broadcast(fiyat), "urun_id", "left")
                    .withColumn("fiyat_dolduruldu", F.col("birim_fiyat").isNull())
                    .withColumn("birim_fiyat", F.coalesce("birim_fiyat", "urun_fiyati"))
                    .drop("urun_fiyati"))
    if a.onbellek == "acik":
        temiz = temiz.cache()
    n_tekrarsiz = tekrarsiz.count()
    n_karantina = karantina.count()
    n_temiz = temiz.count()
    n_tekrar = ham_sayi - n_tekrarsiz
    n_doldu = temiz.filter("fiyat_dolduruldu").count()
    n_magazasiz = temiz.filter(F.col("magaza_id").isNull()).count()
    print(f"temizleme: ham {ham_sayi:,} = temiz {n_temiz:,} + tekrar {n_tekrar:,} + karantina {n_karantina:,} · "
          f"fiyatı doldurulan {n_doldu:,} · magaza_id'siz tutulan {n_magazasiz:,}")
    assert ham_sayi == n_temiz + n_tekrar + n_karantina, "sayımlar tutmuyor!"
    karantina.write.mode("overwrite").parquet(KARANTINA)
    for ne, n in [("atılan tekrar satır", n_tekrar), ("karantinaya ayrılan satır", n_karantina),
                  ("birim_fiyat doldurulan satır", n_doldu), ("magaza_id'siz tutulan satır", n_magazasiz),
                  ("temiz satır", n_temiz)]:
        olcum("toplu_is temizleme", ne, n, "adet", f"{ham_sayi} ham satır")
else:
    temiz = ham.dropna(subset=["olay_zamani"]).dropDuplicates()

# ── 3. Parquet olarak yaz ──────────────────────────────────────────────────
# H2/H9 kararı: tarih'e bölümlü, zstd. Gerekçe (ölçüldü, docs/depolama.md): tarih düzeni 14 dosya / ~2 MB;
# urun_id düzeni 7.014 dosya / 7 kB (küçük dosya sorunu). zstd JSON'dan 15,5× küçük ve sorguda en hızlısı.
t0 = time.time()
temiz.write.mode("overwrite").option("compression", "zstd").partitionBy("tarih").parquet(PARQUET)
t_parquet = time.time() - t0
print(f"Parquet yazıldı: {PARQUET}   ({t_parquet:.1f} s)")

# ── 4. Delta tablosu ───────────────────────────────────────────────────────
# Her çalıştırma tabloyu yeni bir sürümle baştan yazar (overwrite = tek atomik commit).
# Z7: ikinci yazma (yeni gün / hatalı append + RESTORE), zaman yolculuğu ve yarıda kesilen yazma
# deneyi ayrı betiklerde: is/delta_tablo.py ve analiz/kesme_deneyi.sh — sonuçlar docs/delta_tablo.md.
temiz.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("tarih").save(TABLO)
print("Delta sürümleri:")
spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation").show(5, truncate=False)

# ── 5. Analizler ───────────────────────────────────────────────────────────
ANAHTAR = {"log": "ip", "satis": "urun_id", "iot": "sensor_id", "haber": "kaynak"}[a.sablon]


def csv_yaz(df, ad):
    """Küçük sonuç tablosunu /kit/analiz/cikti/<ad>.csv olarak yazar ve ilk satırları gösterir."""
    os.makedirs(CIKTI, exist_ok=True)
    satirlar = df.collect()
    with open(f"{CIKTI}/{ad}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        for r in satirlar:
            w.writerow([("" if v is None else v) for v in r])
    print(f"\n[{ad}] {len(satirlar)} satır → analiz/cikti/{ad}.csv")
    df.show(10, truncate=False)


def csv_oku(yol, sema, beklenen):
    """Boyut CSV'sini elle şemayla okur; başlığın kaynak dosyayla aynı olduğunu çalışırken doğrular."""
    baslik = spark.read.text(yol).first()[0].split(",")
    assert baslik == beklenen, f"{yol} başlığı beklenenden farklı: {baslik}"
    return spark.read.option("header", True).schema(sema).csv(yol)


if a.sablon == "satis":
    urunler = csv_oku("s3a://ham/boyut/satis/urunler.csv", SEMA_URUN, ["urun_id", "kategori", "marka", "birim_maliyet"])
    magazalar = csv_oku("s3a://ham/boyut/satis/magazalar.csv", SEMA_MAGAZA, ["magaza_id", "sehir", "metrekare"])
    stok = csv_oku("s3a://ham/satis_baslangic_stok.csv", SEMA_STOK, ["urun_id", "baslangic_stok"])
    print(f"boyutlar: urunler {urunler.count()} · magazalar {magazalar.count()} · baslangic_stok {stok.count()} satır")

    veri = temiz                                       # analizler temiz veriden (önbellekli ya da değil)
    ciro = F.col("adet") * F.col("birim_fiyat")
    satis = veri.filter(F.col("tur") == "satis")
    iade = veri.filter(F.col("tur") == "iade")
    yerel = F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")      # Türkiye saati (UTC+3)

    # A1 — En çok satan 10 ürün: satılan adet (tur = satis) ve ciro; ürün bilgisi join ile
    a1 = (satis.groupBy("urun_id").agg(F.sum("adet").alias("satilan_adet"), F.round(F.sum(ciro), 2).alias("ciro"))
               .join(urunler, "urun_id", "left")
               .orderBy(F.desc("satilan_adet")).limit(10))
    csv_yaz(a1, "a1_en_cok_satan_10_urun")

    # A2 — En çok iade edilen 10 ürün: iade adedi ve iade oranı = iade adet / satılan adet
    urun_satis = satis.groupBy("urun_id").agg(F.sum("adet").alias("satilan_adet"))
    a2 = (iade.groupBy("urun_id").agg(F.sum("adet").alias("iade_adet"))
              .join(urun_satis, "urun_id", "left")
              .withColumn("iade_orani", F.round(F.col("iade_adet") / F.col("satilan_adet"), 4))
              .join(urunler.select("urun_id", "kategori", "marka"), "urun_id", "left")
              .orderBy(F.desc("iade_adet"), "urun_id").limit(10))
    csv_yaz(a2, "a2_en_cok_iade_10_urun")

    # A3 + A4 — Mağaza başına ciro ve iade oranı; mağaza bilgisi join ile
    #   brüt ciro  = Σ adet × birim_fiyat (tur = satis)
    #   net ciro   = brüt ciro − Σ adet × birim_fiyat (tur = iade)   [iade edilen tutar geri ödenir varsayımı]
    #   iade oranı = Σ adet (iade) / Σ adet (satis)                  [adet bazında]
    magaza = (veri.filter(F.col("magaza_id").isNotNull())
                  .groupBy("magaza_id")
                  .agg(F.round(F.sum(F.when(F.col("tur") == "satis", ciro)), 2).alias("brut_ciro"),
                       F.round(F.sum(F.when(F.col("tur") == "iade", ciro)), 2).alias("iade_tutari"),
                       F.sum(F.when(F.col("tur") == "satis", F.col("adet"))).alias("satilan_adet"),
                       F.sum(F.when(F.col("tur") == "iade", F.col("adet"))).alias("iade_adet"))
                  .withColumn("net_ciro", F.round(F.col("brut_ciro") - F.coalesce("iade_tutari", F.lit(0.0)), 2))
                  .withColumn("iade_orani", F.round(F.col("iade_adet") / F.col("satilan_adet"), 4))
                  .join(magazalar, "magaza_id", "left")
                  .withColumn("net_ciro_m2", F.round(F.col("net_ciro") / F.col("metrekare"), 2)))
    csv_yaz(magaza.orderBy(F.desc("net_ciro")), "a3_magaza_ciro")
    csv_yaz(magaza.select("magaza_id", "sehir", "satilan_adet", "iade_adet", "iade_orani")
                  .orderBy(F.desc("iade_orani")), "a4_magaza_iade_orani")

    # A5 — Kategori bazlı satış (join urunler): adet, ciro, brüt kâr = ciro − adet × birim_maliyet
    def kategori_sorgusu(kaynak):
        return (kaynak.filter(F.col("tur") == "satis").join(urunler, "urun_id")
                      .groupBy("kategori")
                      .agg(F.sum("adet").alias("satilan_adet"),
                           F.round(F.sum(ciro), 2).alias("ciro"),
                           F.round(F.sum(ciro - F.col("adet") * F.col("birim_maliyet")), 2).alias("brut_kar"))
                      .orderBy(F.desc("ciro")))
    a5 = kategori_sorgusu(veri)
    csv_yaz(a5, "a5_kategori_satis")

    # A6 — Eğilimler (Türkiye saati): günlük ciro, saatlik ciro (0–23), haftanın günü
    a6g = (satis.withColumn("gun", F.to_date(yerel))
                .groupBy("gun").agg(F.sum("adet").alias("satilan_adet"), F.round(F.sum(ciro), 2).alias("ciro"),
                                    F.count("*").alias("satis_olayi"))
                .withColumn("haftanin_gunu", F.date_format("gun", "E")).orderBy("gun"))
    csv_yaz(a6g, "a6_gunluk_satis")
    a6s = (satis.withColumn("saat", F.hour(yerel))
                .groupBy("saat").agg(F.sum("adet").alias("satilan_adet"), F.round(F.sum(ciro), 2).alias("ciro"),
                                     F.count("*").alias("satis_olayi")).orderBy("saat"))
    csv_yaz(a6s, "a6_saatlik_satis")
    a6h = (satis.withColumn("gun_no", F.dayofweek(yerel)).withColumn("haftanin_gunu", F.date_format(yerel, "E"))
                .groupBy("gun_no", "haftanin_gunu")
                .agg(F.countDistinct(F.to_date(yerel)).alias("gun_sayisi"), F.round(F.sum(ciro), 2).alias("ciro"))
                .withColumn("gun_basina_ciro", F.round(F.col("ciro") / F.col("gun_sayisi"), 2)).orderBy("gun_no"))
    csv_yaz(a6h, "a6_haftanin_gunu_satis")

    # A7 (ek) — Dönem sonu stok = başlangıç + stok_girisi + iade − satis; en düşük 10 ürün (akış Akış-1 kontrolü için)
    hareket = veri.groupBy("urun_id").agg(F.sum(
        F.when(F.col("tur") == "satis", -F.col("adet")).otherwise(F.col("adet"))).alias("net_hareket"))
    a7 = (stok.join(hareket, "urun_id", "left")
              .withColumn("donem_sonu_stok", F.col("baslangic_stok") + F.coalesce("net_hareket", F.lit(0)))
              .orderBy("donem_sonu_stok", "urun_id"))
    csv_yaz(a7, "a7_donem_sonu_stok")

    # ── 6. Fiziksel plan (H6–H7) ───────────────────────────────────────────
    tampon = io.StringIO()
    with contextlib.redirect_stdout(tampon):
        print(f"### toplu_is.py --onbellek {a.onbellek} · {datetime.now(timezone.utc).isoformat(timespec='seconds')}")
        print("\n=== A5 kategori bazlı satış (filter + join urunler + groupBy + orderBy) ===")
        a5.explain(mode="formatted")
        print("\n=== A3/A4 mağaza ciro + iade oranı (groupBy + join magazalar) ===")
        magaza.explain(mode="formatted")
    with open(EXPLAIN, "w", encoding="utf-8") as f:
        f.write(tampon.getvalue())
    plan = tampon.getvalue()
    print(f"\nexplain çıktıları: kanit/explain-1.txt · BroadcastHashJoin geçişi: {plan.count('BroadcastHashJoin')} · "
          f"SortMergeJoin: {plan.count('SortMergeJoin')} · Exchange: {plan.count('Exchange ')} · "
          f"InMemoryTableScan: {plan.count('InMemoryTableScan (')}")

# ── 7. Çarpıklık kontrolü (H3, H7) ─────────────────────────────────────────
# İskeletteki hata düzeltildi: pay ve payda AYNI veriden (tüm temiz veri) hesaplanır.
# (Özgün iskelet payı son 3 günden, paydayı tüm tablodan alıyordu → %3,6 gibi yanıltıcı bir değer.)
toplam = temiz.count()
en = temiz.groupBy(ANAHTAR).count().orderBy(F.desc("count")).first()
pay = 100 * en["count"] / toplam
print(f"\nen büyük anahtar ({ANAHTAR} = {en[ANAHTAR]}): {en['count']:,} / {toplam:,} = %{pay:.2f}")
olcum("toplu_is çarpıklık", f"en büyük anahtarın payı ({ANAHTAR}={en[ANAHTAR]})", f"{pay:.2f}", "%", f"{toplam} temiz satır")

toplam_sure = time.time() - BASLANGIC
print(f"\nTOPLAM İŞ SÜRESİ (--onbellek {a.onbellek}): {toplam_sure:.1f} s")
olcum(f"toplu_is --onbellek {a.onbellek}", "işin toplam süresi (SparkSession dahil)", f"{toplam_sure:.1f}", "s",
      f"{ham_sayi} ham satır")
olcum("toplu_is", "ham okuma + sayım süresi", f"{t_okuma:.1f}", "s", f"{ham_sayi} satır", f"--onbellek {a.onbellek}")
olcum("toplu_is", "Parquet zstd yazma süresi", f"{t_parquet:.1f}", "s", f"{ham_sayi} satır", f"--onbellek {a.onbellek}")
yeni = not os.path.exists(OLCUMLER)
with open(OLCUMLER, "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if yeni:
        w.writerow(["tarih", "bilesen", "ne_olculdu", "deger", "birim", "kac_kez", "veri_boyutu", "kaynak_dosya", "not"])
    w.writerows(olcumler)
print(f"✓ {len(olcumler)} ölçüm kanit/olcumler.csv dosyasına eklendi")

if a.bekle:
    print(f"Spark UI {a.bekle} s açık: http://localhost:4040", flush=True)
    time.sleep(a.bekle)
spark.stop()
