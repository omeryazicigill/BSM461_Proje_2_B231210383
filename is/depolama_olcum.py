# -*- coding: utf-8 -*-
"""Z2 — DOSYA BİÇİMİ KARŞILAŞTIRMASI: ham JSON ile Parquet (snappy / zstd / gzip).

Ne yapar?
  1) s3a://ham/satis/ altındaki ham JSONL'yi ELLE VERİLEN ŞEMAYLA okur (şema çıkarımı veriyi bir kez
     daha okuturdu).
  2) Aynı veriyi (hiç temizlemeden, satır satır aynı) üç sıkıştırmayla Parquet'e yazar:
     s3a://islenmis/kodek/<kodek>/tarih=YYYY-MM-DD/…   — ham verideki gibi tarih'e bölümlü.
     Yazma süresini ölçer.
  3) Her biçimin S3'teki toplam boyutunu ve dosya sayısını Hadoop FileSystem ile ölçer.
  4) Aynı iki sorguyu JSON'da ve her Parquet'te TEKRAR kez çalıştırıp sürelerini ölçer:
       S1: tur = satis kayıtlarında magaza_id başına toplam ciro (adet × birim_fiyat) → tüm veriyi tarar
       S2: tek gün + tek mağazanın cirosu                                        → bölüm budama ve filtre itme
     Ayrıca JSON'u bir kez ŞEMA ÇIKARIMIYLA okuyup çıkarımın maliyetini ölçer.
  explain() çıktısı: kanit/explain-0-format.txt
  5) Sonuçları kanit/olcumler.csv dosyasına ekler.

Çalıştırma:
  docker compose exec spark spark-submit is/depolama_olcum.py
"""
import csv
import os
import statistics
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

TEKRAR = 3
HAM = "s3a://ham/satis/"
CIKTI = "s3a://islenmis/kodek"
KODEKLER = ["snappy", "zstd", "gzip"]
OLCUMLER = "/kit/kanit/olcumler.csv"
BUGUN = datetime.now(timezone.utc).strftime("%Y-%m-%d")

# Olay şeması (docs/veri_sozlugu.md)
SEMA = StructType([
    StructField("olay_zamani", StringType()),
    StructField("siparis_id", StringType()),
    StructField("magaza_id", LongType()),
    StructField("urun_id", LongType()),
    StructField("adet", LongType()),
    StructField("birim_fiyat", DoubleType()),
    StructField("tur", StringType()),
])

spark = SparkSession.builder.appName("z2-bicim").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
jvm = spark._jvm
hconf = spark._jsc.hadoopConfiguration()


def boyut(yol):
    """S3'teki bir klasörün toplam bayt boyutu ve dosya sayısı (_SUCCESS gibi boş dosyalar dahil değil)."""
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    it = fs.listFiles(p, True)
    bayt = dosya = 0
    while it.hasNext():
        f = it.next()
        if f.getLen() > 0:
            bayt += f.getLen()
            dosya += 1
    return bayt, dosya


satirlar = []          # olcumler.csv'ye eklenecek satırlar


def kaydet(bilesen, ne, deger, birim, kac_kez, veri, not_=""):
    satirlar.append([BUGUN, bilesen, ne, deger, birim, kac_kez, veri, "kanit/depolama_olcum.txt", not_])


# ── 1) Ham JSON
ham = spark.read.schema(SEMA).option("basePath", HAM).json(HAM + "tarih=*/")
satir = ham.count()
json_bayt, json_dosya = boyut(HAM)
print(f"Ham JSON: {satir:,} satır · {json_dosya} dosya · {json_bayt:,} bayt ({json_bayt/1e6:.1f} MB)")
kaydet("ham JSONL (S3)", "toplam boyut", json_bayt, "bayt", 1, f"{satir} satır, {json_dosya} dosya")

# ── 2) Parquet yaz (3 kodek)
bicimler = {"JSON": ("json", HAM)}
for kodek in KODEKLER:
    hedef = f"{CIKTI}/{kodek}"
    t0 = time.time()
    (ham.write.mode("overwrite").option("compression", kodek).partitionBy("tarih").parquet(hedef))
    sure = time.time() - t0
    b, d = boyut(hedef)
    print(f"Parquet {kodek:<6}: yazma {sure:6.1f} s · {d} dosya · {b:,} bayt ({b/1e6:.1f} MB) · "
          f"JSON'a oran {json_bayt/b:.2f}× · olay başına {b/satir:.2f} bayt")
    kaydet(f"Parquet {kodek}", "yazma süresi (JSON'dan)", f"{sure:.1f}", "s", 1, f"{satir} satır")
    kaydet(f"Parquet {kodek}", "toplam boyut", b, "bayt", 1, f"{satir} satır, {d} dosya")
    kaydet(f"Parquet {kodek}", "olay başına boyut", f"{b/satir:.2f}", "bayt", 1, f"{satir} satır")
    kaydet(f"Parquet {kodek}", "sıkıştırma oranı (JSON bayt / Parquet bayt)", f"{json_bayt/b:.2f}", "kat", 1, f"{satir} satır")
    bicimler[f"Parquet {kodek}"] = ("parquet", hedef)


def oku(tur, yol):
    if tur == "json":
        return spark.read.schema(SEMA).option("basePath", yol).json(yol + "tarih=*/")
    return spark.read.parquet(yol)


# Sorgular: S2 için gerçek bir gün ve en yoğun mağazayı veriden seç
gunler = sorted(r["tarih"] for r in ham.select("tarih").distinct().collect())
GUN = str(gunler[len(gunler) // 2])
MAGAZA = 10


def s1(df):
    return (df.filter(F.col("tur") == "satis").groupBy("magaza_id")
              .agg(F.round(F.sum(F.col("adet") * F.col("birim_fiyat")), 2).alias("ciro"))
              .orderBy("magaza_id").collect())


def s2(df):
    return (df.filter((F.col("tarih") == GUN) & (F.col("magaza_id") == MAGAZA) & (F.col("tur") == "satis"))
              .agg(F.round(F.sum(F.col("adet") * F.col("birim_fiyat")), 2).alias("ciro")).collect())


print(f"\nSorgular: S1 = magaza_id başına ciro · S2 = tarih {GUN}, magaza_id {MAGAZA} cirosu · her biri {TEKRAR} kez")
sonuc_ilk = {}
for ad, (tur, yol) in bicimler.items():
    df = oku(tur, yol)
    for sorgu_ad, sorgu in [("S1", s1), ("S2", s2)]:
        sureler = []
        for _ in range(TEKRAR):
            t0 = time.time()
            sonuc = sorgu(df)
            sureler.append(time.time() - t0)
        sonuc_ilk.setdefault(sorgu_ad, {})[ad] = sonuc
        ort = statistics.mean(sureler)
        print(f"  {ad:<15} {sorgu_ad}: " + " · ".join(f"{s:.2f}" for s in sureler) + f" s  → ortalama {ort:.2f} s")
        kaydet(ad, f"{sorgu_ad} sorgu süresi (ortalama)", f"{ort:.2f}", "s", TEKRAR, f"{satir} satır",
               "tüm süreler: " + " / ".join(f"{s:.2f}" for s in sureler))

# Sonuçlar her biçimde aynı mı? (biçim değişince cevap değişmemeli)
for sorgu_ad, sonuclar in sonuc_ilk.items():
    degerler = list(sonuclar.values())
    ayni = all(d == degerler[0] for d in degerler)
    print(f"  {sorgu_ad} sonucu tüm biçimlerde aynı mı: {'EVET' if ayni else 'HAYIR'}")
print("\nS1 sonucu (magaza_id → ciro):")
for r in sonuc_ilk["S1"]["JSON"]:
    print(f"  magaza_id {str(r['magaza_id']):>4}: {r['ciro']:,.2f}")
print(f"S2 sonucu: {sonuc_ilk['S2']['JSON'][0]['ciro']}")

# Şema çıkarımının maliyeti: aynı S1 sorgusu, JSON şema VERİLMEDEN (Spark tüm veriyi bir kez fazladan okur)
t0 = time.time()
cikarim = spark.read.option("basePath", HAM).json(HAM + "tarih=*/")
t_sema = time.time() - t0
s1(cikarim)
t_toplam = time.time() - t0
print(f"\nJSON şema çıkarımıyla: okuma+çıkarım {t_sema:.2f} s · S1 dahil toplam {t_toplam:.2f} s (1 kez)")
kaydet("JSON (şema çıkarımı)", "şema çıkarımı süresi", f"{t_sema:.2f}", "s", 1, f"{satir} satır")
kaydet("JSON (şema çıkarımı)", "çıkarım + S1 toplam süre", f"{t_toplam:.2f}", "s", 1, f"{satir} satır")

# Fiziksel planlar: ReadSchema (yalnız gereken sütunlar), PushedFilters ve PartitionFilters görünsün
import contextlib, io
tampon = io.StringIO()
with contextlib.redirect_stdout(tampon):
    print("=== S1 · Parquet zstd ===")
    df = oku("parquet", f"{CIKTI}/zstd")
    (df.filter(F.col("tur") == "satis").groupBy("magaza_id")
       .agg(F.sum(F.col("adet") * F.col("birim_fiyat"))).explain(mode="formatted"))
    print("\n=== S2 · Parquet zstd ===")
    (df.filter((F.col("tarih") == GUN) & (F.col("magaza_id") == MAGAZA) & (F.col("tur") == "satis"))
       .agg(F.sum(F.col("adet") * F.col("birim_fiyat"))).explain(mode="formatted"))
    print("\n=== S1 · JSON (elle şema) ===")
    (oku("json", HAM).filter(F.col("tur") == "satis").groupBy("magaza_id")
       .agg(F.sum(F.col("adet") * F.col("birim_fiyat"))).explain(mode="formatted"))
with open("/kit/kanit/explain-0-format.txt", "w", encoding="utf-8") as f:
    f.write(tampon.getvalue())
print("explain çıktıları: kanit/explain-0-format.txt")

yeni = not os.path.exists(OLCUMLER)
with open(OLCUMLER, "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if yeni:
        w.writerow(["tarih", "bilesen", "ne_olculdu", "deger", "birim", "kac_kez", "veri_boyutu", "kaynak_dosya", "not"])
    w.writerows(satirlar)
print(f"\n✓ {len(satirlar)} ölçüm kanit/olcumler.csv dosyasına eklendi")
spark.stop()
