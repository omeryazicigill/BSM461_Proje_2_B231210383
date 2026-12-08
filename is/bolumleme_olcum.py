# -*- coding: utf-8 -*-
"""Z3 + Z4 — BÖLÜMLEME ADAYLARI, SICAK NOKTA, TUZLAMA ve S3 DOSYA DÜZENİ.

Ne yapar?  (ham veri: s3a://ham/satis/, 3 milyon satır, elle verilen şema)
  A) Her bölümleme adayı için: kaç farklı anahtar var, en büyük anahtar toplamın yüzde kaçı,
     8 kovaya dağıtınca (pmod(hash(anahtar), 8)) kova başına satır ve "en dolu ÷ ortalama".
     Adaylar: tarih, magaza_id, urun_id, tur, (magaza_id, urun_id), (tarih, magaza_id).
  B) Kafka benzetimi: üretici urun_id'yi anahtar yapar; confluent-kafka (librdkafka) varsayılan
     bölümleyicisi anahtarın CRC32'sini kullanır (50 gerçek mesajla doğrulandı: 50/50 eşleşti).
     8 bölümde dağılım: crc32(urun_id metni) mod 8.
  C) Tuzlama: urun_id'ye 0..N-1 arası rastgele "tuz" eklenir (N = 4 ve 8) → dağılım yeniden ölçülür.
     Ayrıca bileşik anahtar (urun_id, magaza_id) denenir.
  D) S3 dosya düzeni (Z4): aynı veri farklı sütunlarla bölümlenerek Parquet (zstd) yazılır;
     dosya sayısı, en küçük / ortalama / en büyük dosya boyutu ve yazma süresi ölçülür.
     Küçük dosya sorunu için urun_id düzeninde "önce repartition" çözümü ÖNCE/SONRA ölçülür.
  Sonuçlar kanit/olcumler.csv dosyasına eklenir.

Çalıştırma:
  docker compose exec spark spark-submit is/bolumleme_olcum.py
"""
import csv
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

HAM = "s3a://ham/satis/"
CIKTI = "s3a://islenmis/bolumleme"
OLCUMLER = "/kit/kanit/olcumler.csv"
KAYNAK = "kanit/bolumleme_olcum.txt"
BUGUN = datetime.now(timezone.utc).strftime("%Y-%m-%d")
KOVA = 8

SEMA = StructType([
    StructField("olay_zamani", StringType()), StructField("siparis_id", StringType()),
    StructField("magaza_id", LongType()), StructField("urun_id", LongType()),
    StructField("adet", LongType()), StructField("birim_fiyat", DoubleType()),
    StructField("tur", StringType()),
])

spark = SparkSession.builder.appName("z3-bolumleme").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm
hconf = spark._jsc.hadoopConfiguration()
olcum = []


def kaydet(bilesen, ne, deger, birim, veri, not_=""):
    olcum.append([BUGUN, bilesen, ne, deger, birim, 1, veri, KAYNAK, not_])


ham = spark.read.schema(SEMA).option("basePath", HAM).json(HAM + "tarih=*/").cache()
N = ham.count()
print(f"Ham veri: {N:,} satır\n")


def kova_dagilimi(df, kova_ifadesi, ad):
    """8 kovaya dağıtım: kova başına satır, en dolu ÷ ortalama."""
    say = {r["kova"]: r["n"] for r in df.select(kova_ifadesi.alias("kova")).groupBy("kova").agg(F.count("*").alias("n")).collect()}
    sayilar = [say.get(i, 0) for i in range(KOVA)]
    ort = N / KOVA
    oran = max(sayilar) / ort
    print(f"    {ad:<34} kovalar: " + " ".join(f"{s:>7,}" for s in sayilar) + f"   en dolu ÷ ortalama = {oran:.2f}")
    return oran, sayilar


# ── A) Bölümleme adayları
print("── A) Bölümleme adayları (8 kova, pmod(hash(anahtar), 8))")
ADAYLAR = {"tarih": ["tarih"], "magaza_id": ["magaza_id"], "urun_id": ["urun_id"], "tur": ["tur"],
           "(magaza_id, urun_id)": ["magaza_id", "urun_id"], "(tarih, magaza_id)": ["tarih", "magaza_id"]}
for ad, sutunlar in ADAYLAR.items():
    gruplar = ham.groupBy(*sutunlar).agg(F.count("*").alias("n"))
    farkli = gruplar.count()
    en = gruplar.orderBy(F.desc("n")).first()
    pay = 100 * en["n"] / N
    anahtar = ", ".join(str(en[s]) for s in sutunlar)
    print(f"  {ad:<22} farklı anahtar: {farkli:>6,} · en büyük anahtar ({anahtar}): {en['n']:,} satır = %{pay:.2f}")
    oran, _ = kova_dagilimi(ham, F.pmod(F.hash(*[F.col(s) for s in sutunlar]), F.lit(KOVA)), ad)
    kaydet(f"bölümleme adayı {ad}", "farklı anahtar sayısı", farkli, "adet", f"{N} satır")
    kaydet(f"bölümleme adayı {ad}", "en büyük anahtarın payı", f"{pay:.2f}", "%", f"{N} satır", f"anahtar = {anahtar}")
    kaydet(f"bölümleme adayı {ad}", "8 kovada en dolu ÷ ortalama", f"{oran:.2f}", "kat", f"{N} satır", "pmod(hash,8)")

# ── B) Kafka benzetimi
print("\n── B) Kafka benzetimi: anahtar urun_id, 8 bölüm, crc32(anahtar) mod 8 (librdkafka varsayılanı)")
# Üretici null urun_id için anahtarı "None" metni yapar (uretici.py satır 294)
kafka_anahtar = F.coalesce(F.col("urun_id").cast("string"), F.lit("None"))
oran_kafka, sayilar_kafka = kova_dagilimi(ham, F.pmod(F.crc32(kafka_anahtar), F.lit(KOVA)), "Kafka urun_id (crc32)")
en_bolum = max(range(KOVA), key=lambda i: sayilar_kafka[i])
u1_bolum = ham.filter(F.col("urun_id") == 1).select(F.pmod(F.crc32(F.lit("1")), F.lit(KOVA))).first()[0]
u1 = ham.filter(F.col("urun_id") == 1).count()
print(f"    en dolu bölüm: {en_bolum} ({sayilar_kafka[en_bolum]:,} satır) · urun_id 1 → bölüm {u1_bolum} "
      f"· urun_id 1 tek başına {u1:,} satır = %{100*u1/N:.2f} = o bölümün %{100*u1/sayilar_kafka[u1_bolum]:.1f}'i")
kaydet("Kafka benzetimi urun_id", "8 bölümde en dolu ÷ ortalama", f"{oran_kafka:.2f}", "kat", f"{N} satır", "crc32 mod 8")
kaydet("Kafka benzetimi urun_id", "urun_id 1'in toplamdaki payı", f"{100*u1/N:.2f}", "%", f"{N} satır", f"bölüm {u1_bolum}")

# ── C) Tuzlama ve bileşik anahtar
print("\n── C) Sıcak nokta çözümleri (8 kova)")
for tuz in (4, 8):
    tuzlu = F.concat_ws("_", F.col("urun_id").cast("string"), F.floor(F.rand(42) * tuz).cast("string"))
    oran, _ = kova_dagilimi(ham, F.pmod(F.crc32(tuzlu), F.lit(KOVA)), f"urun_id + tuz (N={tuz})")
    kaydet(f"tuzlama urun_id N={tuz}", "8 kovada en dolu ÷ ortalama", f"{oran:.2f}", "kat", f"{N} satır", "crc32(urun_id_tuz) mod 8")
# Yalnız en sıcak ürünleri tuzla (urun_id 1–3): soğuk anahtarların sırası/yerleşimi bozulmaz
seçici = F.when(F.col("urun_id") <= 3, F.concat_ws("_", F.col("urun_id").cast("string"),
                                                     F.floor(F.rand(42) * 8).cast("string"))).otherwise(kafka_anahtar)
oran, _ = kova_dagilimi(ham, F.pmod(F.crc32(seçici), F.lit(KOVA)), "yalnız urun_id 1–3 tuzlu (N=8)")
kaydet("seçici tuzlama urun_id 1-3 N=8", "8 kovada en dolu ÷ ortalama", f"{oran:.2f}", "kat", f"{N} satır")
bilesik = F.concat_ws("_", kafka_anahtar, F.col("magaza_id").cast("string"))
oran, _ = kova_dagilimi(ham, F.pmod(F.crc32(bilesik), F.lit(KOVA)), "bileşik (urun_id, magaza_id)")
kaydet("bileşik anahtar (urun_id, magaza_id)", "8 kovada en dolu ÷ ortalama", f"{oran:.2f}", "kat", f"{N} satır", "crc32 mod 8")

# Tuzlamanın bedeli: iki aşamalı toplama. Aynı sonucu verdiğini ve süreyi ölç.
t0 = time.time()
duz = {r["urun_id"]: r["adet"] for r in ham.filter("tur = 'satis'").groupBy("urun_id").agg(F.sum("adet").alias("adet")).collect()}
t_duz = time.time() - t0
t0 = time.time()
asama1 = (ham.filter("tur = 'satis'").withColumn("tuz", F.floor(F.rand(42) * 8))
             .groupBy("urun_id", "tuz").agg(F.sum("adet").alias("kismi")))
iki = {r["urun_id"]: r["adet"] for r in asama1.groupBy("urun_id").agg(F.sum("kismi").alias("adet")).collect()}
t_iki = time.time() - t0
print(f"\n  Ürün başına satış adedi: düz groupBy {t_duz:.2f} s · tuzlu iki aşamalı {t_iki:.2f} s · sonuç aynı mı: "
      f"{'EVET' if duz == iki else 'HAYIR'}  (1 kez, önbellekteki veriyle)")
kaydet("groupBy urun_id düz", "süre", f"{t_duz:.2f}", "s", f"{N} satır", "önbellekteki veri, 1 kez")
kaydet("groupBy urun_id tuzlu iki aşamalı", "süre", f"{t_iki:.2f}", "s", f"{N} satır", "önbellekteki veri, 1 kez")


# ── D) S3 dosya düzeni (Parquet zstd)
def dosyalar(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol)
    it = p.getFileSystem(hconf).listFiles(p, True)
    b = []
    while it.hasNext():
        f = it.next()
        if f.getPath().getName().endswith(".parquet"):
            b.append(f.getLen())
    return b


print("\n── D) S3 dosya düzeni: aynı veri, farklı bölümleme sütunu (Parquet zstd)")
DUZENLER = [("tarih", ["tarih"], False), ("magaza_id", ["magaza_id"], False), ("urun_id", ["urun_id"], False),
            ("urun_id + repartition", ["urun_id"], True), ("tarih, magaza_id", ["tarih", "magaza_id"], False)]
for ad, sutunlar, onceden in DUZENLER:
    hedef = f"{CIKTI}/{ad.replace(', ', '_').replace(' + ', '_')}"
    df = ham.repartition(*sutunlar) if onceden else ham
    t0 = time.time()
    df.write.mode("overwrite").option("compression", "zstd").partitionBy(*sutunlar).parquet(hedef)
    sure = time.time() - t0
    b = dosyalar(hedef)
    print(f"  {ad:<24} {len(b):>6,} dosya · toplam {sum(b)/1e6:6.1f} MB · en küçük {min(b)/1e3:8.1f} kB · "
          f"ortalama {sum(b)/len(b)/1e3:8.1f} kB · en büyük {max(b)/1e6:6.2f} MB · yazma {sure:5.1f} s")
    kaydet(f"S3 düzeni {ad}", "dosya sayısı", len(b), "adet", f"{N} satır", "Parquet zstd")
    kaydet(f"S3 düzeni {ad}", "ortalama dosya boyutu", f"{sum(b)/len(b):.0f}", "bayt", f"{N} satır", "Parquet zstd")
    kaydet(f"S3 düzeni {ad}", "toplam boyut", sum(b), "bayt", f"{N} satır", "Parquet zstd")
    kaydet(f"S3 düzeni {ad}", "yazma süresi", f"{sure:.1f}", "s", f"{N} satır", "Parquet zstd")

yeni = not os.path.exists(OLCUMLER)
with open(OLCUMLER, "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if yeni:
        w.writerow(["tarih", "bilesen", "ne_olculdu", "deger", "birim", "kac_kez", "veri_boyutu", "kaynak_dosya", "not"])
    w.writerows(olcum)
print(f"\n✓ {len(olcum)} ölçüm kanit/olcumler.csv dosyasına eklendi")
spark.stop()
