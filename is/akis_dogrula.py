# -*- coding: utf-8 -*-
"""Z8 · Akış sonuçlarını Kafka'daki gerçek veriyle karşılaştırır (toplu okuma = "doğru cevap").

Kafka konusunu baştan sona TOPLU okur ve şunları hesaplar:
  • mesaj sayısı, farklı olay_id (= SHA-256(değer baytları)), fazladan kopya, karantina kuralına uyan kayıt
  • ürün başına doğru stok = açılış stoğu + Σ işaretli hareket (tekrarlar AYIKLANMIŞ)
  • aynı stok, tekrarlar AYIKLANMADAN (tekrarın etkisi, Adım 5c)
Sonra akış işinin yazdığı Delta tablolarıyla (defter, stok_canli, karantina) karşılaştırır:
  kayıp / fazladan olay, defter toplamından yeniden hesaplanan stok, akışın yazdığı stok.
İsteğe bağlı: MongoDB stok_canli koleksiyonu (bağlayıcı yüklüyse, --mongo-db verilirse).

Çalıştırma: docker compose exec spark spark-submit is/akis_dogrula.py --konu <konu> [--etiket <etiket>]
"""
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--konu", default="satislar")
ap.add_argument("--etiket", default="")
ap.add_argument("--mongo-db", default="", help="verilirse MongoDB stok_canli da karşılaştırılır")
ap.add_argument("--mongo-uri", default="mongodb://mongo:27017")
ap.add_argument("--tekrar-etkisi", action="store_true", help="ürün başına tekrarlı/tekrarsız stok farkını da yaz")
a = ap.parse_args()

ek = f"{a.etiket}/" if a.etiket else ""
TABLO = f"s3a://tablolar/{'deney/' + ek if ek else ''}"
SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"

spark = SparkSession.builder.appName("akis-dogrula").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

ham = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", a.konu).option("startingOffsets", "earliest").option("endingOffsets", "latest").load())
k = (ham.select(F.sha2("value", 256).alias("olay_id"), F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
        .select("olay_id", "o.*").withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
gecerli_kosul = F.coalesce(F.col("olay_zamani").isNotNull() & F.col("urun_id").isNotNull() & F.col("tur").isNotNull()
                           & F.col("adet").isNotNull() & F.col("tur").isin("satis", "iade", "stok_girisi"), F.lit(False))
k = k.withColumn("gecerli", gecerli_kosul).withColumn(
    "hareket", F.when(F.col("tur") == "satis", -F.col("adet")).otherwise(F.col("adet"))).cache()

mesaj = k.count()
farkli = k.select("olay_id").distinct().count()
gecerli_tekil = k.filter("gecerli").dropDuplicates(["olay_id"]).cache()
n_gecerli = gecerli_tekil.count()
n_karantina_mesaj = k.filter(~F.col("gecerli")).count()
print(f"KAFKA '{a.konu}': mesaj {mesaj} · farklı olay_id {farkli} · fazladan kopya {mesaj - farkli} · "
      f"geçerli tekil olay {n_gecerli} · kurala uymayan mesaj {n_karantina_mesaj}")

baslangic = spark.read.option("header", True).schema("urun_id INT, baslangic_stok INT").csv("s3a://ham/satis_baslangic_stok.csv")
dogru = (gecerli_tekil.groupBy("urun_id").agg(F.sum("hareket").alias("net_dogru"))
         .join(baslangic, "urun_id", "left").withColumn("stok_dogru", F.col("baslangic_stok") + F.col("net_dogru")))
tekrarli = (k.filter("gecerli").groupBy("urun_id").agg(F.sum("hareket").alias("net_tekrarli")))

# Tekrarın etkisi (tekrar ayıklanmasaydı stok ne olurdu?)
fark = dogru.join(tekrarli, "urun_id").withColumn("fark", F.col("net_tekrarli") - F.col("net_dogru"))
ozet = fark.agg(F.sum(F.abs("fark")).alias("toplam_mutlak_fark"), F.sum("fark").alias("toplam_fark"),
                F.sum(F.when(F.col("fark") != 0, 1).otherwise(0)).alias("etkilenen_urun")).first()
print(f"TEKRAR ETKİSİ: ayıklanmasaydı {ozet.etkilenen_urun} üründe stok farklı olurdu · "
      f"toplam fark {ozet.toplam_fark} adet · mutlak fark toplamı {ozet.toplam_mutlak_fark} adet")
if a.tekrar_etkisi:
    print("  en çok etkilenen 10 ürün (urun_id, doğru stok, tekrarlı stok, fark):")
    for r in fark.withColumn("stok_tekrarli", F.col("baslangic_stok") + F.col("net_tekrarli")) \
                 .orderBy(F.abs("fark").desc(), "urun_id").limit(10).collect():
        print(f"    {r.urun_id:>4}  {r.stok_dogru:>8}  {r.stok_tekrarli:>8}  {r.fark:>+6}")

# ── Akışın Delta tabloları ───────────────────────────────────────────────────
try:
    defter = spark.read.format("delta").load(TABLO + "stok_hareketleri").cache()
except Exception as e:
    print(f"defter okunamadı ({TABLO}stok_hareketleri): {str(e)[:200]}")
    raise SystemExit(0)
n_defter = defter.count()
n_defter_farkli = defter.select("olay_id").distinct().count()
eksik = gecerli_tekil.select("olay_id").subtract(defter.select("olay_id")).count()
fazla = defter.select("olay_id").subtract(gecerli_tekil.select("olay_id")).count()
print(f"DEFTER {TABLO}stok_hareketleri: satır {n_defter} · farklı olay_id {n_defter_farkli} · "
      f"defterde iki kez olan {n_defter - n_defter_farkli} · Kafka'da olup defterde olmayan (kayıp) {eksik} · "
      f"defterde olup Kafka'da olmayan {fazla}")

defter_stok = (defter.groupBy("urun_id").agg(F.sum("hareket").alias("net_defter"))
               .join(baslangic, "urun_id", "left").withColumn("stok_defter", F.col("baslangic_stok") + F.col("net_defter")))
akis_stok = spark.read.format("delta").load(TABLO + "stok_canli").select("urun_id", F.col("guncel_stok").alias("stok_akis"))
k3 = dogru.join(defter_stok, "urun_id", "full").join(akis_stok, "urun_id", "full")
u = k3.agg(F.count("*").alias("urun"),
           F.sum(F.when(F.col("stok_dogru").eqNullSafe(F.col("stok_defter")), 0).otherwise(1)).alias("dogru_defter_farkli"),
           F.sum(F.when(F.col("stok_dogru").eqNullSafe(F.col("stok_akis")), 0).otherwise(1)).alias("dogru_akis_farkli"),
           F.sum("stok_dogru").alias("t_dogru"), F.sum("stok_defter").alias("t_defter"), F.sum("stok_akis").alias("t_akis")).first()
print(f"STOK (hareketi olan {u.urun} ürün): doğru≠defter {u.dogru_defter_farkli} ürün · doğru≠akış {u.dogru_akis_farkli} ürün · "
      f"toplam stok doğru {u.t_dogru} / defterden {u.t_defter} / akış çıktısı {u.t_akis}")
for r in k3.filter(~F.col("stok_dogru").eqNullSafe(F.col("stok_akis"))).orderBy("urun_id").limit(5).collect():
    print(f"  fark örneği: ürün {r.urun_id} doğru {r.stok_dogru} defter {r.stok_defter} akış {r.stok_akis}")

try:
    kar = spark.read.format("delta").load(TABLO + "akis_karantina")
    print(f"KARANTİNA: satır {kar.count()} · farklı olay_id {kar.select('olay_id').distinct().count()} "
          f"(Kafka'da kurala uymayan mesaj {n_karantina_mesaj})")
    kar.groupBy("neden").count().orderBy("neden").show(truncate=False)
except Exception as e:
    print(f"karantina okunamadı: {str(e)[:120]}")

if a.mongo_db:
    m = (spark.read.format("mongodb").option("connection.uri", a.mongo_uri).option("database", a.mongo_db)
         .option("collection", "stok_canli").load().select(F.col("_id").cast("int").alias("urun_id"),
                                                             F.col("guncel_stok").alias("stok_mongo")))
    km = dogru.join(m, "urun_id", "full")
    r = km.agg(F.count("*").alias("n"), F.sum(F.when(F.col("stok_dogru").eqNullSafe(F.col("stok_mongo")), 0).otherwise(1)).alias("farkli"),
               F.sum("stok_mongo").alias("t")).first()
    print(f"MONGODB {a.mongo_db}.stok_canli: {r.n} ürün · doğru≠mongo {r.farkli} ürün · toplam stok {r.t}")

# ── Defterin Delta geçmişi: hangi yığın kaç satır ekledi? (yeniden başlatmada aynı yığın iki kez işlendi mi?) ──
if a.tekrar_etkisi or True:
    from delta.tables import DeltaTable
    g = DeltaTable.forPath(spark, TABLO + "stok_hareketleri").history().select(
        "version", "timestamp", "operation",
        F.coalesce(F.col("operationMetrics.numTargetRowsInserted"), F.col("operationMetrics.numOutputRows")).alias("eklenen"),
        F.col("operationMetrics.numSourceRows").alias("kaynak_satir")).orderBy("version")
    print("DEFTER GEÇMİŞİ (sürüm, zaman, işlem, eklenen satır, MERGE kaynağındaki satır):")
    for r in g.collect():
        print(f"  v{r.version:<3} {r.timestamp}  {r.operation:<6} eklenen {r.eklenen:>5}  kaynak {r.kaynak_satir}")
    print("defterde yığın başına satır:", {r.yigin_no: r['count'] for r in defter.groupBy("yigin_no").count().orderBy("yigin_no").collect()})
