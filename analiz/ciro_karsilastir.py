# -*- coding: utf-8 -*-
"""Kesin (append) ve geçici (update) ciro tablolarını karşılaştırır; ikisi de Kafka'daki doğru toplamla.
Çalıştırma: docker compose exec spark spark-submit analiz/ciro_karsilastir.py <etiket> <konu> <pencere>"""
import sys
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName("ciro-karsilastir").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
et, konu, pencere = sys.argv[1], sys.argv[2], sys.argv[3]
T = f"s3a://tablolar/deney/{et}/"
kesin = spark.read.format("delta").load(T + "magaza_saatlik_ciro")
gecici = spark.read.format("delta").load(T + "magaza_saatlik_ciro_gecici")
print(f"kesin satır {kesin.count()} · farklı (magaza_id, saat) {kesin.select('magaza_id','saat').distinct().count()} · "
      f"pencere aralığı {kesin.agg(F.min('saat'), F.max('saat')).first()}")
print(f"geçici satır {gecici.count()}")
SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"
k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", konu)
     .option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
     .select(F.sha2("value", 256).alias("olay_id"), F.from_json(F.col("value").cast("string"), SEMA).alias("o")).select("olay_id", "o.*")
     .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
     .filter(F.coalesce(F.col("olay_zamani").isNotNull() & F.col("urun_id").isNotNull() & F.col("adet").isNotNull()
                        & F.col("tur").isin("satis", "iade") & F.col("magaza_id").isNotNull() & F.col("birim_fiyat").isNotNull(), F.lit(False)))
     .dropDuplicates(["olay_id"]))
tutar = F.col("adet") * F.col("birim_fiyat")
dogru = (k.groupBy(F.window("olay_zamani", pencere).start.alias("saat"), "magaza_id")
          .agg(F.round(F.sum(F.when(F.col("tur") == "satis", tutar).otherwise(0.0)), 2).alias("brut_dogru"),
               F.count("*").alias("olay_dogru")))
j = (kesin.select("magaza_id", "saat", F.col("brut_ciro").alias("brut_kesin"), F.col("olay_sayisi").alias("olay_kesin"))
     .join(gecici.select("magaza_id", "saat", F.col("brut_ciro").alias("brut_gecici"), F.col("olay_sayisi").alias("olay_gecici")),
           ["magaza_id", "saat"], "left")
     .join(dogru, ["magaza_id", "saat"], "left"))
r = j.agg(F.count("*").alias("n"),
          F.sum(F.when(F.abs(F.col("brut_kesin") - F.col("brut_gecici")) < 0.01, 0).otherwise(1)).alias("kesin_gecici_farkli"),
          F.sum("olay_kesin").alias("ok"), F.sum("olay_dogru").alias("od"),
          F.sum(F.when(F.col("olay_kesin") == F.col("olay_dogru"), 0).otherwise(1)).alias("kesin_dogru_farkli")).first()
print(f"kesin pencerelerde: {r.n} (mağaza, pencere) · kesin≠geçici {r.kesin_gecici_farkli} · olay sayısı kesin {r.ok} / "
      f"Kafka'daki doğru {r.od} (fark = watermark dışı kalan geç olaylar) · olay sayısı farklı pencere {r.kesin_dogru_farkli}")
