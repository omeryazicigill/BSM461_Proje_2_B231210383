# -*- coding: utf-8 -*-
"""stok_canli tablosundaki gecikme_sn (olayın Kafka'ya girişi → güncel stoğun yazılması) dağılımı.
Delta zaman yolculuğuyla tablonun TÜM sürümlerindeki satırlara bakılır (her yığında değişen ürünler).
Çalıştırma: docker compose exec spark spark-submit analiz/stok_gecikme.py s3a://tablolar/deney/tepe/stok_canli"""
import sys
from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable
spark = SparkSession.builder.appName("stok-gecikme").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
yol = sys.argv[1]
son = DeltaTable.forPath(spark, yol).history(1).first().version
df = None
for v in range(0, son + 1):
    s = spark.read.format("delta").option("versionAsOf", v).load(yol)
    df = s if df is None else df.unionByName(s)
# Her (urun_id, yigin_no) bir kez yazıldı; sürümler arasında tekrar eden satırları ayıkla
g = df.dropDuplicates(["urun_id", "yigin_no"])
q = g.select(F.percentile_approx("gecikme_sn", [0.5, 0.95, 0.99], 1000).alias("p"), F.max("gecikme_sn").alias("en_cok"),
             F.count("*").alias("n")).first()
print(f"{yol}: {q.n} (ürün, yığın) güncellemesi · gecikme_sn medyan {q.p[0]} · p95 {q.p[1]} · p99 {q.p[2]} · en çok {q.en_cok}")
print("not: gecikme = yığındaki EN SON olayın Kafka zamanı → yazma anı. Yığının ilk olayı için gecikme, tetik aralığı kadar fazladır.")
