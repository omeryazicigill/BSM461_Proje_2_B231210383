# -*- coding: utf-8 -*-
"""Bir Delta tablosunun son sürümlerini gösterir (işlem ve satır ölçümleri).
Çalıştırma: docker compose exec spark spark-submit analiz/delta_gecmis_goster.py <yol> [kaç_sürüm]"""
import sys
from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable
spark = SparkSession.builder.appName("delta-gecmis").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
yol, n = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 5
print(f"{yol}: satır {spark.read.format('delta').load(yol).count()}")
for r in DeltaTable.forPath(spark, yol).history(n).orderBy("version").collect():
    m = {k: v for k, v in (r.operationMetrics or {}).items() if k in
         ("numOutputRows", "numTargetRowsInserted", "numTargetRowsUpdated", "numSourceRows", "numTargetRowsCopied")}
    print(f"  v{r.version} {r.timestamp} {r.operation} {m}")
