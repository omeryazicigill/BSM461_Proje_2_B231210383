# -*- coding: utf-8 -*-
"""Z11 · Kırılma deneyi B için YALNIZCA OKUYAN toplu iş: S3 dururken Spark ne yapar?

Neden ayrı bir iş? is/toplu_is.py çıktıları "overwrite" ile yazar; S3 yazma ortasında durdurulursa asıl tablolar
yarım kalabilir. Bu iş hiçbir şey YAZMAZ: s3a://ham/satis/ ham JSON'unu (3 milyon satır) tekrar tekrar okuyup
gün başına satır sayar. Her turun başını, sonunu ve hatayı zaman damgasıyla yazar.

Çalıştırma:  docker compose exec spark spark-submit is/kirilma_s3_okuma.py --tur 12
(analiz/kirilma_s3.sh içinden; S3 o sırada docker compose stop s3 ile durdurulur)
"""
import argparse, time
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--tur", type=int, default=12, help="kaç kez okunsun")
a = ap.parse_args()

spark = SparkSession.builder.appName("kirilma-s3-okuma").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def zaman():
    return datetime.now(timezone.utc).strftime("%H:%M:%S")


son_basari = time.time()
for i in range(1, a.tur + 1):
    bas = time.time()
    print(f"[{zaman()}] tur {i} başladı", flush=True)
    try:
        # Okuma + toplama (eylem). Önbellek yok: her tur S3'e yeniden gider.
        satir = (spark.read.text("s3a://ham/satis/")
                 .select(F.get_json_object("value", "$.olay_zamani").substr(1, 10).alias("gun"))
                 .groupBy("gun").count().collect())
        toplam = sum(r["count"] for r in satir)
        son_basari = time.time()
        print(f"[{zaman()}] tur {i} BAŞARILI · {toplam:,} satır, {len(satir)} gün · {time.time() - bas:.1f} sn", flush=True)
    except Exception as e:                       # S3 yokken beklenen yol
        ilk = str(e).strip().splitlines()
        print(f"[{zaman()}] tur {i} HATA · {time.time() - bas:.1f} sn sonra · son başarıdan {time.time() - son_basari:.0f} sn sonra",
              flush=True)
        print(f"    tür: {type(e).__name__}", flush=True)
        for s in [x for x in ilk if any(k in x for k in ("Exception", "Error", "refused", "resolve", "timed out", "Unable"))][:4]:
            print(f"    {s.strip()[:300]}", flush=True)
    time.sleep(5)
print(f"[{zaman()}] iş bitti", flush=True)
spark.stop()
