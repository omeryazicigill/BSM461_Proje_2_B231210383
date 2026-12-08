# -*- coding: utf-8 -*-
"""Z7 — DELTA LAKE: sürümler, zaman yolculuğu ve yarıda kesilen yazma deneyi.

Adımlar (--adim):
  surumler     Temiz satış verisini (is/toplu_is.py'nin yazdığı s3a://islenmis/satis/) yeni bir Delta
               tablosuna yazar → sürüm 0. Ardından İKİNCİ YAZMA: "hatalı yükleme" senaryosu — son günün
               verisi yanlışlıkla bir kez daha eklenir (append) → sürüm 1. DESCRIBE HISTORY, versionAsOf ile
               sürüm 0'ı okuma, iki sürümün satır sayısı ve farkı (exceptAll). Son olarak RESTORE ile
               sürüm 0'a geri dönülür → sürüm 2.
  yeni-gun     Ödevin önerdiği ikinci yazma: sürüm 0 = son gün HARİÇ bütün günler; sürüm 1 = son günün
               eklenmesi (append, "yeni bir gün geldi"). Gün gün sayımlar iki sürümde karşılaştırılır.
               Tablo: s3a://tablolar/satis_z7_gun
  hazirla      Kesme deneyi için iki hedefi aynı temiz veriyle hazırlar:
                 s3a://tablolar/satis_kesme      (Delta)
                 s3a://islenmis/satis_kesme_pq/  (düz Parquet klasörü)
  buyuk-delta  Büyük bir ÜZERİNE YAZMA (overwrite) başlatır: temiz veri × KAT, Delta tablosuna.
  buyuk-parquet Aynı büyük üzerine yazma, düz Parquet klasörüne.
               (Bu iki adım dışarıdan "kill -9" ile YARIDA KESİLİR — bkz. docs/delta_lake.md)
  gecmis       Ana tablonun (s3a://tablolar/satis, is/toplu_is.py yazar) geçmişi + kesme tablosunda
               VACUUM DRY RUN (yalnızca LİSTELER, hiçbir dosya silinmez).
  kontrol      Kesmeden sonra iki hedefi okur: satır sayısı, Delta sürümü, S3'teki dosyalar.

Çalıştırma örneği:
  docker compose exec spark spark-submit is/delta_tablo.py --adim yeni-gun
  docker compose exec spark spark-submit is/delta_tablo.py --adim surumler
  bash analiz/kesme_deneyi.sh            (hazirla + buyuk-* + kill -9 + kontrol)
"""
import argparse
import time

from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--adim", required=True, choices=["gecmis", "surumler", "yeni-gun", "hazirla", "buyuk-delta", "buyuk-parquet", "kontrol"])
ap.add_argument("--kat", type=int, default=12, help="büyük yazmada temiz verinin kaç katı yazılsın")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"z7-{a.adim}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()

TEMIZ = "s3a://islenmis/satis/"                 # toplu_is.py çıktısı (Parquet zstd, tarih'e bölümlü)
Z7 = "s3a://tablolar/satis_z7"                  # sürüm / zaman yolculuğu tablosu (hatalı append + RESTORE)
Z7_GUN = "s3a://tablolar/satis_z7_gun"          # yeni gün ekleme senaryosu
KESME_DELTA = "s3a://tablolar/satis_kesme"
KESME_PQ = "s3a://islenmis/satis_kesme_pq/"


def dosyalar(yol):
    """Klasördeki dosyaları (yol, bayt) olarak listeler; yoksa boş liste."""
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    if not fs.exists(p):
        return []
    it, sonuc = fs.listFiles(p, True), []
    while it.hasNext():
        f = it.next()
        sonuc.append((f.getPath().toString().replace(yol.rstrip("/"), ""), f.getLen()))
    return sonuc


def gecmis(yol, n=10):
    spark.sql(f"DESCRIBE HISTORY delta.`{yol}`") \
         .select("version", "timestamp", "operation", "operationParameters", "operationMetrics") \
         .show(n, truncate=90, vertical=False)


temiz = spark.read.parquet(TEMIZ).drop("fiyat_dolduruldu")

if a.adim == "surumler":
    print(f"Delta tablosunun S3 konumu: {Z7}   (s3://tablolar/satis_z7/ — _delta_log/ + tarih=…/ Parquet dosyaları)")
    # Sürüm 0: temiz veri
    temiz.write.format("delta").mode("overwrite").partitionBy("tarih").save(Z7)
    v0 = spark.read.format("delta").load(Z7).count()
    print(f"sürüm 0 yazıldı: {v0:,} satır")

    # İkinci yazma (sürüm 1): son gün yanlışlıkla bir kez daha yükleniyor (hatalı append)
    son_gun = temiz.agg(F.max("tarih")).first()[0]
    tekrar = temiz.filter(F.col("tarih") == son_gun)
    n_tekrar = tekrar.count()
    tekrar.write.format("delta").mode("append").save(Z7)
    v1 = spark.read.format("delta").load(Z7).count()
    print(f"sürüm 1 (append, tarih = {son_gun} bir kez daha): {n_tekrar:,} satır eklendi → toplam {v1:,}")

    print("\nDESCRIBE HISTORY:")
    gecmis(Z7)

    # Zaman yolculuğu: sürüm 0'ı oku ve iki sürümü karşılaştır
    s0 = spark.read.format("delta").option("versionAsOf", 0).load(Z7)
    s1 = spark.read.format("delta").option("versionAsOf", 1).load(Z7)
    n0, n1 = s0.count(), s1.count()
    fark = s1.exceptAll(s0)                     # sürüm 1'de olup sürüm 0'da olmayan satırlar (tekrarlar dahil)
    print(f"\nversionAsOf 0: {n0:,} satır · versionAsOf 1: {n1:,} satır · fark {n1 - n0:+,}")
    print(f"s1.exceptAll(s0): {fark.count():,} satır · hepsinin tarihi: "
          f"{[str(r[0]) for r in fark.select('tarih').distinct().collect()]}")
    print("sürüm 1'de son gün için satır sayısı (sürüm 0 → 1):",
          s0.filter(F.col("tarih") == son_gun).count(), "→", s1.filter(F.col("tarih") == son_gun).count())
    print("örnek fark satırları:")
    fark.orderBy("olay_zamani").show(3, truncate=False)

    # Geri alma: RESTORE (sürüm 2 = sürüm 0'ın içeriği; geçmiş silinmez)
    spark.sql(f"RESTORE TABLE delta.`{Z7}` TO VERSION AS OF 0")
    v2 = spark.read.format("delta").load(Z7).count()
    print(f"RESTORE TO VERSION AS OF 0 → güncel sürüm {v2:,} satır "
          f"(sürüm 0 ile aynı mı: {'EVET' if v2 == n0 else 'HAYIR'})")
    print("\nDESCRIBE HISTORY (RESTORE sonrası):")
    gecmis(Z7)
    log = sorted(p for p, _ in dosyalar(Z7 + "/_delta_log") if p.endswith(".json"))
    print("_delta_log commit dosyaları:", log)

elif a.adim == "gecmis":
    print("── Ana tablo s3a://tablolar/satis (is/toplu_is.py her çalıştırmada overwrite ile yeni sürüm yazar)")
    gecmis("s3a://tablolar/satis", 20)
    print(f"  güncel satır sayısı: {spark.read.format('delta').load('s3a://tablolar/satis').count():,}")
    # VACUUM DRY RUN: güncel sürümün kullanmadığı dosyaları LİSTELER, silmez. Bekleme süresi 0 saat
    # verebilmek için güvenlik kontrolü yalnız bu oturumda kapatılır (gerçek temizlikte 7 gün beklenir).
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    liste = spark.sql(f"VACUUM delta.`{KESME_DELTA}` RETAIN 0 HOURS DRY RUN")
    print(f"\n── VACUUM DRY RUN {KESME_DELTA}: silinebilecek (hiçbir sürümün kullanmadığı) dosya sayısı {liste.count()}")
    liste.show(3, truncate=False)

elif a.adim == "yeni-gun":
    son_gun = temiz.agg(F.max("tarih")).first()[0]
    eski = temiz.filter(F.col("tarih") < son_gun)
    yeni = temiz.filter(F.col("tarih") == son_gun)
    n_yeni_kaynak = yeni.count()
    print(f"Delta tablosunun S3 konumu: {Z7_GUN}")
    eski.write.format("delta").mode("overwrite").partitionBy("tarih").save(Z7_GUN)          # sürüm 0
    yeni.write.format("delta").mode("append").save(Z7_GUN)                                   # sürüm 1
    print("DESCRIBE HISTORY:")
    gecmis(Z7_GUN)
    s0 = spark.read.format("delta").option("versionAsOf", 0).load(Z7_GUN)
    s1 = spark.read.format("delta").load(Z7_GUN)
    n0, n1 = s0.count(), s1.count()
    print(f"versionAsOf 0: {n0:,} satır · güncel (sürüm 1): {n1:,} satır · fark {n1 - n0:+,} · "
          f"kaynakta {son_gun} günü: {n_yeni_kaynak:,} satır → fark kaynakla aynı mı: {'EVET' if n1 - n0 == n_yeni_kaynak else 'HAYIR'}")
    g0 = {str(r[0]): r[1] for r in s0.groupBy("tarih").count().collect()}
    g1 = {str(r[0]): r[1] for r in s1.groupBy("tarih").count().collect()}
    print(f"{'tarih':<12} {'sürüm 0':>9} {'sürüm 1':>9}  fark")
    for t in sorted(set(g0) | set(g1)):
        print(f"{t:<12} {g0.get(t, 0):>9,} {g1.get(t, 0):>9,}  {'← yalnız bu gün değişti' if g0.get(t, 0) != g1.get(t, 0) else ''}")
    ilk_zaman = spark.sql(f"DESCRIBE HISTORY delta.`{Z7_GUN}`").filter("version = 0").first()["timestamp"]
    n_zaman = spark.read.format("delta").option("timestampAsOf", str(ilk_zaman)).load(Z7_GUN).count()
    print(f"timestampAsOf '{ilk_zaman}' (sürüm 0'ın zamanı): {n_zaman:,} satır")

elif a.adim == "hazirla":
    temiz.write.format("delta").mode("overwrite").partitionBy("tarih").save(KESME_DELTA)
    temiz.write.mode("overwrite").partitionBy("tarih").parquet(KESME_PQ)
    d = spark.read.format("delta").load(KESME_DELTA).count()
    p = spark.read.parquet(KESME_PQ).count()
    print(f"hazır: Delta {KESME_DELTA} {d:,} satır · Parquet {KESME_PQ} {p:,} satır")
    print(f"Delta dosyaları: {len(dosyalar(KESME_DELTA))} · Parquet dosyaları: {len(dosyalar(KESME_PQ))}")
    gecmis(KESME_DELTA)

elif a.adim in ("buyuk-delta", "buyuk-parquet"):
    # Büyük bir üzerine yazma: temiz veri × KAT (kopya numarası "kopya" sütununda). Uzun sürsün diye
    # 64 göreve bölünür; dışarıdan kill -9 ile YARIDA kesilecek.
    buyuk = temiz.crossJoin(spark.range(a.kat).withColumnRenamed("id", "kopya")).repartition(64)
    hedef = KESME_DELTA if a.adim == "buyuk-delta" else KESME_PQ
    print(f"BAŞLADI {time.strftime('%H:%M:%S')} · {a.adim} · hedef {hedef} · ~{a.kat} × temiz veri", flush=True)
    t0 = time.time()
    if a.adim == "buyuk-delta":
        buyuk.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("tarih").save(hedef)
    else:
        buyuk.write.mode("overwrite").partitionBy("tarih").parquet(hedef)
    print(f"BİTTİ (kesilmedi!) {time.time() - t0:.1f} s", flush=True)

elif a.adim == "kontrol":
    print("── Delta:", KESME_DELTA)
    try:
        d = spark.read.format("delta").load(KESME_DELTA)
        print(f"  okuma: BAŞARILI · {d.count():,} satır · sütunlar {d.columns}")
    except Exception as e:
        print(f"  okuma: HATA · {str(e).splitlines()[0][:200]}")
    gecmis(KESME_DELTA)
    df = dosyalar(KESME_DELTA)
    log = sorted(p for p, _ in df if "/_delta_log/" in p and p.endswith(".json"))
    veri = [p for p, _ in df if p.endswith(".parquet")]
    print(f"  _delta_log commit'leri: {log}")
    print(f"  S3'teki Parquet dosyası: {len(veri)} ({sum(b for p, b in df if p.endswith('.parquet'))/1e6:.1f} MB)")
    aktif = spark.read.format("delta").load(KESME_DELTA).inputFiles()
    print(f"  güncel sürümün kullandığı dosya: {len(aktif)} → günlükte olmayan (yetim) dosya: {len(veri) - len(aktif)}")

    print("\n── Düz Parquet:", KESME_PQ)
    pf = dosyalar(KESME_PQ)
    gecici = [p for p, _ in pf if "_temporary" in p]
    kalici = [p for p, _ in pf if p.endswith(".parquet") and "_temporary" not in p]
    print(f"  dosyalar: toplam {len(pf)} · _temporary altında {len(gecici)} · kalıcı .parquet {len(kalici)} · "
          f"_SUCCESS {'VAR' if any(p.endswith('_SUCCESS') for p, _ in pf) else 'YOK'}")
    try:
        p = spark.read.parquet(KESME_PQ)
        print(f"  okuma: BAŞARILI · {p.count():,} satır · sütunlar {p.columns}")
    except Exception as e:
        print(f"  okuma: HATA · {str(e).splitlines()[0][:200]}")

spark.stop()
