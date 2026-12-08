# -*- coding: utf-8 -*-
"""Z8 · Watermark deneyinin özeti: akış işinin ilerleme kaydı (StreamingQueryProgress) + Kafka'daki gerçek veri.

Her ciro sorgusu için (W = 25 dk asıl, W = 2 dk kit varsayılanı) şunları toplar:
  • numRowsDroppedByWatermark: watermark'tan geç kaldığı için ATILAN satır (tüm durum operatörlerinin toplamı)
  • numDroppedDuplicateRows : tekrar ayıklamada atılan kopya
Kafka'dan (toplu okuma) da ciroya girebilecek tekil olay sayısını ve gecikme dağılımını hesaplar:
  gecikme = Kafka zamanı (timestamp) − olay_zamani. "gecikmesi > W olan olay" = kabaca beklenen kayıp.
Çalıştırma: docker compose exec spark spark-submit is/watermark_ozet.py --konu deney-wm-05 \
              --ilerleme /kit/analiz/cikti/wm05_ilerleme.jsonl --deney wm05 --gec-orani 0.05 --gonderilen 15000
Çıktı: ekrana + --csv dosyasına satır ekler (deney,gec_orani,watermark_dk,gonderilen,kafka_mesaj,
       tekrar_ayiklanan,watermark_disi,oran_yuzde,not)
       + ekrandaki özeti kendisi kanit/watermark_<deney>_ozet.txt dosyasına yazar (ör. watermark_wm05_ozet.txt).
       Çıktıyı "> dosya" ile yönlendirmeye gerek yok: 2026-11-20'de bir kabuk döngüsü bütün bağımsız
       değişkenleri dosya adına koymuş, adında boşluk olan hatalı dosyalar oluşmuştu (bkz. kanit/watermark_*_hatali_cagri.txt).
"""
import argparse, json, collections, os
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--konu", required=True)
ap.add_argument("--ilerleme", required=True)
ap.add_argument("--deney", required=True)
ap.add_argument("--gec-orani", required=True)
ap.add_argument("--gonderilen", type=int, required=True, help="üreticinin yazdığı 'toplam N olay'")
ap.add_argument("--csv", default="/kit/kanit/watermark-deneyi.csv")
a = ap.parse_args()

# Deney adı dosya adına girer: yalnızca harf, rakam, "-" ve "_" olsun (boşluk olmasın)
if not a.deney.replace("-", "").replace("_", "").isalnum():
    ap.error(f"--deney yalnızca harf, rakam, '-' ve '_' içermeli (verilen: {a.deney!r})")
OZET = f"/kit/kanit/watermark_{a.deney}_ozet.txt"
ozet_satirlari = []

def yaz(metin):
    """Satırı ekrana yazar ve özet dosyası için saklar."""
    print(metin)
    ozet_satirlari.append(metin)

# ── 1) İlerleme kaydı ──────────────────────────────────────────────────────
atilan = collections.Counter(); kopya = collections.Counter(); girdi = collections.Counter(); yigin = collections.Counter()
for satir in open(a.ilerleme, encoding="utf-8"):
    p = json.loads(satir)
    ad = p["name"]
    girdi[ad] += p["numInputRows"]; yigin[ad] += 1
    for s in p.get("stateOperators", []):
        atilan[ad] += s.get("numRowsDroppedByWatermark", 0)
        kopya[ad] += s.get("customMetrics", {}).get("numDroppedDuplicateRows", 0)

# ── 2) Kafka'daki gerçek veri ──────────────────────────────────────────────
spark = SparkSession.builder.appName("watermark-ozet").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"
k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", a.konu)
     .option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
     .select(F.sha2("value", 256).alias("olay_id"), F.col("timestamp").alias("kafka_zamani"),
             F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
     .select("olay_id", "kafka_zamani", "o.*").withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
mesaj = k.count()
ciro_uygun = (k.filter(F.coalesce(F.col("olay_zamani").isNotNull() & F.col("urun_id").isNotNull()
                                  & F.col("adet").isNotNull() & F.col("tur").isin("satis", "iade")
                                  & F.col("magaza_id").isNotNull() & F.col("birim_fiyat").isNotNull(), F.lit(False)))
              .dropDuplicates(["olay_id"])
              .withColumn("gecikme_sn", F.col("kafka_zamani").cast("double") - F.col("olay_zamani").cast("double"))
              .cache())
n_uygun = ciro_uygun.count()
g = ciro_uygun.agg(F.sum(F.when(F.col("gecikme_sn") > 30, 1).otherwise(0)).alias("gec30sn"),
                   F.sum(F.when(F.col("gecikme_sn") > 120, 1).otherwise(0)).alias("gec2dk"),
                   F.sum(F.when(F.col("gecikme_sn") > 1500, 1).otherwise(0)).alias("gec25dk"),
                   F.max("gecikme_sn").alias("en_gec")).first()
yaz(f"KAFKA {a.konu}: mesaj {mesaj} · üretici 'gönderilen' {a.gonderilen} · fazladan kopya {mesaj - a.gonderilen}")
yaz(f"ciroya uygun tekil olay (satis/iade, alanlar dolu): {n_uygun} · gecikmesi >30 sn: {g.gec30sn} · "
      f">2 dk: {g.gec2dk} · >25 dk: {g.gec25dk} · en büyük gecikme {g.en_gec / 60:.1f} dk")

# ── 3) Sorgu başına sonuç ──────────────────────────────────────────────────
satirlar = []
for ad, wdk, beklenen in [("ciro_gecici", 25, g.gec25dk), ("ciro_kesin", 25, g.gec25dk),
                          ("ciro_w_2minutes", 2, g.gec2dk)]:
    if ad not in girdi:
        continue
    oran = 100 * atilan[ad] / n_uygun
    yaz(f"  {ad:<16} W={wdk:>2} dk · yığın {yigin[ad]} · girdi satırı {girdi[ad]} · tekrar ayıklanan {kopya[ad]} · "
          f"watermark dışı (atılan) {atilan[ad]} = ciroya uygun olayların %{oran:.2f} · gecikmesi > W olan olay {beklenen}")
    # W=25 dk için tabloya ciro_kesin yazılır (her çıktı kipinde çalışır; ciro_gecici ile aynı plan ve aynı W)
    if ad != "ciro_gecici":
        satirlar.append(f"{a.deney},{a.gec_orani},{wdk},{a.gonderilen},{mesaj},{kopya[ad]},{atilan[ad]},{oran:.2f},"
                        f"\"payda: ciroya uygun tekil olay {n_uygun}; gecikmesi > W olan olay {beklenen}; sorgu {ad}\"")
yaz(f"  stok tekrar ayıklaması (defter sorgusu): girdi {girdi['defter']} · tekrar ayıklanan {kopya['defter']} · "
      f"watermark dışı {atilan['defter']} (Kafka zamanına göre; geç olay ATILMAZ)")
yeni = not os.path.exists(a.csv)
with open(a.csv, "a", encoding="utf-8") as f:
    if yeni:
        f.write("deney,gec_orani,watermark_dk,gonderilen,kafka_mesaj,tekrar_ayiklanan,watermark_disi,oran_yuzde,not\n")
    f.write("\n".join(satirlar) + "\n")
yaz(f"→ {a.csv} dosyasına {len(satirlar)} satır eklendi")
with open(OZET, "w", encoding="utf-8") as f:
    f.write("\n".join(ozet_satirlari) + "\n")
print(f"→ özet {OZET} dosyasına yazıldı")
