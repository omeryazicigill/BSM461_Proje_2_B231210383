# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Kafka → Spark Structured Streaming → stok defteri, güncel stok, kritik stok, saatlik ciro.

Kitin iskeletinden geliştirildi (kitin özgün hâli: kanit/akis_iskelet_kit_orijinal.py.txt).
Bölümler aynı: 1) Kafka'dan oku · 2) pencere ve watermark · 3) çıktı. Stok mantığı: is/stok_guncelle.py.
Tasarım ve ölçümler: docs/akis_hatti.md

Çalıştırma (iki ayrı terminalde):
  1) docker compose exec araclar python araclar/uretici.py --grup B231210383 --sablon satis --hiz 40
  2) Delta + MongoDB (tam hat; MongoDB Spark bağlayıcısı ilk seferde indirilir):
     docker compose exec spark spark-submit \
       --conf spark.jars.packages=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.1,org.mongodb.spark:mongo-spark-connector_2.12:10.4.1 \
       is/akis_iskelet.py --sablon satis --cikti tam
     Yalnızca Delta (bağlayıcı gerekmez):  spark-submit is/akis_iskelet.py --sablon satis --cikti delta
     Geliştirme (konsola yazar):           spark-submit is/akis_iskelet.py --sablon satis --cikti konsol

Sorgular (her biri ayrı checkpoint'le, s3a://islenmis/_checkpoint/[<etiket>/]<sorgu>/):
  karantina   → zorunlu alanı boş/bozuk kayıtlar         → Delta tablolar/akis_karantina          (MERGE olay_id, yoksa ekle)
  defter      → tekrarsız stok hareketleri              → Delta tablolar/stok_hareketleri        (MERGE olay_id)
  stok        → ürün başına mutlak stok + kritik stok   → Delta tablolar/stok_canli + Mongo stok_canli, kritik_stok
  ciro_gecici → mağaza-saat cirosu, her tetikte          → Delta tablolar/magaza_saatlik_ciro_gecici (MERGE _id)
                                                          + Mongo magaza_saatlik_ciro (replace _id)
  ciro_kesin  → mağaza-saat cirosu, pencere kapanınca    → Delta tablolar/magaza_saatlik_ciro     (append kipi; MERGE magaza_id+saat, yoksa ekle)
"""
import argparse, os, sys, time
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))     # is/stok_guncelle.py'yi bulabilmek için
import stok_guncelle as SG

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3", "delta", "tam"],
                help="konsol: ekrana · delta (eski adı s3): Delta tabloları · tam: Delta + MongoDB")
ap.add_argument("--konu", default=None, help="Kafka konusu (varsayılan şablonun konusu: satislar)")
ap.add_argument("--etiket", default="", help="deneyler için: checkpoint ve tablo yollarına eklenen ad (boş = asıl hat)")
ap.add_argument("--checkpoint-etiket", default=None,
                help="deney: checkpoint için ayrı ad (tablolar --etiket'te kalır). Aynı veriyi baştan yeniden işletip "
                     "çıktıların değişmediğini (idempotent) göstermek için")
ap.add_argument("--baslangic-ofset", default="earliest", choices=["earliest", "latest"],
                help="checkpoint YOKKEN nereden başlansın (checkpoint varsa hep kaldığı yerden devam eder)")
ap.add_argument("--kritik-esik", type=int, default=20, help="bu değerin altındaki stok kritiktir (grup kararı)")
ap.add_argument("--ciro-pencere", default="1 hour", help="ciro penceresi (sabit/tumbling)")
ap.add_argument("--ciro-watermark", default="25 minutes", help="ciro için olay zamanı watermark'ı (W)")
ap.add_argument("--ek-watermark", default="", help="deney: aynı veride ek W değerleri, virgülle (ör. '2 minutes')")
ap.add_argument("--tekrar-suresi", default="5 minutes",
                help="stok tekrar ayıklaması: Kafka zamanı (islem_zamani) üzerinde watermark")
ap.add_argument("--tetik", default="30 seconds", help="mikro-yığın aralığı")
ap.add_argument("--sure", type=int, default=0, help="kaç saniye sonra dursun (0 = Ctrl+C'ye kadar)")
ap.add_argument("--ilerleme-dosyasi", default="", help="StreamingQueryProgress JSON satırlarının yazılacağı dosya")
ap.add_argument("--mongo-uri", default="mongodb://mongo:27017")
ap.add_argument("--mongo-db", default="bsm461")
a = ap.parse_args()
if a.sablon != "satis":
    raise SystemExit("Bu iş satis şablonu için yazıldı (grup B231210383, şablon satis).")
if a.cikti == "s3":
    a.cikti = "delta"

KONU = a.konu or {"log": "web-loglari", "satis": "satislar", "iot": "sensorler", "haber": "haberler"}[a.sablon]
ANAHTAR = {"log": "ip", "satis": "urun_id", "iot": "sensor_id", "haber": "kaynak"}[a.sablon]   # Kafka mesaj anahtarı

# Alanlar ve türler gerçek üreticiden: araclar/uretici.py satır 181–184 (+ olay_zamani, satır 292)
SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"

ek = f"{a.etiket}/" if a.etiket else ""
ck = a.checkpoint_etiket if a.checkpoint_etiket is not None else a.etiket
CHECKPOINT = f"s3a://islenmis/_checkpoint/{ck + '/' if ck else ''}"   # + <sorgu>/
TABLO = f"s3a://tablolar/{'deney/' + ek if ek else ''}"         # deneyler asıl tablolara karışmasın

spark = (SparkSession.builder.appName(f"akis-{a.sablon}{'-' + a.etiket if a.etiket else ''}")
         .config("spark.sql.session.timeZone", "UTC")          # saatler her yerde UTC
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ── Ayarlar (stok_guncelle modülü için) ───────────────────────────────────────
SG.Ayar.spark = spark
SG.Ayar.kritik_esik = a.kritik_esik
SG.Ayar.defter_yolu = TABLO + "stok_hareketleri"
SG.Ayar.stok_yolu = TABLO + "stok_canli"
SG.Ayar.ciro_gecici_yolu = TABLO + "magaza_saatlik_ciro_gecici"
SG.Ayar.ciro_kesin_yolu = TABLO + "magaza_saatlik_ciro"
SG.Ayar.karantina_yolu = TABLO + "akis_karantina"
SG.Ayar.mongo = a.cikti == "tam"
SG.Ayar.mongo_uri = a.mongo_uri
SG.Ayar.mongo_db = a.mongo_db
# Açılış stoğu: üreticinin yazdığı dosya (araclar/uretici.py, toplu kip, satis_baslangic_stok.csv). 500 satır.
# Seçenek: toplu hattın dönem sonu stoğu (analiz/cikti/a7) açılış olarak alınıp Kafka'dan yalnızca o andan
# sonraki olaylar okunabilir. Bkz. docs/akis_hatti.md §5.
SG.Ayar.baslangic = (spark.read.option("header", True).schema("urun_id INT, baslangic_stok INT")
                     .csv("s3a://ham/satis_baslangic_stok.csv").cache())
print(f"açılış stoğu: {SG.Ayar.baslangic.count()} ürün · konu {KONU} · çıktı {a.cikti} · "
      f"checkpoint {CHECKPOINT} · tablolar {TABLO}", flush=True)

# ── İlerleme kaydı: her mikro-yığının ölçümleri (StreamingQueryProgress) bir dosyaya ──────
if a.ilerleme_dosyasi:
    from pyspark.sql.streaming import StreamingQueryListener

    class IlerlemeKaydi(StreamingQueryListener):
        def onQueryStarted(self, e): pass
        def onQueryIdle(self, e): pass
        def onQueryTerminated(self, e): pass
        def onQueryProgress(self, e):
            with open(a.ilerleme_dosyasi, "a", encoding="utf-8") as f:
                f.write(e.progress.json.replace("\n", " ") + "\n")
    KAYIT = IlerlemeKaydi()
    spark.streams.addListener(KAYIT)

# ── 1. Kafka'dan oku ───────────────────────────────────────────────────────
# startingOffsets yalnızca checkpoint YOKKEN kullanılır. Stok, açılış stoğundan bu yana gelen TÜM hareketleri
# toplamalı; bu yüzden varsayılan "earliest". İş yeniden başlarsa checkpoint'teki offset'ten devam eder.
def kafka_oku():
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:29092")
            .option("subscribe", KONU)
            .option("startingOffsets", a.baslangic_ofset)
            .load())

def ayristir(ham):
    """Kafka mesajını alanlara ayırır ve her olaya bir kimlik (olay_id) verir.
    olay_id = Kafka değer baytlarının SHA-256 özeti. Üretici tekrar olayı AYNI baytlarla gönderir
    (uretici.py satır 296–297), bu yüzden iki kopyanın olay_id'si aynıdır. Gerekçe: docs/akis_hatti.md §3."""
    return (ham.select(F.sha2(F.col("value"), 256).alias("olay_id"),
                       F.col("value").cast("string").alias("ham_deger"),
                       F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                       F.col("partition").alias("kafka_bolum"), F.col("offset").alias("kafka_offset"),
                       F.col("timestamp").alias("islem_zamani"))     # Kafka'ya ulaştığı an
               .select("olay_id", "ham_deger", "o.*", "kafka_bolum", "kafka_offset", "islem_zamani")
               .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))   # olayın gerçekte olduğu an

# Zorunlu alanlar: toplu hatla AYNI kural (is/toplu_is.py satır 101–102). coalesce: boş (null) sonuç = geçersiz
ZORUNLU = F.coalesce(F.col("olay_zamani").isNotNull() & F.col("urun_id").isNotNull() & F.col("tur").isNotNull()
                     & F.col("adet").isNotNull() & F.col("tur").isin(*SG.GECERLI_TURLER), F.lit(False))

def neden_sutunu():
    """Karantina nedeni (ilk bulunan sorun)."""
    return (F.when(F.col("olay_zamani").isNull(), "olay_zamani boş/bozuk")
             .when(F.col("urun_id").isNull(), "urun_id boş")
             .when(F.col("tur").isNull(), "tur boş")
             .when(~F.col("tur").isin(*SG.GECERLI_TURLER), "tur geçersiz")
             .when(F.col("adet").isNull(), "adet boş"))

# ── 2. Tekrar ayıklama, pencere ve watermark ───────────────────────────────
def tekrarsiz_hareketler():
    """Stok için: geçerli olaylar, tekrarları ayıklanmış, işaretli hareketle.
    Watermark OLAY zamanında DEĞİL, Kafka zamanında (islem_zamani): tekrar kopyası Kafka'ya milisaniyeler
    içinde girer, bu yüzden 5 dk yeter. Olay zamanında watermark olsaydı 30 dk geç gelen olaylar stoktan
    atılırdı; stok toplamı olay sırasından bağımsız olduğu için geç olayı da saymak doğrudur."""
    return (ayristir(kafka_oku()).filter(ZORUNLU)
            .withWatermark("islem_zamani", a.tekrar_suresi)
            .dropDuplicatesWithinWatermark(["olay_id"])
            .withColumn("hareket", SG.hareket_sutunu())
            .drop("ham_deger"))

def ciro_toplami(watermark):
    """Mağaza × 1 saatlik sabit pencere cirosu (olay zamanına göre).
    brüt ciro = Σ adet×birim_fiyat (tur = satis); iade tutarı = Σ adet×birim_fiyat (tur = iade);
    net ciro = brüt − iade (toplu hatla aynı tanım, is/toplu_is.py satır 198–199).
    Ciroya girmek için magaza_id ve birim_fiyat da dolu olmalı (stok için gerekmez)."""
    tutar = F.col("adet") * F.col("birim_fiyat")
    return (ayristir(kafka_oku()).filter(ZORUNLU)
            .filter(F.col("magaza_id").isNotNull() & F.col("birim_fiyat").isNotNull()
                    & F.col("tur").isin("satis", "iade"))
            .withWatermark("olay_zamani", watermark)
            .dropDuplicatesWithinWatermark(["olay_id"])
            .groupBy(F.window("olay_zamani", a.ciro_pencere).alias("pencere"), "magaza_id")
            .agg(F.round(F.sum(F.when(F.col("tur") == "satis", tutar).otherwise(0.0)), 2).alias("brut_ciro"),
                 F.round(F.sum(F.when(F.col("tur") == "iade", tutar).otherwise(0.0)), 2).alias("iade_tutari"),
                 F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adet"),
                 F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
                 F.count("*").alias("olay_sayisi"))
            .withColumn("net_ciro", F.round(F.col("brut_ciro") - F.col("iade_tutari"), 2)))

stok_toplam = (tekrarsiz_hareketler()
               .groupBy("urun_id")
               .agg(F.sum("hareket").alias("net_hareket"), F.count("*").alias("hareket_sayisi"),
                    F.max("islem_zamani").alias("son_kafka_zamani"), F.max("olay_zamani").alias("son_olay_zamani")))

# ── 3. Çıktı ───────────────────────────────────────────────────────────────
def yaz(df, ad, mod):
    """Ortak ayarlar: sorgu adı, tetik aralığı ve kendi checkpoint klasörü."""
    return (df.writeStream.queryName(ad).outputMode(mod).trigger(processingTime=a.tetik)
              .option("checkpointLocation", CHECKPOINT + ad + "/"))

sorgular = []
if a.cikti == "konsol":
    # Yalnızca geliştirme için: checkpoint yok, sonuçlar ekranda
    for df, ad in [(stok_toplam.join(F.broadcast(SG.Ayar.baslangic), "urun_id")
                    .withColumn("guncel_stok", F.col("baslangic_stok") + F.col("net_hareket")), "stok"),
                   (ciro_toplami(a.ciro_watermark), "ciro")]:
        sorgular.append(df.writeStream.queryName(ad).outputMode("update").format("console")
                          .option("truncate", False).option("numRows", 20)
                          .trigger(processingTime=a.tetik).start())
else:
    # Karantina: kural dışı kayıtlar silinmez, ham değeriyle ayrılır
    karantina = (ayristir(kafka_oku()).filter(~ZORUNLU)
                 .withColumn("neden", neden_sutunu())
                 .select("olay_id", "neden", "ham_deger", "kafka_bolum", "kafka_offset", "islem_zamani"))
    sorgular.append(yaz(karantina, "karantina", "append").foreachBatch(SG.karantina_yaz).start())
    # (a) defter
    sorgular.append(yaz(tekrarsiz_hareketler(), "defter", "append").foreachBatch(SG.defter_yaz).start())
    # (b) + (c) güncel stok ve kritik stok
    sorgular.append(yaz(stok_toplam, "stok", "update").foreachBatch(SG.stok_yaz).start())
    # (d) ciro: geçici (her tetikte, MongoDB) ve kesin (pencere watermark'ı geçince, Delta)
    sorgular.append(yaz(ciro_toplami(a.ciro_watermark), "ciro_gecici", "update")
                    .foreachBatch(SG.ciro_gecici_yaz).start())
    sorgular.append(yaz(ciro_toplami(a.ciro_watermark), "ciro_kesin", "append")
                    .foreachBatch(SG.ciro_kesin_yaz).start())

# Deney: aynı veride farklı watermark değerleri (yalnızca ölçüm; sonuç yazılmaz → noop)
for w in [x.strip() for x in a.ek_watermark.split(",") if x.strip()]:
    ad = "ciro_w_" + w.replace(" ", "")
    sorgular.append(yaz(ciro_toplami(w), ad, "update").format("noop").start())

print("başlayan sorgular: " + ", ".join(q.name for q in sorgular), flush=True)
if a.sure:
    bitis = time.time() + a.sure
    while time.time() < bitis and all(q.isActive for q in sorgular):
        time.sleep(5)
    for q in sorgular:
        if q.exception():
            print(f"❌ {q.name}: {q.exception()}", flush=True)
        q.stop()
    if a.ilerleme_dosyasi:
        time.sleep(2)                       # son ilerleme olayları yazılsın
        spark.streams.removeListener(KAYIT) # Python kapanırken dinleyici hata vermesin
    print("✓ süre doldu, sorgular durduruldu", flush=True)
else:
    spark.streams.awaitAnyTermination()
