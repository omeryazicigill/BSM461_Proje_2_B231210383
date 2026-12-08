# -*- coding: utf-8 -*-
"""Z8 · Akış hattının stok ve ciro mantığı (is/akis_iskelet.py bu modülü kullanır).

Bu dosyada Spark akış sorgularının "her mikro-yığında ne yapılacağı" (foreachBatch) yazılı:
  • defter_yaz      → stok hareket defteri: Delta MERGE, olay_id anahtarıyla (aynı olay iki kez yazılmaz)
  • stok_yaz        → ürün başına MUTLAK güncel stok: Delta MERGE + MongoDB 'stok_canli' (replace, _id = urun_id)
                       ve kritik stok: MongoDB 'kritik_stok' (replace, _id = urun_id) + konsola uyarı
  • ciro_gecici_yaz → mağaza-saat cirosu (geçici, her tetikte): MongoDB 'magaza_saatlik_ciro'
                       (replace, _id = "<magaza_id>|<saat ISO>")

Neden "mutlak değer + replace"? Bir yığın yeniden çalışırsa (iş çöküp checkpoint'ten dönerse) aynı belge aynı
değerle yeniden yazılır. "stok = stok − 3" gibi artırımlı (increment) yazsaydık, aynı yığın iki kez işlenince
stok iki kez düşerdi. Mutlak değer yazmak yazmayı idempotent (tekrar edilebilir) yapar.
"""
from pyspark.sql import DataFrame, functions as F

# ── Olay türü → stok hareketinin işareti ──────────────────────────────────────
# Kaynak: araclar/uretici.py satır 180 → tur yalnızca "satis", "iade", "stok_girisi" olabilir.
#   satis       → stoktan çıkar  (−adet)
#   iade        → stoka geri girer (+adet)
#   stok_girisi → depoya mal gelir (+adet)
# Toplu hat da aynı kuralı kullanıyor (is/toplu_is.py, A7 dönem sonu stok).
GECERLI_TURLER = ["satis", "iade", "stok_girisi"]


def hareket_sutunu():
    """İşaretli stok hareketi: satışta eksi, iade ve stok girişinde artı."""
    return F.when(F.col("tur") == "satis", -F.col("adet")).otherwise(F.col("adet"))


# ── Ayarlar: akis_iskelet.py başlarken bir kez doldurur ───────────────────────
class Ayar:
    spark = None
    baslangic = None          # DataFrame(urun_id, baslangic_stok) — açılış stoğu
    kritik_esik = 20
    defter_yolu = None        # s3a://tablolar/stok_hareketleri
    stok_yolu = None          # s3a://tablolar/stok_canli
    ciro_gecici_yolu = None   # s3a://tablolar/magaza_saatlik_ciro_gecici
    ciro_kesin_yolu = None    # s3a://tablolar/magaza_saatlik_ciro
    karantina_yolu = None     # s3a://tablolar/akis_karantina
    mongo = False             # MongoDB bağlayıcısı yüklü ve açık mı?
    mongo_uri = "mongodb://mongo:27017"
    mongo_db = "bsm461"


def _delta_var_mi(yol):
    from delta.tables import DeltaTable
    return DeltaTable.isDeltaTable(Ayar.spark, yol)


def _mongo_yaz(df: DataFrame, koleksiyon: str):
    """DataFrame'i MongoDB'ye yazar. Her belge _id alanına göre DEĞİŞTİRİLİR (yoksa eklenir = upsert).
    Aynı yığın iki kez yazılırsa sonuç değişmez (idempotent)."""
    (df.write.format("mongodb").mode("append")
       .option("connection.uri", Ayar.mongo_uri)
       .option("database", Ayar.mongo_db)
       .option("collection", koleksiyon)
       .option("operationType", "replace")     # belgeyi bütünüyle değiştir
       .option("idFieldList", "_id")           # eşleştirme anahtarı
       .option("upsertDocument", "true")       # yoksa ekle
       .save())


def _mongo_oku(koleksiyon: str):
    """Koleksiyonu okur; koleksiyon henüz yoksa None döner."""
    try:
        df = (Ayar.spark.read.format("mongodb")
              .option("connection.uri", Ayar.mongo_uri).option("database", Ayar.mongo_db)
              .option("collection", koleksiyon).load())
        return df if "_id" in df.columns else None
    except Exception:
        return None


def _delta_ekle_yoksa(df: DataFrame, yol: str, kosul: str):
    """Delta'ya "yoksa ekle" (MERGE ... WHEN NOT MATCHED INSERT). Aynı satır ikinci kez gelirse eklenmez.
    Neden düz append değil? Delta'nın akış append çıktısı tekrarı checkpoint'teki yığın numarasıyla önler;
    checkpoint kaybolur ya da yenisiyle baştan işlenirse aynı satırlar İKİNCİ KEZ eklenir (ölçüldü:
    kanit/yeniden-baslatma-deneyi.txt, karantina 18 → 36). MERGE anahtarla korur, checkpoint'e bağlı değildir."""
    from delta.tables import DeltaTable
    if not _delta_var_mi(yol):
        df.write.format("delta").mode("append").save(yol)
        return
    DeltaTable.forPath(Ayar.spark, yol).alias("t").merge(df.alias("s"), kosul).whenNotMatchedInsertAll().execute()


def karantina_yaz(yigin: DataFrame, yigin_no: int):
    """Kurala uymayan kayıtlar: olay_id başına bir kez."""
    _delta_ekle_yoksa(yigin.dropDuplicates(["olay_id"]).withColumn("yigin_no", F.lit(yigin_no)),
                      Ayar.karantina_yolu, "t.olay_id = s.olay_id")


def ciro_kesin_yaz(yigin: DataFrame, yigin_no: int):
    """Kapanmış (watermark'ı geçmiş) pencerelerin kesin cirosu: (magaza_id, saat) başına bir kez."""
    df = (yigin.withColumn("saat", F.col("pencere.start")).withColumn("saat_bitis", F.col("pencere.end"))
               .drop("pencere").withColumn("yigin_no", F.lit(yigin_no)))
    _delta_ekle_yoksa(df, Ayar.ciro_kesin_yolu, "t.magaza_id = s.magaza_id AND t.saat = s.saat")


# ── (a) Stok hareket defteri ──────────────────────────────────────────────────
def defter_yaz(yigin: DataFrame, yigin_no: int):
    """Mikro-yığındaki geçerli ve tekrarsız olayları Delta defterine ekler.
    MERGE ... WHEN NOT MATCHED INSERT: olay_id defterde zaten varsa hiçbir şey yapmaz.
    Böylece iş çöküp aynı yığını yeniden işlese de defterde bir olay yalnızca bir kez bulunur."""
    from delta.tables import DeltaTable
    # Aynı yığında aynı olay iki kez olabilir mi? Tekrar ayıklama (dropDuplicatesWithinWatermark) bunu
    # zaten önler; yine de MERGE kaynağında tekrar olursa Delta hata verir, bu yüzden bir kez daha ayıklıyoruz.
    kaynak = yigin.dropDuplicates(["olay_id"]).withColumn("yigin_no", F.lit(yigin_no))
    if not _delta_var_mi(Ayar.defter_yolu):
        kaynak.write.format("delta").mode("append").save(Ayar.defter_yolu)   # ilk yığın tabloyu oluşturur
        return
    (DeltaTable.forPath(Ayar.spark, Ayar.defter_yolu).alias("t")
        .merge(kaynak.alias("s"), "t.olay_id = s.olay_id")
        .whenNotMatchedInsertAll()
        .execute())


# ── (b) + (c) Ürün başına güncel stok ve kritik stok ──────────────────────────
def stok_yaz(yigin: DataFrame, yigin_no: int):
    """yigin: akış toplamasının 'update' çıktısı = bu yığında DEĞİŞEN ürünlerin birikmiş toplamı
    (urun_id, net_hareket, hareket_sayisi, son_kafka_zamani, son_olay_zamani).
    Mutlak güncel stok = açılış stoğu + net_hareket."""
    from delta.tables import DeltaTable
    simdi = F.current_timestamp()
    stok = (yigin.join(F.broadcast(Ayar.baslangic), "urun_id", "left")
                 .withColumn("baslangic_stok", F.coalesce("baslangic_stok", F.lit(0)))
                 .withColumn("guncel_stok", F.col("baslangic_stok") + F.col("net_hareket"))
                 .withColumn("kritik_esik", F.lit(Ayar.kritik_esik))
                 .withColumn("kritik", F.col("guncel_stok") < F.lit(Ayar.kritik_esik))
                 .withColumn("guncelleme_zamani", simdi)
                 # Uyarı gecikmesi: olayın Kafka'ya girdiği an → bu sonucun yazıldığı an (kart: ≤ 120 sn)
                 .withColumn("gecikme_sn", F.round(F.col("guncelleme_zamani").cast("double")
                                                   - F.col("son_kafka_zamani").cast("double"), 1))
                 .withColumn("yigin_no", F.lit(yigin_no))
                 .cache())
    if stok.isEmpty():
        stok.unpersist()
        return

    # Delta: urun_id başına tek satır (MERGE ile güncelle ya da ekle)
    if not _delta_var_mi(Ayar.stok_yolu):
        stok.write.format("delta").mode("append").save(Ayar.stok_yolu)
    else:
        (DeltaTable.forPath(Ayar.spark, Ayar.stok_yolu).alias("t")
            .merge(stok.alias("s"), "t.urun_id = s.urun_id")
            .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

    # Kritik stok uyarısı: konsola yaz (gerçek sistemde bu bir bildirim olurdu)
    kritikler = stok.filter("kritik").select("urun_id", "guncel_stok", "kritik_esik", "gecikme_sn").collect()
    if kritikler:
        print(f"⚠️  yığın {yigin_no}: kritik stok ({len(kritikler)} ürün): "
              + ", ".join(f"ürün {r.urun_id}={r.guncel_stok}" for r in kritikler[:10]), flush=True)

    if Ayar.mongo:
        belge = stok.select(F.col("urun_id").alias("_id"), "urun_id", "baslangic_stok", "net_hareket",
                            "guncel_stok", "hareket_sayisi", "kritik_esik", "kritik", "son_olay_zamani",
                            "son_kafka_zamani", "guncelleme_zamani", "gecikme_sn", "yigin_no",
                            F.lit("akış").alias("kaynak"))
        _mongo_yaz(belge, "stok_canli")
        # kritik_stok: eşiğin altındaki ürünler + daha önce kritik olup bu yığında değişen ürünler
        # (onların belgesi kritik=false ile değiştirilir; böylece "artık kritik değil" bilgisi de yazılır)
        eski = _mongo_oku("kritik_stok")
        if eski is not None:
            eski_idler = eski.select(F.col("_id").cast("int").alias("_id"), F.lit(True).alias("eskiden"))
            secim = belge.join(F.broadcast(eski_idler), "_id", "left").filter("kritik OR eskiden IS NOT NULL").drop("eskiden")
        else:
            secim = belge.filter("kritik")
        if not secim.isEmpty():
            _mongo_yaz(secim, "kritik_stok")
    stok.unpersist()


# ── (d) Mağaza-saat cirosu: geçici sonuçlar (update çıktısı) ───────────────────
def ciro_gecici_yaz(yigin: DataFrame, yigin_no: int):
    """Pencere kapanmadan önceki geçici (provisional) değerler. Her tetikte değişen pencereler gelir.
    _id = "<magaza_id>|<saat başı ISO>" → aynı pencere hep aynı belgeye yazılır (idempotent).
    DİKKAT: foreachBatch içinde yığın HİÇ kullanılmazsa Spark yığını çalıştırmaz (durum güncellenmez, satırlar
    sayılmaz). Bu yüzden MongoDB kapalıyken de yığın Delta'ya yazılır (ilk sürümde bu hata vardı, bkz. akis_hatti.md)."""
    from delta.tables import DeltaTable
    belge = (yigin.withColumn("saat", F.col("pencere.start"))
                  .withColumn("_id", F.concat_ws("|", F.col("magaza_id").cast("string"),
                                                 F.date_format("saat", "yyyy-MM-dd'T'HH:mm:ss'Z'")))
                  .select("_id", "magaza_id", "saat", F.col("pencere.end").alias("saat_bitis"),
                          "brut_ciro", "iade_tutari", "net_ciro", "satis_adet", "iade_adet", "olay_sayisi",
                          F.lit(False).alias("kesin"), F.current_timestamp().alias("guncelleme_zamani"),
                          F.lit(yigin_no).alias("yigin_no"))
                  .cache())
    # Delta: (magaza_id, saat) başına tek satır, MERGE ile güncelle/ekle → idempotent
    if not _delta_var_mi(Ayar.ciro_gecici_yolu):
        belge.write.format("delta").mode("append").save(Ayar.ciro_gecici_yolu)
    else:
        (DeltaTable.forPath(Ayar.spark, Ayar.ciro_gecici_yolu).alias("t")
            .merge(belge.alias("s"), "t._id = s._id")
            .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    if Ayar.mongo and not belge.isEmpty():
        _mongo_yaz(belge, "magaza_saatlik_ciro")
    belge.unpersist()
