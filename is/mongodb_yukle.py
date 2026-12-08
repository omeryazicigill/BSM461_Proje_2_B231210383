# -*- coding: utf-8 -*-
"""MONGODB YÜKLEME — servis deposunu (Z6) toplu hat sonuçlarıyla doldurur.

Ne yapar?
  Veritabanı: bsm461   (bağlantı adresi kitin araclar/ortak.py → MONGO_ADRES)
  Kaynaklar:
    • S3 boyutları   : s3://ham/boyut/satis/urunler.csv, magazalar.csv, s3://ham/satis_baslangic_stok.csv
    • Spark çıktıları: analiz/cikti/a3_magaza_ciro.csv, a5_kategori_satis.csv, a7_donem_sonu_stok.csv
                       (is/toplu_is.py yazar)
    • Ürün başına satış toplamı (500 ürünün hepsi) Spark'ın yazdığı TEMİZ Parquet'ten DuckDB ile hesaplanır
      (s3://islenmis/satis/) — a1 CSV'si yalnızca ilk 10 ürünü içerir.
  Koleksiyonlar:
    urunler, magazalar, stok, magaza_satis, urun_satis, kategori_satis, magaza_saatlik_ciro (akış dolduracak)
  Her belge _id ile ReplaceOne(upsert=True) yazılır → betik ikinci kez çalışınca kopya oluşmaz (idempotent).

Çalıştırma (araclar kapsayıcısında):
  docker compose exec araclar python is/mongodb_yukle.py
  docker compose exec araclar python is/mongodb_yukle.py --kritik-esik 20
"""
import argparse
import csv
import io
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from ortak import MONGO_ADRES, S3_ANAHTAR, S3_GIZLI, s3     # kitin ayarları (düzenlenmedi)

import duckdb
from pymongo import ASCENDING, DESCENDING, MongoClient, ReplaceOne

ap = argparse.ArgumentParser()
# Kritik stok eşiği senaryo kartında YOK → grubun kararı. Varsayılan 20: gerçek başlangıç stokunda
# en küçük değer 50, medyan 129 (docs/veri_sozlugu.md §2); 20 en küçük başlangıç stokunun %40'ı.
# Gerekçesi Z8'de akış verisiyle sınanacak.
ap.add_argument("--kritik-esik", type=int, default=20, help="kritik stok eşiği (adet)")
a = ap.parse_args()

CIKTI = "/kit/analiz/cikti"
SIMDI = datetime.now(timezone.utc)
db = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=5000)["bsm461"]
istemci = s3()


def s3_csv(kova, anahtar):
    """S3'teki küçük CSV'yi satır sözlükleri olarak okur."""
    govde = istemci.get_object(Bucket=kova, Key=anahtar)["Body"].read().decode("utf-8")
    return list(csv.DictReader(io.StringIO(govde)))


def yerel_csv(ad):
    with open(f"{CIKTI}/{ad}.csv", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def sayi(x, tip=float):
    return None if x in ("", None) else tip(x)


# ── Kaynakları oku
urun_satir = s3_csv("ham", "boyut/satis/urunler.csv")
magaza_satir = s3_csv("ham", "boyut/satis/magazalar.csv")
stok_satir = s3_csv("ham", "satis_baslangic_stok.csv")
magaza_ciro = yerel_csv("a3_magaza_ciro")
kategori = yerel_csv("a5_kategori_satis")
donem_sonu = {int(r["urun_id"]): r for r in yerel_csv("a7_donem_sonu_stok")}

ddb = duckdb.connect()
ddb.execute(f"""INSTALL httpfs; LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false;
    SET s3_url_style='path'; SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}';
    SET s3_region='us-east-1';""")
TEMIZ = "read_parquet('s3://islenmis/satis/tarih=*/*.parquet', hive_partitioning = true)"
urun_toplam = {r[0]: r for r in ddb.execute(f"""
    SELECT urun_id,
           coalesce(sum(adet) FILTER (WHERE tur = 'satis'), 0) AS satilan_adet,
           round(coalesce(sum(adet * birim_fiyat) FILTER (WHERE tur = 'satis'), 0), 2) AS ciro,
           coalesce(sum(adet) FILTER (WHERE tur = 'iade'), 0) AS iade_adet,
           max(birim_fiyat) AS birim_fiyat
    FROM {TEMIZ} GROUP BY urun_id""").fetchall()}
donem = ddb.execute(f"SELECT min(olay_zamani), max(olay_zamani) FROM {TEMIZ}").fetchone()
print(f"kaynaklar: urunler {len(urun_satir)} · magazalar {len(magaza_satir)} · baslangic_stok {len(stok_satir)} · "
      f"a3 {len(magaza_ciro)} · a5 {len(kategori)} · a7 {len(donem_sonu)} · ürün toplamı (DuckDB) {len(urun_toplam)}")

urun_bilgi = {int(r["urun_id"]): r for r in urun_satir}
magaza_bilgi = {int(r["magaza_id"]): r for r in magaza_satir}

# ── Belgeleri hazırla
belgeler = {}

# urunler: ürün boyutu (referans koleksiyonu). birim_fiyat temiz veriden (ürün başına sabit).
belgeler["urunler"] = [{
    "_id": u, "kategori": r["kategori"], "marka": r["marka"], "birim_maliyet": float(r["birim_maliyet"]),
    "birim_fiyat": urun_toplam[u][4] if u in urun_toplam else None,
} for u, r in urun_bilgi.items()]

# magazalar: mağaza boyutu (referans koleksiyonu)
belgeler["magazalar"] = [{"_id": m, "sehir": r["sehir"], "metrekare": int(r["metrekare"])}
                         for m, r in magaza_bilgi.items()]

# stok: ürün başına güncel stok. Ürünün kategori/markası KÜÇÜK bir özet olarak gömülür (pano tek okumada
# gösterebilsin); asıl ürün bilgisi urunler koleksiyonunda (urun_id = referans).
belgeler["stok"] = []
for r in stok_satir:
    u = int(r["urun_id"])
    ds = donem_sonu.get(u)
    belgeler["stok"].append({
        "_id": u, "baslangic_stok": int(r["baslangic_stok"]),
        "guncel_stok": int(ds["donem_sonu_stok"]) if ds else int(r["baslangic_stok"]),
        "net_hareket": int(ds["net_hareket"]) if ds and ds["net_hareket"] else 0,
        "kaynak": "toplu (dönem sonu)" if ds else "başlangıç stoku",
        "kritik_esik": a.kritik_esik,
        "guncelleme_zamani": SIMDI,
        "urun": {"kategori": urun_bilgi[u]["kategori"], "marka": urun_bilgi[u]["marka"]},
    })

# magaza_satis: mağaza başına dönem sonuçları; mağaza bilgisi GÖMÜLÜ (küçük, nadiren değişir)
belgeler["magaza_satis"] = [{
    "_id": int(r["magaza_id"]),
    "magaza": {"sehir": r["sehir"], "metrekare": int(r["metrekare"])},
    "brut_ciro": sayi(r["brut_ciro"]), "iade_tutari": sayi(r["iade_tutari"]), "net_ciro": sayi(r["net_ciro"]),
    "satis_adet": sayi(r["satilan_adet"], int), "iade_adet": sayi(r["iade_adet"], int),
    "iade_orani": sayi(r["iade_orani"]), "net_ciro_m2": sayi(r["net_ciro_m2"]),
    "donem": {"bas": donem[0], "bit": donem[1]},
} for r in magaza_ciro]

# urun_satis: ürün başına dönem toplamı (en çok satanlar sorgusu için), kategori/marka gömülü
belgeler["urun_satis"] = [{
    "_id": u, "toplam_adet": int(t[1]), "ciro": float(t[2]), "iade_adet": int(t[3]),
    "iade_orani": round(t[3] / t[1], 4) if t[1] else None,
    "kategori": urun_bilgi[u]["kategori"], "marka": urun_bilgi[u]["marka"],
} for u, t in urun_toplam.items() if u is not None]

# kategori_satis
belgeler["kategori_satis"] = [{
    "_id": r["kategori"], "satilan_adet": int(r["satilan_adet"]), "ciro": float(r["ciro"]),
    "brut_kar": float(r["brut_kar"]),
} for r in kategori]

# ── Yaz (ReplaceOne upsert → idempotent)
print(f"\nYazma ({MONGO_ADRES}, veritabanı bsm461):")
for ad, liste in belgeler.items():
    t0 = time.perf_counter()
    sonuc = db[ad].bulk_write([ReplaceOne({"_id": b["_id"]}, b, upsert=True) for b in liste], ordered=False)
    ms = (time.perf_counter() - t0) * 1000
    print(f"  {ad:<16} {len(liste):>4} belge · eklenen {sonuc.upserted_count:>4} · değişen {sonuc.modified_count:>4} · "
          f"aynı kalan {sonuc.matched_count - sonuc.modified_count:>4} · {ms:7.1f} ms · koleksiyonda {db[ad].count_documents({})}")

# magaza_saatlik_ciro: akış hattı (Z8) dolduracak; şimdilik yalnızca koleksiyon + benzersiz indeks
if "magaza_saatlik_ciro" not in db.list_collection_names():
    db.create_collection("magaza_saatlik_ciro")
print(f"  magaza_saatlik_ciro  boş (akış dolduracak) · koleksiyonda {db['magaza_saatlik_ciro'].count_documents({})}")

# ── İndeksler (erişim desenine göre; docs/mongodb_modeli.md §1)
db.stok.create_index([("guncel_stok", ASCENDING)], name="guncel_stok_1")
db.urun_satis.create_index([("toplam_adet", DESCENDING)], name="toplam_adet_-1")
db.magaza_satis.create_index([("net_ciro", DESCENDING)], name="net_ciro_-1")
db.magaza_saatlik_ciro.create_index([("magaza_id", ASCENDING), ("saat", ASCENDING)], unique=True,
                                    name="magaza_id_1_saat_1")
print("\nİndeksler:")
for ad in ["stok", "urun_satis", "magaza_satis", "magaza_saatlik_ciro"]:
    print(f"  {ad:<20} " + ", ".join(i["name"] + (" (benzersiz)" if i.get("unique") else "")
                                      for i in db[ad].list_indexes()))
print(f"\nkritik_esik = {a.kritik_esik} (grup kararı, senaryo kartında yok)")
