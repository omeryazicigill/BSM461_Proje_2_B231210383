# -*- coding: utf-8 -*-
"""Z9 · Satış ve stok sonuçlarını Elasticsearch'e aktarır (Kibana panosu bu indeksleri okur).

Kaynaklar (hepsi önceki aşamaların GERÇEK çıktıları):
  TOPLU (kaynak = "toplu", dönem 2026-11-05 … 2026-11-18):
    • MongoDB bsm461.stok         → satis_stok           (ürün başına dönem sonu stoğu, Z6)
    • MongoDB bsm461.urun_satis   → satis_urun_ozet      (ürün başına satılan / iade adet, ciro)
    • MongoDB bsm461.magaza_satis → satis_magaza_ozet    (mağaza başına brüt/net ciro, iade oranı)
    • Temiz Parquet s3://islenmis/satis/ (Spark toplu hattı, Z5) → DuckDB ile mağaza × saat (UTC) cirosu
                                   → satis_magaza_saatlik
  AKIŞ (kaynak = "akis", Z8 akış hattının MongoDB çıktısı, varsayılan veritabanı bsm461_deney):
    • stok_canli          → satis_stok
    • magaza_saatlik_ciro → satis_magaza_saatlik
Belge kimlikleri sabit ("<kaynak>|<anahtar>"): betik kaç kez çalışırsa çalışsın belge sayısı değişmez,
aynı belge yeni değeriyle üzerine yazılır (idempotent).

Çalıştırma (araclar kapsayıcısında):
  docker compose exec araclar python analiz/es_aktar.py                 # bir kez
  docker compose exec araclar python analiz/es_aktar.py --dongu 30      # her 30 sn'de bir (canlı pano)
  docker compose exec araclar python analiz/es_aktar.py --yalniz-akis --dongu 30   # yalnızca akış (hızlı)
  canlı demo (Z9): --akis-db bsm461_canli  (akış işi --etiket pano --mongo-db bsm461_canli ile çalıştı)
"""
import argparse, csv, io, json, os, sys, time
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from ortak import ES_ADRES, MONGO_ADRES, S3_ANAHTAR, S3_GIZLI, s3     # kitin ayarları (düzenlenmedi)
from elasticsearch import Elasticsearch, helpers
from pymongo import MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--akis-db", default="bsm461_deney", help="akış hattının yazdığı MongoDB veritabanı")
ap.add_argument("--toplu-db", default="bsm461", help="toplu sonuçların MongoDB veritabanı (Z6)")
ap.add_argument("--dongu", type=int, default=0, help="N > 0 ise her N saniyede bir yeniden eşitle")
ap.add_argument("--yalniz-akis", action="store_true", help="toplu kısmı atla (döngüde hız için)")
a = ap.parse_args()

KLASOR = "/kit/pano/indeksler"
es = Elasticsearch(ES_ADRES, request_timeout=60)
mongo = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=5000)


def indeksleri_kur():
    """Eşlemesi (mapping) pano/indeksler/<ad>.json'da olan indeksleri yoksa oluşturur."""
    for dosya in sorted(os.listdir(KLASOR)):
        ad = dosya.removesuffix(".json")
        if not es.indices.exists(index=ad):
            es.indices.create(index=ad, **json.load(open(f"{KLASOR}/{dosya}", encoding="utf-8")))
            print(f"  indeks oluşturuldu: {ad}")


def s3_csv(anahtar):
    govde = s3().get_object(Bucket="ham", Key=anahtar)["Body"].read().decode("utf-8")
    return list(csv.DictReader(io.StringIO(govde)))


# Boyut tabloları: ürünün kategorisi/markası, mağazanın şehri (S3'teki üretici çıktısı)
URUN = {int(r["urun_id"]): r for r in s3_csv("boyut/satis/urunler.csv")}
MAGAZA = {int(r["magaza_id"]): r for r in s3_csv("boyut/satis/magazalar.csv")}


def magaza_adi(m):
    return f"mağaza {m} ({MAGAZA[m]['sehir']})" if m in MAGAZA else f"mağaza {m}"


def iso(t):
    """MongoDB/DuckDB zamanı (saat dilimsiz, UTC) → ISO metni (Z ile)."""
    if t is None:
        return None
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    return t.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def toplu_belgeler():
    db = mongo[a.toplu_db]
    simdi = iso(datetime.now(timezone.utc))
    # 1) Ürün başına dönem sonu stoğu
    for d in db.stok.find():
        u = int(d["_id"])
        yield {"_index": "satis_stok", "_id": f"toplu|{u}", "_source": {
            "urun_id": u, "kategori": d["urun"]["kategori"], "marka": d["urun"]["marka"],
            "baslangic_stok": d["baslangic_stok"], "guncel_stok": d["guncel_stok"], "net_hareket": d["net_hareket"],
            "kritik_esik": d["kritik_esik"], "kritik": d["guncel_stok"] < d["kritik_esik"], "kaynak": "toplu",
            "guncelleme_zamani": iso(d["guncelleme_zamani"])}}
    # 2) Ürün başına satış özeti
    for d in db.urun_satis.find():
        u = int(d["_id"])
        yield {"_index": "satis_urun_ozet", "_id": f"toplu|{u}", "_source": {
            "urun_id": u, "urun_adi": f"ürün {u}", "kategori": d["kategori"], "marka": d["marka"],
            "toplam_adet": d["toplam_adet"], "ciro": d["ciro"], "iade_adet": d["iade_adet"],
            "iade_orani": d["iade_orani"], "kaynak": "toplu", "guncelleme_zamani": simdi}}
    # 3) Mağaza başına dönem özeti
    for d in db.magaza_satis.find():
        m = int(d["_id"])
        yield {"_index": "satis_magaza_ozet", "_id": f"toplu|{m}", "_source": {
            "magaza_id": m, "magaza_adi": magaza_adi(m), "sehir": d["magaza"]["sehir"],
            "metrekare": d["magaza"]["metrekare"], "brut_ciro": d["brut_ciro"], "iade_tutari": d["iade_tutari"],
            "net_ciro": d["net_ciro"], "satis_adet": d["satis_adet"], "iade_adet": d["iade_adet"],
            "iade_orani": d["iade_orani"], "net_ciro_m2": d["net_ciro_m2"],
            "donem_bas": iso(d["donem"]["bas"]), "donem_bit": iso(d["donem"]["bit"]),
            "kaynak": "toplu", "guncelleme_zamani": simdi}}
    # 4) Mağaza × saat cirosu: Spark'ın yazdığı temiz Parquet'ten (DuckDB). Saat UTC'ye göre kesilir.
    #    Tanımlar akış hattıyla aynı: brüt = Σ adet×fiyat (satis), iade = Σ adet×fiyat (iade), net = brüt − iade.
    import duckdb
    ddb = duckdb.connect()
    ddb.execute(f"""INSTALL httpfs; LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false;
        SET s3_url_style='path'; SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}';
        SET s3_region='us-east-1'; SET TimeZone='UTC';""")
    satirlar = ddb.execute("""
        SELECT magaza_id, date_trunc('hour', olay_zamani) AS saat,
               round(sum(CASE WHEN tur = 'satis' THEN adet * birim_fiyat ELSE 0 END), 2) AS brut,
               round(sum(CASE WHEN tur = 'iade'  THEN adet * birim_fiyat ELSE 0 END), 2) AS iade,
               sum(CASE WHEN tur = 'satis' THEN adet ELSE 0 END) AS satis_adet,
               sum(CASE WHEN tur = 'iade'  THEN adet ELSE 0 END) AS iade_adet,
               count(*) AS olay
        FROM read_parquet('s3://islenmis/satis/tarih=*/*.parquet', hive_partitioning = true)
        WHERE tur IN ('satis', 'iade') AND magaza_id IS NOT NULL
        GROUP BY 1, 2""").fetchall()
    for m, saat, brut, iade, sa, ia, olay in satirlar:
        m = int(m)
        yield {"_index": "satis_magaza_saatlik", "_id": f"toplu|{m}|{iso(saat)}", "_source": {
            "magaza_id": m, "sehir": MAGAZA.get(m, {}).get("sehir"), "saat": iso(saat),
            "brut_ciro": brut, "iade_tutari": iade, "net_ciro": round(brut - iade, 2),
            "satis_adet": int(sa), "iade_adet": int(ia), "olay_sayisi": int(olay), "kesin": True,
            "kaynak": "toplu", "guncelleme_zamani": simdi}}


def akis_belgeleri():
    db = mongo[a.akis_db]
    for d in db.stok_canli.find():
        u = int(d["urun_id"])
        yield {"_index": "satis_stok", "_id": f"akis|{u}", "_source": {
            "urun_id": u, "kategori": URUN.get(u, {}).get("kategori"), "marka": URUN.get(u, {}).get("marka"),
            "baslangic_stok": d["baslangic_stok"], "guncel_stok": d["guncel_stok"], "net_hareket": d["net_hareket"],
            "hareket_sayisi": d["hareket_sayisi"], "kritik_esik": d["kritik_esik"], "kritik": d["kritik"],
            "kaynak": "akis", "guncelleme_zamani": iso(d["guncelleme_zamani"]), "gecikme_sn": d.get("gecikme_sn")}}
    for d in db.magaza_saatlik_ciro.find():
        m = int(d["magaza_id"])
        yield {"_index": "satis_magaza_saatlik", "_id": f"akis|{m}|{iso(d['saat'])}", "_source": {
            "magaza_id": m, "sehir": MAGAZA.get(m, {}).get("sehir"), "saat": iso(d["saat"]),
            "brut_ciro": d["brut_ciro"], "iade_tutari": d["iade_tutari"], "net_ciro": d["net_ciro"],
            "satis_adet": d["satis_adet"], "iade_adet": d["iade_adet"], "olay_sayisi": d["olay_sayisi"],
            "kesin": d["kesin"], "kaynak": "akis", "guncelleme_zamani": iso(d["guncelleme_zamani"])}}


def say():
    es.indices.refresh(index="satis_*")
    sonuc = {}
    for ad in ["satis_stok", "satis_magaza_saatlik", "satis_urun_ozet", "satis_magaza_ozet"]:
        r = es.search(index=ad, size=0, aggs={"k": {"terms": {"field": "kaynak"}}})
        sonuc[ad] = {b["key"]: b["doc_count"] for b in r["aggregations"]["k"]["buckets"]}
    return sonuc


indeksleri_kur()
tur = 0
while True:
    tur += 1
    bas = time.time()
    if not a.yalniz_akis and tur == 1:
        ok, hata = helpers.bulk(es, toplu_belgeler(), raise_on_error=False)
        print(f"[{iso(datetime.now(timezone.utc))}] toplu: {ok} belge yazıldı, hata {len(hata)}", flush=True)
    ok, hata = helpers.bulk(es, akis_belgeleri(), raise_on_error=False)
    print(f"[{iso(datetime.now(timezone.utc))}] akış: {ok} belge yazıldı, hata {len(hata)} · "
          f"{time.time() - bas:.1f} sn · indeks başına belge (kaynak): {say()}", flush=True)
    if hata:
        print("  ilk hata:", str(hata[0])[:300], flush=True)
    if not a.dongu:
        break
    try:
        time.sleep(max(0, a.dongu - (time.time() - bas)))
    except KeyboardInterrupt:          # Ctrl+C / SIGINT: bekleme sırasında temiz çıkış (yazma yarıda kalmaz)
        print(f"[{iso(datetime.now(timezone.utc))}] durduruldu ({tur} tur)", flush=True)
        break
