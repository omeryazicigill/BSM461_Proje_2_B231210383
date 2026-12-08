# -*- coding: utf-8 -*-
"""SATIŞ ANALİZİ ÇAPRAZ DOĞRULAMA — Spark sonuçlarını DuckDB ile BAĞIMSIZ olarak yeniden hesaplar.

Neden?  Bir sonucun doğru olduğunu göstermenin en iyi yolu, onu başka bir motorla ve başka bir kodla
        yeniden hesaplayıp aynı sayıyı bulmaktır. Spark (is/toplu_is.py) ve DuckDB aynı temiz Parquet'i
        okur; hesaplar ayrı yazılmıştır.

Ne yapar?
  • s3://islenmis/satis/tarih=*/*.parquet (toplu_is.py'nin yazdığı temiz veri) üzerinde DuckDB ile:
      A1 en çok satan 10 ürün · A2 en çok iade edilen 10 ürün · A3 mağaza brüt/net ciro ·
      A4 mağaza iade oranı · A5 kategori ciro ve brüt kâr (urunler.csv join) · A6 saatlik satış
  • analiz/cikti/*.csv dosyalarındaki Spark sonuçlarıyla karşılaştırır, her kontrol için EŞLEŞTİ / EŞLEŞMEDİ yazar.

Çalıştırma (araclar kapsayıcısında):
  docker compose exec araclar python analiz/satis_analiz.py
"""
import csv
import sys

sys.path.insert(0, "/kit/araclar")
from ortak import S3_ANAHTAR, S3_GIZLI

import duckdb

CIKTI = "/kit/analiz/cikti"
PARQUET = "s3://islenmis/satis/tarih=*/*.parquet"
TOLERANS = 0.01          # parasal değerlerde kuruş farkı (yuvarlama) kabul edilir

db = duckdb.connect()
db.execute(f"""INSTALL httpfs; LOAD httpfs;
    SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';
    SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}'; SET s3_region='us-east-1';
    SET TimeZone='Europe/Istanbul';""")
db.execute(f"CREATE VIEW v AS SELECT * FROM read_parquet('{PARQUET}', hive_partitioning = true)")
db.execute("CREATE VIEW urunler AS SELECT * FROM read_csv_auto('s3://ham/boyut/satis/urunler.csv')")

sonuclar = []


def spark_oku(ad):
    with open(f"{CIKTI}/{ad}.csv", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def esit(x, y):
    try:
        return abs(float(x) - float(y)) <= TOLERANS * max(1.0, abs(float(y))) * 1e-6 + TOLERANS
    except (TypeError, ValueError):
        return str(x) == str(y)


def kontrol(ad, duck, spark, alanlar):
    """duck: DuckDB satırları (dict), spark: CSV satırları (dict). Sıra ve değerler karşılaştırılır."""
    hatalar = []
    if len(duck) != len(spark):
        hatalar.append(f"satır sayısı DuckDB {len(duck)} ≠ Spark {len(spark)}")
    for i, (d, s) in enumerate(zip(duck, spark)):
        for a in alanlar:
            if not esit(d[a], s[a]):
                hatalar.append(f"satır {i + 1} alan {a}: DuckDB {d[a]} ≠ Spark {s[a]}")
    durum = "EŞLEŞTİ" if not hatalar else "EŞLEŞMEDİ"
    sonuclar.append((ad, durum))
    print(f"  {durum:<10} {ad}  ({len(duck)} satır, alanlar: {', '.join(alanlar)})")
    for h in hatalar[:5]:
        print("             " + h)


def sorgu(sql):
    imlec = db.execute(sql)
    adlar = [c[0] for c in imlec.description]
    return [dict(zip(adlar, r)) for r in imlec.fetchall()]


toplam = db.sql("SELECT count(*) FROM v").fetchone()[0]
print(f"DuckDB temiz Parquet satır sayısı: {toplam:,}\n")

kontrol("A1 en çok satan 10 ürün", sorgu("""
    SELECT urun_id, sum(adet) satilan_adet, round(sum(adet * birim_fiyat), 2) ciro
    FROM v WHERE tur = 'satis' GROUP BY urun_id ORDER BY satilan_adet DESC LIMIT 10"""),
    spark_oku("a1_en_cok_satan_10_urun"), ["urun_id", "satilan_adet", "ciro"])

kontrol("A2 en çok iade edilen 10 ürün", sorgu("""
    WITH i AS (SELECT urun_id, sum(adet) iade_adet FROM v WHERE tur = 'iade' GROUP BY 1),
         s AS (SELECT urun_id, sum(adet) satilan_adet FROM v WHERE tur = 'satis' GROUP BY 1)
    SELECT i.urun_id, iade_adet, satilan_adet, round(iade_adet / satilan_adet, 4) iade_orani
    FROM i LEFT JOIN s USING (urun_id) ORDER BY iade_adet DESC, urun_id LIMIT 10"""),
    spark_oku("a2_en_cok_iade_10_urun"), ["urun_id", "iade_adet", "satilan_adet", "iade_orani"])

magaza = sorgu("""
    SELECT magaza_id,
           round(sum(CASE WHEN tur = 'satis' THEN adet * birim_fiyat END), 2) brut_ciro,
           round(sum(CASE WHEN tur = 'iade'  THEN adet * birim_fiyat END), 2) iade_tutari,
           sum(CASE WHEN tur = 'satis' THEN adet END) satilan_adet,
           sum(CASE WHEN tur = 'iade'  THEN adet END) iade_adet
    FROM v WHERE magaza_id IS NOT NULL GROUP BY magaza_id""")
for m in magaza:
    m["net_ciro"] = round(m["brut_ciro"] - (m["iade_tutari"] or 0), 2)
    m["iade_orani"] = round(m["iade_adet"] / m["satilan_adet"], 4)
kontrol("A3 mağaza brüt / net ciro", sorted(magaza, key=lambda m: -m["net_ciro"]),
        spark_oku("a3_magaza_ciro"), ["magaza_id", "brut_ciro", "iade_tutari", "net_ciro"])
spark_a4 = sorted(spark_oku("a4_magaza_iade_orani"), key=lambda r: int(r["magaza_id"]))
kontrol("A4 mağaza iade oranı", sorted(magaza, key=lambda m: m["magaza_id"]), spark_a4,
        ["magaza_id", "satilan_adet", "iade_adet", "iade_orani"])

kontrol("A5 kategori ciro ve brüt kâr (urunler join)", sorgu("""
    SELECT kategori, sum(adet) satilan_adet, round(sum(adet * birim_fiyat), 2) ciro,
           round(sum(adet * birim_fiyat - adet * birim_maliyet), 2) brut_kar
    FROM v JOIN urunler USING (urun_id) WHERE tur = 'satis' GROUP BY kategori ORDER BY ciro DESC"""),
    spark_oku("a5_kategori_satis"), ["kategori", "satilan_adet", "ciro", "brut_kar"])

kontrol("A6 saatlik satış (Türkiye saati)", sorgu("""
    -- Parquet'teki zaman UTC'dir ve DuckDB onu saat dilimsiz TIMESTAMP olarak okur (SET TimeZone etkilemez).
    -- Türkiye 2016'dan beri sabit UTC+3 (yaz saati yok) → yerel saat = UTC + 3 saat.
    SELECT hour(olay_zamani + INTERVAL 3 HOUR) saat, sum(adet) satilan_adet, round(sum(adet * birim_fiyat), 2) ciro, count(*) satis_olayi
    FROM v WHERE tur = 'satis' GROUP BY 1 ORDER BY 1"""),
    spark_oku("a6_saatlik_satis"), ["saat", "satilan_adet", "ciro", "satis_olayi"])

eslesen = sum(1 for _, d in sonuclar if d == "EŞLEŞTİ")
print(f"\nSONUÇ: {eslesen} / {len(sonuclar)} kontrol eşleşti")
