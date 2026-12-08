# -*- coding: utf-8 -*-
"""VERİ İNCELEME — satış şablonunun gerçek verisini tanımak için (Adım 3).

Ne yapar?
  Üreticinin yazdığı GERÇEK veriye bakar ve şunları ölçer:
    (a) olay alanlarının adları ve tipleri (DuckDB'nin çıkardığı)
    (b) "tur" alanının değerleri ve sayıları
    (c) sayısal alanların en küçük / en büyük değerleri
    (d) çarpıklık: en çok olay üreten ürünler ve mağazalar, Kafka bölüm dağılımı
    (e) tekrarlanan olaylar
    (f) eksik ya da boş (null) alanlı kirli kayıtlar
    (g) akıştaki geç olaylar (Kafka zamanı − olay_zamani)
    (h) başlangıç stoku ve boyut tabloları (urunler, magazalar)
  Ayrıca her kusurdan gerçek örnekleri kanit/kusur_ornekleri.txt dosyasına yazar.

Nereden okur?
  • Toplu örnek : s3://ham/satis/*/*.jsonl  (uretici.py --toplu ile yazılan)
  • Boyutlar    : s3://ham/satis_baslangic_stok.csv, s3://ham/boyut/satis/*.csv
  • Akış örneği : kanit/kafka_satislar_ornek.txt (kafka-console-consumer çıktısı)

Nasıl çalışır?  (araclar kapsayıcısında)
  docker compose exec araclar python analiz/veri_inceleme.py
"""
import json
import sys
from collections import Counter
from datetime import datetime

sys.path.insert(0, "/kit/araclar")
from ortak import s3, S3_ANAHTAR, S3_GIZLI   # kitin ortak ayarları (adres, anahtar)

import duckdb

ALANLAR = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]
AKIS_DOSYASI = "/kit/kanit/kafka_satislar_ornek.txt"
KUSUR_DOSYASI = "/kit/kanit/kusur_ornekleri.txt"


def baslik(metin):
    print()
    print("── " + metin + " " + "─" * max(3, 60 - len(metin)))


# ─────────────────────────────────────── DuckDB'yi S3'e bağla (kit README'deki ayarlar)
db = duckdb.connect()
db.execute(f"""INSTALL httpfs; LOAD httpfs;
    SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';
    SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}'; SET s3_region='us-east-1'""")
HAM = "s3://ham/satis/*/*.jsonl"

# ─────────────────────────────────────── ham satırları Python'a da al (eksik alan ≠ null ayrımı için)
istemci = s3()
anahtarlar = [o["Key"] for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket="ham", Prefix="satis/")
              for o in sayfa.get("Contents", [])]
satirlar = []
for k in sorted(anahtarlar):
    govde = istemci.get_object(Bucket="ham", Key=k)["Body"].read().decode("utf-8")
    satirlar += [s for s in govde.splitlines() if s.strip()]
olaylar = [json.loads(s) for s in satirlar]

baslik("Toplu örnek (S3)")
print(f"dosya sayısı: {len(anahtarlar)} · satır sayısı: {len(satirlar)}")
for k in sorted(anahtarlar):
    print("  s3://ham/" + k)

# (a) alanlar ve tipler
baslik("(a) Alanlar ve DuckDB'nin çıkardığı tipler")
for ad, tip, *_ in db.sql(f"DESCRIBE SELECT * FROM read_json_auto('{HAM}')").fetchall():
    print(f"  {ad:<12} {tip}")

# (b) tur değerleri
baslik("(b) tur değerleri (toplu örnek)")
for tur, n in db.sql(f"SELECT tur, count(*) n FROM read_json_auto('{HAM}') GROUP BY 1 ORDER BY 2 DESC").fetchall():
    print(f"  {str(tur):<12} {n:>7}  (%{100 * n / len(satirlar):.2f})")

# (c) sayısal alanların aralığı
baslik("(c) Sayısal alanların aralığı")
for tur, mn, mx in db.sql(f"""SELECT tur, min(adet), max(adet) FROM read_json_auto('{HAM}')
                             WHERE tur IS NOT NULL GROUP BY 1 ORDER BY 1""").fetchall():
    print(f"  adet ({tur}): {mn} … {mx}")
r = db.sql(f"""SELECT min(birim_fiyat), max(birim_fiyat), min(magaza_id), max(magaza_id),
                      min(urun_id), max(urun_id), count(DISTINCT urun_id), count(DISTINCT magaza_id),
                      min(olay_zamani), max(olay_zamani)
               FROM read_json_auto('{HAM}')""").fetchone()
print(f"  birim_fiyat : {r[0]} … {r[1]}")
print(f"  magaza_id   : {r[2]} … {r[3]}  ({r[7]} farklı mağaza)")
print(f"  urun_id     : {r[4]} … {r[5]}  ({r[6]} farklı ürün)")
print(f"  olay_zamani : {r[8]} … {r[9]}")
fiyat_tutarsiz = db.sql(f"""SELECT count(*) FROM (SELECT urun_id FROM read_json_auto('{HAM}')
                           WHERE urun_id IS NOT NULL AND birim_fiyat IS NOT NULL
                           GROUP BY 1 HAVING count(DISTINCT birim_fiyat) > 1)""").fetchone()[0]
print(f"  birden çok birim_fiyat'ı olan ürün sayısı: {fiyat_tutarsiz}")

# (d) çarpıklık
baslik("(d) Çarpık anahtar — urun_id (Kafka anahtarı)")
urun_say = Counter(o.get("urun_id") for o in olaylar)
for u, n in urun_say.most_common(10):
    print(f"  urun_id {str(u):>4}: {n:>6} olay  (%{100 * n / len(olaylar):.2f})")
ilk10 = sum(n for _, n in urun_say.most_common(10))
print(f"  ilk 10 ürünün payı: %{100 * ilk10 / len(olaylar):.2f}  (500 ürün eşit olsaydı: %2.00)")
print(f"  en az olaylı ürünün olay sayısı: {min(n for u, n in urun_say.items() if u is not None)}")

baslik("(d) Çarpıklık — magaza_id")
magaza_say = Counter(o.get("magaza_id") for o in olaylar)
for m, n in magaza_say.most_common():
    print(f"  magaza_id {str(m):>4}: {n:>6} olay  (%{100 * n / len(olaylar):.2f})")

# Akış örneği (kafka-console-consumer: CreateTime:<ms> \t Partition:<n> \t <anahtar> \t <json>)
akis = []
with open(AKIS_DOSYASI, encoding="utf-8") as f:
    for satir in f:
        parca = satir.rstrip("\n").split("\t", 3)
        if len(parca) != 4:
            continue
        akis.append({"kafka_ms": int(parca[0].split(":")[1]), "bolum": int(parca[1].split(":")[1]),
                     "anahtar": parca[2], "ham": parca[3], "deger": json.loads(parca[3])})

baslik("(d) Akış örneği — Kafka bölüm dağılımı (konu satislar)")
print(f"  akış örneğindeki mesaj sayısı: {len(akis)}")
for b, n in sorted(Counter(m["bolum"] for m in akis).items()):
    print(f"  bölüm {b}: {n} mesaj")

# (e) tekrarlar
baslik("(e) Tekrarlanan olaylar")
satir_say = Counter(satirlar)
tekrar_satir = [s for s, n in satir_say.items() if n > 1]
print(f"  toplu: birebir aynı JSON satırı >1 kez geçen olay: {len(tekrar_satir)} "
      f"(fazladan satır: {sum(satir_say[s] - 1 for s in tekrar_satir)})")
akis_say = Counter(m["ham"] for m in akis)
akis_tekrar = [s for s, n in akis_say.items() if n > 1]
print(f"  akış: birebir aynı mesaj >1 kez geçen olay: {len(akis_tekrar)}")
sid_toplu = Counter(o.get("siparis_id") for o in olaylar if o.get("siparis_id"))
ayni_sid_farkli = [s for s in sid_toplu if sid_toplu[s] > 1 and
                   len({json.dumps(o, sort_keys=True) for o in olaylar if o.get("siparis_id") == s}) > 1]
print(f"  toplu: aynı siparis_id'li ama içeriği farklı satır grubu: {len(ayni_sid_farkli)}")
sid_akis = {m["deger"].get("siparis_id") for m in akis}
ortak_sid = sorted(s for s in sid_akis if s in sid_toplu)
print(f"  akış ve toplu örnekte ortak siparis_id sayısı: {len(ortak_sid)}")
for s in ortak_sid[:2]:
    a = next(m["deger"] for m in akis if m["deger"].get("siparis_id") == s)
    t = next(o for o in olaylar if o.get("siparis_id") == s)
    print(f"    {s}  akış → urun {a.get('urun_id')}, magaza {a.get('magaza_id')}, {a.get('olay_zamani')}")
    print(f"    {s}  toplu → urun {t.get('urun_id')}, magaza {t.get('magaza_id')}, {t.get('olay_zamani')}")

# (f) kirli kayıtlar
baslik("(f) Kirli kayıtlar (eksik alan ya da null)")
eksik = Counter()
bos = Counter()
kirli = []
for s, o in zip(satirlar, olaylar):
    sorun = [("eksik", a) for a in ALANLAR if a not in o] + [("null", a) for a in ALANLAR if a in o and o[a] is None]
    for tur_, a in sorun:
        (eksik if tur_ == "eksik" else bos)[a] += 1
    if sorun:
        kirli.append((sorun, s))
print(f"  toplu: kirli satır sayısı: {len(kirli)} / {len(satirlar)}  (%{100 * len(kirli) / len(satirlar):.2f})")
print(f"  {'alan':<12} {'eksik':>6} {'null':>6}")
for a in ALANLAR:
    print(f"  {a:<12} {eksik[a]:>6} {bos[a]:>6}")
akis_kirli = [m for m in akis if any(a not in m["deger"] or m["deger"][a] is None for a in ALANLAR)]
print(f"  akış: kirli mesaj sayısı: {len(akis_kirli)} / {len(akis)}")

# (g) geç olaylar
baslik("(g) Akıştaki geç olaylar (Kafka zamanı − olay_zamani)")
gec = []
for m in akis:
    oz = m["deger"].get("olay_zamani")
    if not oz:
        continue
    olay_ms = datetime.fromisoformat(oz.replace("Z", "+00:00")).timestamp() * 1000
    gecikme_s = (m["kafka_ms"] - olay_ms) / 1000
    if gecikme_s > 30:
        gec.append((gecikme_s, m))
print(f"  30 sn'den geç gelen mesaj: {len(gec)} / {len(akis)}")
for g, m in sorted(gec, key=lambda x: -x[0]):
    print(f"    {g:8.1f} sn ({g / 60:.1f} dk) geç · bölüm {m['bolum']} · {m['deger'].get('siparis_id')}")

# (h) başlangıç stoku ve boyut tabloları
baslik("(h) Başlangıç stoku ve boyut tabloları")
for yol in ["s3://ham/satis_baslangic_stok.csv", "s3://ham/boyut/satis/urunler.csv",
            "s3://ham/boyut/satis/magazalar.csv"]:
    print(f"\n  {yol}")
    sayi = db.sql(f"SELECT count(*) FROM read_csv_auto('{yol}')").fetchone()[0]
    print(f"  satır sayısı: {sayi}")
    for ad, tip, *_ in db.sql(f"DESCRIBE SELECT * FROM read_csv_auto('{yol}')").fetchall():
        print(f"    {ad:<16} {tip}")
    print("  ilk 5 satır:")
    for satir in db.sql(f"SELECT * FROM read_csv_auto('{yol}') LIMIT 5").fetchall():
        print("    " + ", ".join(str(x) for x in satir))
mn, mx, ort, med = db.sql("""SELECT min(baslangic_stok), max(baslangic_stok), round(avg(baslangic_stok),1),
                             median(baslangic_stok) FROM read_csv_auto('s3://ham/satis_baslangic_stok.csv')""").fetchone()
print(f"\n  baslangic_stok: en az {mn} · en çok {mx} · ortalama {ort} · medyan {med}")
print("  urunler.csv kategori dağılımı:")
for k, n in db.sql("SELECT kategori, count(*) FROM read_csv_auto('s3://ham/boyut/satis/urunler.csv') GROUP BY 1 ORDER BY 2 DESC").fetchall():
    print(f"    {k:<12} {n}")
print("  magazalar.csv şehir dağılımı:")
for k, n in db.sql("SELECT sehir, count(*) FROM read_csv_auto('s3://ham/boyut/satis/magazalar.csv') GROUP BY 1 ORDER BY 2 DESC").fetchall():
    print(f"    {k:<12} {n}")

# ─────────────────────────────────────── kusur örneklerini dosyaya yaz
with open(KUSUR_DOSYASI, "w", encoding="utf-8") as f:
    f.write("KUSUR ÖRNEKLERİ · grup B231210383 · şablon satis\n")
    f.write("Kaynak: analiz/veri_inceleme.py (gerçek veriden, uydurma yok)\n")
    f.write("Toplu örnek: s3://ham/satis/ (" + str(len(satirlar)) + " satır) · Akış örneği: kanit/kafka_satislar_ornek.txt ("
            + str(len(akis)) + " mesaj)\n")

    f.write("\n1) ÇARPIK ANAHTAR (urun_id) — toplu örnek\n")
    for u, n in urun_say.most_common(5):
        f.write(f"   urun_id {u}: {n} olay (%{100 * n / len(olaylar):.2f})\n")
    f.write(f"   ilk 10 ürünün payı: %{100 * ilk10 / len(olaylar):.2f} (eşit dağılımda %2)\n")
    f.write(f"   en az olaylı ürün: {min(n for u, n in urun_say.items() if u is not None)} olay\n")
    for m, n in magaza_say.most_common(3):
        f.write(f"   magaza_id {m}: {n} olay (%{100 * n / len(olaylar):.2f}; 20 mağaza eşit olsaydı %5)\n")

    f.write("\n2) GEÇ OLAY — akış örneği (Kafka CreateTime − olay_zamani > 30 sn)\n")
    if gec:
        for g, m in sorted(gec, key=lambda x: -x[0]):
            f.write(f"   {g:.1f} sn ({g / 60:.1f} dk) geç · Partition:{m['bolum']} · CreateTime:{m['kafka_ms']}\n")
            f.write(f"   {m['ham']}\n")
    else:
        f.write("   Bu örnekte geç olay YOK.\n")

    f.write("\n3) TEKRARLANAN OLAY — toplu örnek (birebir aynı JSON satırı iki kez)\n")
    f.write(f"   toplam {len(tekrar_satir)} olay iki kez yazılmış. İlk 3 örnek:\n")
    for s in tekrar_satir[:3]:
        f.write(f"   {satir_say[s]} kez: {s}\n")
    f.write(f"   Akış örneğinde tekrar: {len(akis_tekrar)}\n")
    for s in akis_tekrar[:3]:
        f.write(f"   {akis_say[s]} kez: {s}\n")

    f.write("\n4) EKSİK / KİRLİ KAYIT — toplu örnek\n")
    f.write(f"   toplam {len(kirli)} kirli satır. Her sorun türünden birer örnek:\n")
    gorulen = set()
    for sorun, s in kirli:
        anahtar = sorun[0]
        if anahtar in gorulen:
            continue
        gorulen.add(anahtar)
        f.write(f"   [{anahtar[0]}: {anahtar[1]}] {s}\n")
    f.write(f"   Akış örneğinde kirli mesaj: {len(akis_kirli)}\n")
    for m in akis_kirli[:3]:
        f.write(f"   {m['ham']}\n")

print(f"\n✓ kusur örnekleri yazıldı: kanit/kusur_ornekleri.txt")
