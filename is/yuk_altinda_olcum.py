# -*- coding: utf-8 -*-
"""YÜK ALTINDA ÖLÇÜMLER (Z6, Z9) — 2026-12-08'de rapordaki iki "ölçülmedi" notunu kapatmak için yazıldı.

İki kip:
  mongo   Akış işi MongoDB'ye yazarken servis sorgularının (is/mongodb_sorgular.py ile aynı a, a', b, c, c', d,
          e1, e2) gecikmesini ölçer. Sorgular --sure saniye boyunca sırayla, aralıksız döner; her sorgunun
          p50 / p95 / p99 / en büyük değeri yazılır. Aynı pencerede MongoDB'nin insert/update sayaçları
          (serverStatus.opcounters) okunur: yazma yükünün gerçekten olduğunu gösterir.
  isaret  Uçtan uca gecikme: olay → Kafka → Spark akış → MongoDB → es_aktar → Elasticsearch'te aranabilir.
          Var olmayan 21 numaralı mağaza adına tek bir "işaret" olayı gönderilir (üretici yalnızca 1–20
          mağazaları üretir, bu yüzden 21'in sayacı yalnızca işaretle artar). Sonra ES 0,5 sn'de bir
          (zorla refresh YAPMADAN, yani panonun gördüğü gibi) sorgulanır; mağaza 21'in olay_sayisi artınca
          geçen süre kaydedilir. Kibana'nın kendi yenileme aralığı (pano ayarı 30 sn) bu sürenin üstüne eklenir.

Çalıştırma (araclar kapsayıcısında; akış işi ve üretici ayrı terminallerde çalışıyor olmalı):
  python is/yuk_altinda_olcum.py mongo  --sure 150 --etiket "40 olay/sn"
  python is/yuk_altinda_olcum.py isaret --adet 6 --konu satislar_yuk
Çıktı ekrana ve kanit/yuk_altinda_olcum.txt dosyasına (eklenerek) yazılır.
"""
import argparse
import json
import random
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from ortak import MONGO_ADRES, ES_ADRES, KAFKA

ap = argparse.ArgumentParser()
ap.add_argument("kip", choices=["mongo", "isaret"])
ap.add_argument("--sure", type=int, default=150)
ap.add_argument("--etiket", default="")
ap.add_argument("--kritik-esik", type=int, default=20)
ap.add_argument("--yazilan-db", default="bsm461_yuk", help="akış işinin yazdığı veritabanı (yazma sayısını göstermek için)")
ap.add_argument("--adet", type=int, default=6)
ap.add_argument("--konu", default="satislar_yuk")
ap.add_argument("--zaman-asimi", type=int, default=240)
a = ap.parse_args()

CIKTI = "/kit/kanit/yuk_altinda_olcum.txt"
SINIR_MS = 200
satirlar = []


def yaz(s=""):
    print(s, flush=True)
    satirlar.append(s)


def yuzdelik(s, p):
    s = sorted(s)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


def simdi():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


if a.kip == "mongo":
    from pymongo import MongoClient
    istemci = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=5000)
    db = istemci["bsm461"]
    rnd = random.Random(42)
    boru = lambda u: [{"$match": {"_id": u}}, {"$project": {"guncel_stok": 1}},
                      {"$lookup": {"from": "urunler", "localField": "_id", "foreignField": "_id", "as": "urun"}}]
    sorgular = [
        ("(a) kritik stok", lambda: list(db.stok.find({"guncel_stok": {"$lt": a.kritik_esik}}, {"guncel_stok": 1, "urun": 1}).sort("guncel_stok", 1))),
        ("(a') indekssiz alan", lambda: list(db.stok.find({"baslangic_stok": {"$lt": a.kritik_esik}}))),
        ("(b) tek ürün stoğu", lambda: db.stok.find_one({"_id": rnd.randint(1, 500)})),
        ("(c) mağaza cirosu, 20 sıralı", lambda: list(db.magaza_satis.find({}, {"magaza.sehir": 1, "net_ciro": 1, "brut_ciro": 1, "iade_orani": 1}).sort("net_ciro", -1))),
        ("(c') tek mağaza", lambda: db.magaza_satis.find_one({"_id": rnd.randint(1, 20)})),
        ("(d) en çok satan 10", lambda: list(db.urun_satis.find({}, {"toplam_adet": 1, "ciro": 1, "kategori": 1}).sort("toplam_adet", -1).limit(10))),
        ("(e1) stok + kategori, gömülü", lambda: db.stok.find_one({"_id": rnd.randint(1, 500)}, {"guncel_stok": 1, "urun": 1})),
        ("(e2) stok + kategori, $lookup", lambda: list(db.stok.aggregate(boru(rnd.randint(1, 500))))),
    ]
    for _, f in sorgular:          # ısınma
        for _ in range(20):
            f()
    yaz(f"== MONGO YÜK ALTINDA · {a.etiket} · başlangıç {simdi()} · süre {a.sure} sn ==")
    oc0 = istemci.admin.command("serverStatus")["opcounters"]
    yd = istemci[a.yazilan_db]
    belge0 = {c: yd[c].count_documents({}) for c in sorted(yd.list_collection_names())}
    sureler = {ad: [] for ad, _ in sorgular}
    bitis = time.monotonic() + a.sure
    while time.monotonic() < bitis:
        for ad, f in sorgular:
            t0 = time.perf_counter()
            f()
            sureler[ad].append((time.perf_counter() - t0) * 1000)
    oc1 = istemci.admin.command("serverStatus")["opcounters"]
    belge1 = {c: yd[c].count_documents({}) for c in sorted(yd.list_collection_names())}
    yaz(f"bitiş {simdi()}")
    yaz(f"pencerede MongoDB sayaçları (sunucu geneli): insert +{oc1['insert'] - oc0['insert']:,} · "
        f"update +{oc1['update'] - oc0['update']:,} · query +{oc1['query'] - oc0['query']:,}")
    yaz(f"akışın yazdığı veritabanı {a.yazilan_db}: " + ", ".join(f"{c} {belge0.get(c, 0)}→{belge1[c]}" for c in belge1))
    yaz(f"{'sorgu':<32} {'n':>6} {'p50':>7} {'p95':>7} {'p99':>7} {'en büyük':>9}  (ms)")
    en_buyuk_p99 = 0
    for ad, s in sureler.items():
        p99 = yuzdelik(s, 99)
        en_buyuk_p99 = max(en_buyuk_p99, p99)
        yaz(f"{ad:<32} {len(s):>6} {yuzdelik(s, 50):>7.3f} {yuzdelik(s, 95):>7.3f} {p99:>7.3f} {max(s):>9.3f}")
    yaz(f"en büyük p99 {en_buyuk_p99:.3f} ms → p99 ≤ {SINIR_MS} ms {'✅ sınır içinde' if en_buyuk_p99 <= SINIR_MS else '❌ aşıldı'}")

else:
    from confluent_kafka import Producer
    from elasticsearch import Elasticsearch
    es = Elasticsearch(ES_ADRES, request_timeout=30)
    p = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True})

    def isaret_sayisi():
        r = es.search(index="satis_magaza_saatlik", size=0,
                      query={"bool": {"filter": [{"term": {"magaza_id": 21}}, {"term": {"kaynak": "akis"}}]}},
                      aggs={"t": {"sum": {"field": "olay_sayisi"}}})
        return int(r["aggregations"]["t"]["value"] or 0)

    yaz(f"== UÇTAN UCA: olay → ES'te aranabilir · başlangıç {simdi()} · konu {a.konu} · {a.adet} işaret ==")
    gecikmeler = []
    rnd = random.Random(7)
    for i in range(1, a.adet + 1):
        once = isaret_sayisi()
        an = datetime.now(timezone.utc)
        o = {"olay_zamani": an.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
             "siparis_id": f"ISARET{an.strftime('%H%M%S')}{i}", "magaza_id": 21, "urun_id": 1,
             "adet": 1, "birim_fiyat": 1.0, "tur": "satis"}
        p.produce(a.konu, key=b"1", value=json.dumps(o).encode("utf-8"))
        p.flush(10)
        t0 = time.monotonic()
        gecen = None
        while time.monotonic() - t0 < a.zaman_asimi:
            time.sleep(0.5)
            if isaret_sayisi() > once:
                gecen = time.monotonic() - t0
                break
        if gecen is None:
            yaz(f"işaret {i}: {a.zaman_asimi} sn içinde ES'te görünmedi ❌")
        else:
            gecikmeler.append(gecen)
            yaz(f"işaret {i}: gönderim {o['olay_zamani']} → ES'te {gecen:.1f} sn sonra göründü")
        time.sleep(rnd.uniform(3, 25))      # işaretler tetik ve eşitleme turlarının farklı anlarına düşsün
    if gecikmeler:
        yaz(f"olay → ES: en küçük {min(gecikmeler):.1f} sn · ortalama {sum(gecikmeler)/len(gecikmeler):.1f} sn · "
            f"en büyük {max(gecikmeler):.1f} sn ({len(gecikmeler)}/{a.adet} işaret)")
        yaz(f"Kibana panosu 30 sn'de bir yenilenir (pano ayarı): panoda görünme en kötü ≈ {max(gecikmeler):.1f} + 30 sn")

with open(CIKTI, "a", encoding="utf-8") as f:
    f.write("\n".join(satirlar) + "\n\n")
