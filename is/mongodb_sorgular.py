# -*- coding: utf-8 -*-
"""MONGODB SERVİS SORGULARI — sonuçlar, sorgu planı ve yanıt süreleri (Z6).

Ne yapar?
  Erişim desenindeki sorguları (docs/mongodb_modeli.md §1) çalıştırır:
    (a) kritik stok eşiğinin altındaki ürünler        stok.find({guncel_stok < eşik}) — indeksli
    (b) tek ürünün güncel stoğu                       stok.find_one({_id: urun_id})
    (c) mağaza bazlı ciro (tüm mağazalar, sıralı) + tek mağaza
    (d) en çok satan 10 ürün                          urun_satis.find().sort(toplam_adet -1).limit(10)
    (e) gömme ile referans karşılaştırması: ürün özeti stok belgesinde gömülü mü, yoksa $lookup ile mi?
  Her sorgu için: gerçek sonuç, explain() kazanan plan (IXSCAN / COLLSCAN / IDHACK / LOOKUP) ve
  20 ısınma + N (varsayılan 1000) tekrarda gecikme yüzdelikleri (p50, p95, p99, en büyük; ms).
  Gecikme araclar kapsayıcısından ölçülür (istemci → MongoDB, aynı bilgisayar). Sonuçlar
  kanit/olcumler.csv dosyasına eklenir.

Çalıştırma:
  docker compose exec araclar python is/mongodb_sorgular.py
  docker compose exec araclar python is/mongodb_sorgular.py --tekrar 1000 --kritik-esik 20
"""
import argparse
import csv
import os
import random
import statistics
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from ortak import MONGO_ADRES

from pymongo import MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=1000)
ap.add_argument("--isinma", type=int, default=20)
ap.add_argument("--kritik-esik", type=int, default=20)
a = ap.parse_args()

db = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=5000)["bsm461"]
OLCUMLER = "/kit/kanit/olcumler.csv"
KAYNAK = "kanit/mongodb_sorgular.txt"
BUGUN = datetime.now(timezone.utc).strftime("%Y-%m-%d")
SINIR_MS = 200            # senaryo kartı: servis sorgusu p99 ≤ 200 ms
olcumler = []
rnd = random.Random(42)


def yuzdelik(s, p):
    s = sorted(s)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


def planlar(p):
    """explain() çıktısındaki kazanan planın aşama adlarını (iç içe) toplar."""
    adlar = []
    if isinstance(p, dict):
        if "stage" in p:
            adlar.append(p["stage"])
        for v in p.values():
            adlar += planlar(v)
    elif isinstance(p, list):
        for v in p:
            adlar += planlar(v)
    return adlar


def olc(ad, calistir, aciklama):
    """Sorguyu ısıtır, N kez çalıştırır, yüzdelikleri yazdırır ve kaydeder."""
    for _ in range(a.isinma):
        calistir()
    sureler = []
    for _ in range(a.tekrar):
        t0 = time.perf_counter()
        calistir()
        sureler.append((time.perf_counter() - t0) * 1000)
    p50, p95, p99, mx = (yuzdelik(sureler, 50), yuzdelik(sureler, 95), yuzdelik(sureler, 99), max(sureler))
    durum = "✅ sınır içinde" if p99 <= SINIR_MS else "❌ sınır aşıldı"
    print(f"  süre ({a.tekrar} tekrar, ms): p50 {p50:.3f} · p95 {p95:.3f} · p99 {p99:.3f} · en büyük {mx:.3f} "
          f"· ortalama {statistics.mean(sureler):.3f}  → p99 ≤ {SINIR_MS} ms {durum}")
    for ne, v in [("p50", p50), ("p95", p95), ("p99", p99), ("en büyük", mx)]:
        olcumler.append([BUGUN, f"MongoDB {ad}", f"yanıt süresi {ne}", f"{v:.3f}", "ms", a.tekrar,
                         aciklama, KAYNAK, "araclar kapsayıcısından, aynı bilgisayar"])
    return p50, p95, p99, mx


ozet = []
print(f"MongoDB {MONGO_ADRES} · veritabanı bsm461 · sürüm {db.client.server_info()['version']}")
print("koleksiyonlar: " + ", ".join(f"{c} {db[c].count_documents({})}" for c in sorted(db.list_collection_names())))

# ── (a) Kritik stok
print(f"\n(a) Kritik stok: stok.find({{guncel_stok: {{$lt: {a.kritik_esik}}}}}).sort(guncel_stok)")
filtre = {"guncel_stok": {"$lt": a.kritik_esik}}
sonuc = list(db.stok.find(filtre, {"guncel_stok": 1, "urun": 1}).sort("guncel_stok", 1))
print(f"  sonuç: {len(sonuc)} ürün kritik eşiğin altında")
for d in sonuc[:10]:
    print(f"    {d}")
en_dusuk = list(db.stok.find({}, {"guncel_stok": 1, "baslangic_stok": 1}).sort("guncel_stok", 1).limit(5))
print("  güncel stoku en düşük 5 ürün: " + ", ".join(f"ürün {d['_id']} = {d['guncel_stok']}" for d in en_dusuk))
plan = planlar(db.stok.find(filtre).sort("guncel_stok", 1).explain()["queryPlanner"]["winningPlan"])
print(f"  plan: {' → '.join(reversed(plan))}")
r = olc("(a) kritik stok", lambda: list(db.stok.find(filtre, {"guncel_stok": 1, "urun": 1}).sort("guncel_stok", 1)),
        f"stok 500 belge, eşik {a.kritik_esik}")
ozet.append(("(a) kritik stok (indeksli)", " → ".join(reversed(plan)), len(sonuc), *r))

# Aynı sorgu DÖNEM BAŞI için (baslangic_stok alanında; indeks yok → tam tarama) — yalnızca karşılaştırma
filtre_bas = {"baslangic_stok": {"$lt": a.kritik_esik}}
bas = db.stok.count_documents(filtre_bas)
bas_60 = db.stok.count_documents({"baslangic_stok": {"$lt": 60}})
plan_bas = planlar(db.stok.find(filtre_bas).explain()["queryPlanner"]["winningPlan"])
print(f"  [dönem başı, yalnız karşılaştırma] baslangic_stok < {a.kritik_esik}: {bas} ürün · "
      f"baslangic_stok < 60: {bas_60} ürün · plan: {' → '.join(reversed(plan_bas))}")
r = olc("(a') kritik stok, dönem başı (indekssiz)", lambda: list(db.stok.find(filtre_bas)), "stok 500 belge, indekssiz alan")
ozet.append(("(a') aynı sorgu indekssiz alanda", " → ".join(reversed(plan_bas)), bas, *r))

# ── (b) Tek ürünün güncel stoğu
print("\n(b) Tek ürün stoğu: stok.find_one({_id: urun_id})  (her tekrarda rastgele ürün)")
print(f"  örnek: {db.stok.find_one({'_id': 1})}")
plan = planlar(db.stok.find({"_id": 1}).explain()["queryPlanner"]["winningPlan"])
print(f"  plan: {' → '.join(reversed(plan))}")
r = olc("(b) tek ürün stoğu", lambda: db.stok.find_one({"_id": rnd.randint(1, 500)}), "stok 500 belge, _id ile")
ozet.append(("(b) tek ürün stoğu", " → ".join(reversed(plan)), 1, *r))

# ── (c) Mağaza bazlı ciro
print("\n(c) Mağaza cirosu: magaza_satis.find().sort(net_ciro -1)")
sonuc = list(db.magaza_satis.find({}, {"magaza.sehir": 1, "net_ciro": 1, "brut_ciro": 1, "iade_orani": 1}).sort("net_ciro", -1))
for d in sonuc[:5]:
    print(f"    mağaza {d['_id']:>2} {d['magaza']['sehir']:<10} net {d['net_ciro']:>16,.2f} · brüt {d['brut_ciro']:>16,.2f} · iade %{100*d['iade_orani']:.2f}")
print(f"    … toplam {len(sonuc)} mağaza")
plan = planlar(db.magaza_satis.find().sort("net_ciro", -1).explain()["queryPlanner"]["winningPlan"])
print(f"  plan: {' → '.join(reversed(plan))}")
r = olc("(c) mağaza cirosu, 20 mağaza sıralı",
        lambda: list(db.magaza_satis.find({}, {"magaza.sehir": 1, "net_ciro": 1, "brut_ciro": 1, "iade_orani": 1}).sort("net_ciro", -1)),
        "magaza_satis 20 belge")
ozet.append(("(c) mağaza cirosu (20, sıralı)", " → ".join(reversed(plan)), len(sonuc), *r))
plan = planlar(db.magaza_satis.find({"_id": 13}).explain()["queryPlanner"]["winningPlan"])
r = olc("(c') tek mağaza cirosu", lambda: db.magaza_satis.find_one({"_id": rnd.randint(1, 20)}), "magaza_satis 20 belge, _id ile")
ozet.append(("(c') tek mağaza", " → ".join(reversed(plan)), 1, *r))

# ── (d) En çok satan 10 ürün
print("\n(d) En çok satan 10 ürün: urun_satis.find().sort(toplam_adet -1).limit(10)")
sonuc = list(db.urun_satis.find({}, {"toplam_adet": 1, "ciro": 1, "kategori": 1}).sort("toplam_adet", -1).limit(10))
for d in sonuc:
    print(f"    ürün {d['_id']:>3} {d['kategori']:<11} {d['toplam_adet']:>9,} adet · ciro {d['ciro']:>16,.2f}")
plan = planlar(db.urun_satis.find().sort("toplam_adet", -1).limit(10).explain()["queryPlanner"]["winningPlan"])
print(f"  plan: {' → '.join(reversed(plan))}")
r = olc("(d) en çok satan 10 ürün",
        lambda: list(db.urun_satis.find({}, {"toplam_adet": 1, "ciro": 1, "kategori": 1}).sort("toplam_adet", -1).limit(10)),
        "urun_satis 500 belge")
ozet.append(("(d) en çok satan 10", " → ".join(reversed(plan)), len(sonuc), *r))

# ── (e) Gömme ve referans: ürün kategorisini stokla birlikte okumak
print("\n(e) Gömme ile referans: tek ürünün stoğu + kategorisi")
print("  gömülü : stok.find_one({_id}) → urun.kategori aynı belgede")
r = olc("(e1) stok + kategori, gömülü", lambda: db.stok.find_one({"_id": rnd.randint(1, 500)}, {"guncel_stok": 1, "urun": 1}),
        "stok 500 belge")
ozet.append(("(e1) gömülü özet", "IDHACK", 1, *r))
boru = lambda u: [{"$match": {"_id": u}}, {"$project": {"guncel_stok": 1}},
                  {"$lookup": {"from": "urunler", "localField": "_id", "foreignField": "_id", "as": "urun"}}]
print(f"  referans: stok.aggregate($match → $lookup urunler) → örnek {list(db.stok.aggregate(boru(1)))}")
r = olc("(e2) stok + kategori, $lookup", lambda: list(db.stok.aggregate(boru(rnd.randint(1, 500)))),
        "stok 500 + urunler 500 belge")
ozet.append(("(e2) referans + $lookup", "$match → $lookup", 1, *r))

# ── Özet tablo
print(f"\nÖZET (ms, {a.tekrar} tekrar, sınır p99 ≤ {SINIR_MS} ms):")
print(f"  {'sorgu':<34} {'plan':<26} {'sonuç':>5} {'p50':>7} {'p95':>7} {'p99':>7} {'en büyük':>9}")
for ad, plan, n, p50, p95, p99, mx in ozet:
    print(f"  {ad:<34} {plan[:26]:<26} {n:>5} {p50:>7.3f} {p95:>7.3f} {p99:>7.3f} {mx:>9.3f}")

yeni = not os.path.exists(OLCUMLER)
with open(OLCUMLER, "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if yeni:
        w.writerow(["tarih", "bilesen", "ne_olculdu", "deger", "birim", "kac_kez", "veri_boyutu", "kaynak_dosya", "not"])
    w.writerows(olcumler)
print(f"✓ {len(olcumler)} ölçüm kanit/olcumler.csv dosyasına eklendi")
