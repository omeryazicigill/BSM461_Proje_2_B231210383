# -*- coding: utf-8 -*-
"""KİRLİ VE TEKRARLANAN KAYIT SAYIMI — s3://ham/satis/ altındaki bütün ham JSONL satırları.

Ne yapar?
  • Tekrar: birebir aynı JSON satırı kaç kez geçiyor? Üreticinin "içinde N tekrar" sayısıyla karşılaştırır.
  • siparis_id tekrarı: aynı siparis_id kaç satırda geçiyor? (sayaç her çalıştırmada sıfırlandığı için
    yalnızca bu üretimin içinde anlamlı)
  • Kirli kayıt: her alan için "anahtar hiç yok" ile "anahtar var ama değer null" AYRI sayılır.
    (Spark/DuckDB okurken ikisi de null olur; ayrımı ancak ham satıra bakarak görürüz.)
  • Kirli satırların kaçı aynı zamanda tekrar?

Çalıştırma (araclar kapsayıcısında):
  docker compose exec araclar python analiz/kirli_sayim.py
"""
import csv
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from ortak import s3

ALANLAR = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]
OLCUMLER = "/kit/kanit/olcumler.csv"
KAYNAK = "kanit/kirli_tekrar_sayim.txt"
BUGUN = datetime.now(timezone.utc).strftime("%Y-%m-%d")

istemci = s3()
anahtarlar = sorted(o["Key"] for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket="ham", Prefix="satis/")
                    for o in sayfa.get("Contents", []))

satir_say = Counter()       # birebir aynı satır → kaç kez
siparis_say = Counter()     # siparis_id → kaç satır
eksik = Counter()
bos = Counter()
kirli_satir = 0
kirli_ornek = {}
toplam = 0
for k in anahtarlar:
    govde = istemci.get_object(Bucket="ham", Key=k)["Body"].read().decode("utf-8")
    for s in govde.splitlines():
        if not s.strip():
            continue
        toplam += 1
        satir_say[s] += 1
        o = json.loads(s)
        if o.get("siparis_id") is not None:
            siparis_say[o["siparis_id"]] += 1
        sorun = False
        for a in ALANLAR:
            if a not in o:
                eksik[a] += 1
                sorun = True
                kirli_ornek.setdefault(("eksik", a), s)
            elif o[a] is None:
                bos[a] += 1
                sorun = True
                kirli_ornek.setdefault(("null", a), s)
        kirli_satir += sorun

tekrar_olay = sum(1 for n in satir_say.values() if n > 1)
fazla_satir = sum(n - 1 for n in satir_say.values() if n > 1)
en_cok = max(satir_say.values())
sid_tekrar = sum(1 for n in siparis_say.values() if n > 1)
kirli_tekrar = sum(1 for s, n in satir_say.items() if n > 1 and any(
    a not in json.loads(s) or json.loads(s)[a] is None for a in ALANLAR))

print(f"Ham satır: {toplam:,} ({len(anahtarlar)} dosya)")
print(f"Farklı satır: {len(satir_say):,}")
print("\n── Tekrarlar")
print(f"  birden çok kez geçen satır (olay): {tekrar_olay:,}")
print(f"  fazladan satır (atılması gereken): {fazla_satir:,}")
print(f"  bir satırın en çok geçme sayısı: {en_cok}")
print(f"  tekrar oranı: %{100 * fazla_satir / toplam:.3f}")
print(f"  aynı siparis_id'li birden çok satır: {sid_tekrar:,} siparis_id")
print(f"  kirli olup aynı zamanda tekrar eden olay: {kirli_tekrar}")
print("\n── Kirli kayıtlar")
print(f"  en az bir alanı eksik ya da null olan satır: {kirli_satir:,} (%{100 * kirli_satir / toplam:.3f})")
print(f"  {'alan':<12} {'eksik':>7} {'null':>7} {'toplam':>7}")
for a in ALANLAR:
    print(f"  {a:<12} {eksik[a]:>7,} {bos[a]:>7,} {eksik[a] + bos[a]:>7,}")
print(f"  {'TOPLAM':<12} {sum(eksik.values()):>7,} {sum(bos.values()):>7,} {sum(eksik.values()) + sum(bos.values()):>7,}")
print("\n── Örnekler (her türden ilki)")
for (tur, a), s in sorted(kirli_ornek.items()):
    print(f"  [{tur}: {a}] {s}")
ornek_tekrar = next(s for s, n in satir_say.items() if n > 1)
print(f"  [tekrar ×{satir_say[ornek_tekrar]}] {ornek_tekrar}")

yeni = not os.path.exists(OLCUMLER)
with open(OLCUMLER, "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if yeni:
        w.writerow(["tarih", "bilesen", "ne_olculdu", "deger", "birim", "kac_kez", "veri_boyutu", "kaynak_dosya", "not"])
    v = f"{toplam} satır"
    w.writerow([BUGUN, "ham JSONL (S3)", "birebir tekrar eden olay", tekrar_olay, "adet", 1, v, KAYNAK, ""])
    w.writerow([BUGUN, "ham JSONL (S3)", "fazladan (tekrar) satır", fazla_satir, "adet", 1, v, KAYNAK, "üretici: içinde 5.877 tekrar"])
    w.writerow([BUGUN, "ham JSONL (S3)", "tekrar oranı", f"{100 * fazla_satir / toplam:.3f}", "%", 1, v, KAYNAK, ""])
    w.writerow([BUGUN, "ham JSONL (S3)", "kirli satır (en az bir alan eksik/null)", kirli_satir, "adet", 1, v, KAYNAK, ""])
    w.writerow([BUGUN, "ham JSONL (S3)", "kirli satır oranı", f"{100 * kirli_satir / toplam:.3f}", "%", 1, v, KAYNAK, ""])
    w.writerow([BUGUN, "ham JSONL (S3)", "eksik alan (anahtar yok) toplamı", sum(eksik.values()), "adet", 1, v, KAYNAK, ""])
    w.writerow([BUGUN, "ham JSONL (S3)", "null değer toplamı", sum(bos.values()), "adet", 1, v, KAYNAK, ""])
print("\n✓ kanit/olcumler.csv dosyasına eklendi")
