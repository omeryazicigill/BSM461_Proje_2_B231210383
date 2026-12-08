# -*- coding: utf-8 -*-
"""OLAY BOYUTU — bir satış olayının gerçek boyutunu ölçer (Z1 ölçek hesapları için).

Ne yapar?
  1) s3://ham/satis/ altındaki JSONL dosyalarında her satırın UTF-8 bayt uzunluğunu ölçer
     (satır sonu "\n" hariç). Tüm satırlar, temiz satırlar ve her "tur" için ayrı istatistik verir.
  2) Dosyaların toplam boyutunu satır sayısına böler (satır sonu dahil, diskteki gerçek boyut).
  3) Akış örneğindeki (kanit/kafka_satislar_ornek.jsonl) Kafka mesajlarının değer ve anahtar boyutlarını ölçer.
  4) Sonuçları kanit/olcumler.csv dosyasına birer satır olarak ekler.

Çalıştırma (araclar kapsayıcısında):
  docker compose exec araclar python analiz/olay_boyutu.py
"""
import csv
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from ortak import s3

ALANLAR = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]
OLCUMLER = "/kit/kanit/olcumler.csv"
AKIS = "/kit/kanit/kafka_satislar_ornek.jsonl"
BUGUN = datetime.now(timezone.utc).strftime("%Y-%m-%d")


def istatistik(boyutlar):
    """Bayt listesinden ortalama, medyan, en küçük, en büyük ve %95'lik değeri döndürür."""
    s = sorted(boyutlar)
    n = len(s)
    return {"n": n, "ort": sum(s) / n, "medyan": s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2,
            "min": s[0], "max": s[-1], "p95": s[min(n - 1, int(0.95 * n))]}


def yaz(ad, st):
    print(f"  {ad:<28} n={st['n']:>6}  ort={st['ort']:.2f}  medyan={st['medyan']}  "
          f"min={st['min']}  max={st['max']}  p95={st['p95']}  (bayt)")


# ─────────────────────────────────────── 1) S3'teki toplu örnek
istemci = s3()
anahtarlar = [o["Key"] for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket="ham", Prefix="satis/")
              for o in sayfa.get("Contents", [])]
dosya_bayt = 0
satirlar = []
for k in sorted(anahtarlar):
    govde = istemci.get_object(Bucket="ham", Key=k)["Body"].read()
    dosya_bayt += len(govde)
    satirlar += [s for s in govde.decode("utf-8").splitlines() if s.strip()]

boyut = [len(s.encode("utf-8")) for s in satirlar]
olaylar = [json.loads(s) for s in satirlar]
temiz = [b for b, o in zip(boyut, olaylar) if all(a in o and o[a] is not None for a in ALANLAR)]

print(f"Toplu örnek: {len(anahtarlar)} dosya, {len(satirlar)} satır, dosyaların toplam boyutu {dosya_bayt} bayt")
print("JSON satır boyutu (UTF-8, satır sonu hariç):")
st_tum = istatistik(boyut)
st_temiz = istatistik(temiz)
yaz("tüm satırlar", st_tum)
yaz("temiz satırlar", st_temiz)
tur_st = {}
for tur in sorted({o.get("tur") for o in olaylar if o.get("tur")}):
    tur_st[tur] = istatistik([b for b, o in zip(boyut, olaylar) if o.get("tur") == tur])
    yaz(f"tur = {tur}", tur_st[tur])
dosya_satir = dosya_bayt / len(satirlar)
print(f"Dosya boyutu ÷ satır sayısı (satır sonu dahil): {dosya_bayt} / {len(satirlar)} = {dosya_satir:.2f} bayt")

# ─────────────────────────────────────── 2) Akış örneği (Kafka)
with open(AKIS, encoding="utf-8") as f:
    mesajlar = [json.loads(s) for s in f if s.strip()]
deger = [len(json.dumps(m["deger"], ensure_ascii=False).encode("utf-8")) for m in mesajlar]
anahtar = [len((m["anahtar"] or "").encode("utf-8")) for m in mesajlar]
print(f"\nAkış örneği (Kafka 'satislar'): {len(mesajlar)} mesaj")
st_deger = istatistik(deger)
st_anahtar = istatistik(anahtar)
yaz("mesaj değeri (JSON)", st_deger)
yaz("mesaj anahtarı (urun_id)", st_anahtar)
print("Not: Kafka diskte bunlara ek olarak kayıt/yığın başlıkları tutar ve lz4 ile sıkıştırır;")
print("     50 mesajlık örnek bu ek yükü ölçmek için temsilî değildir.")

# ─────────────────────────────────────── 3) kanit/olcumler.csv
yeni = not os.path.exists(OLCUMLER)
with open(OLCUMLER, "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if yeni:
        w.writerow(["tarih", "bilesen", "ne_olculdu", "deger", "birim", "kac_kez", "veri_boyutu", "kaynak_dosya", "not"])
    kaynak = "kanit/olay_boyutu.txt"
    w.writerow([BUGUN, "ham JSONL (S3)", "olay JSON boyutu ortalama (tüm satırlar)", f"{st_tum['ort']:.2f}", "bayt",
                1, f"{len(satirlar)} satır", kaynak, "satır sonu hariç"])
    w.writerow([BUGUN, "ham JSONL (S3)", "olay JSON boyutu medyan / p95 / max", f"{st_tum['medyan']} / {st_tum['p95']} / {st_tum['max']}",
                "bayt", 1, f"{len(satirlar)} satır", kaynak, ""])
    w.writerow([BUGUN, "ham JSONL (S3)", "olay JSON boyutu ortalama (temiz satırlar)", f"{st_temiz['ort']:.2f}", "bayt",
                1, f"{len(temiz)} satır", kaynak, "eksik/null alanı olmayanlar"])
    for tur, st in tur_st.items():
        w.writerow([BUGUN, "ham JSONL (S3)", f"olay JSON boyutu ortalama (tur={tur})", f"{st['ort']:.2f}", "bayt",
                    1, f"{st['n']} satır", kaynak, ""])
    w.writerow([BUGUN, "ham JSONL (S3)", "dosya boyutu / satır (satır sonu dahil)", f"{dosya_satir:.2f}", "bayt",
                1, f"{dosya_bayt} bayt / {len(satirlar)} satır", kaynak, "Hesaplarda kullanılan değer"])
    w.writerow([BUGUN, "Kafka satislar", "mesaj değeri ortalama", f"{st_deger['ort']:.2f}", "bayt",
                1, f"{len(mesajlar)} mesaj", kaynak, "akış örneği"])
    w.writerow([BUGUN, "Kafka satislar", "mesaj anahtarı ortalama", f"{st_anahtar['ort']:.2f}", "bayt",
                1, f"{len(mesajlar)} mesaj", kaynak, "urun_id metni"])
print(f"\n✓ {OLCUMLER.replace('/kit/', '')} dosyasına eklendi")
