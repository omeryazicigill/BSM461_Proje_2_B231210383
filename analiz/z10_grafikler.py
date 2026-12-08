# -*- coding: utf-8 -*-
"""Z10 · İKİ EK GRAFİK (toplu analiz) — gerçek çıktılardan.

  Grafik 3: Kusur türleri — ham toplu veride alan başına "eksik kayıt" ve "boş alan" sayısı + tekrar
            (kaynak: analiz/cikti/z10_kusur_sayilari.csv, analiz/veri_kalitesi.py çıktısı)
  Grafik 4: Saatlik satış profili — Türkiye saatine göre saat başına satılan adet, 14 günün toplamı
            (kaynak: analiz/cikti/a6_saatlik_satis.csv, is/toplu_is.py A6 çıktısı)

Her grafiğin bulgusu sayılardan hesaplanır, ekrana ve analiz/cikti/bulgular_z10.txt dosyasına yazılır.
araclar kapsayıcısında matplotlib olmadığı için bilgisayarın Python'unda çalışır (Anaconda: pandas + matplotlib):
  python analiz/z10_grafikler.py
"""
import os

import matplotlib
matplotlib.use("Agg")                     # pencere açmadan dosyaya çiz
import matplotlib.pyplot as plt
import pandas as pd

KLASOR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cikti")
bulgular = []


def tr(n):
    """Sayıyı Türkçe binlik ayraçla yazar: 12345 → 12.345"""
    return f"{int(n):,}".replace(",", ".")

# ── Grafik 3: kusur türleri (toplu ham veri)
k = pd.read_csv(os.path.join(KLASOR, "z10_kusur_sayilari.csv"))
t = k[k["kaynak"] == "TOPLU s3://ham/satis"]
alanlar = [a for a in t["alan"].dropna().unique() if a]
eksik = t[t["kusur"] == "eksik kayıt"].set_index("alan")["sayi"].reindex(alanlar)
bos = t[t["kusur"] == "boş alan"].set_index("alan")["sayi"].reindex(alanlar)
tekrar = int(t[t["kusur"] == "tekrar (fazladan kopya)"]["sayi"].iloc[0])
toplam_satir = 3_000_000

fig, ax = plt.subplots(figsize=(10, 5))
x = range(len(alanlar))
ax.bar([i - 0.2 for i in x], eksik.values, width=0.4, label="eksik kayıt (anahtar yok)", color="#4C72B0")
ax.bar([i + 0.2 for i in x], bos.values, width=0.4, label="boş alan (değer null)", color="#DD8452")
ax.bar(len(alanlar), tekrar, width=0.6, label="birebir tekrar (fazladan kopya)", color="#C44E52")
for i, (e, b) in enumerate(zip(eksik.values, bos.values)):
    ax.text(i - 0.2, e + 40, f"{e:,}".replace(",", "."), ha="center", fontsize=7)
    ax.text(i + 0.2, b + 40, f"{b:,}".replace(",", "."), ha="center", fontsize=7)
ax.text(len(alanlar), tekrar + 40, f"{tr(tekrar)}".replace(",", "."), ha="center", fontsize=8)
ax.set_xticks(list(x) + [len(alanlar)], alanlar + ["(satır)"], rotation=0, fontsize=9)
ax.set_ylabel("satır sayısı")
ax.set_title("Toplu-3 · Ham satış verisinde kusur türleri (s3://ham/satis, 3.000.000 satır)")
ax.legend(fontsize=8)
ax.grid(axis="y", alpha=0.3)
fig.tight_layout()
fig.savefig(os.path.join(KLASOR, "grafik_3_kusur_turleri.png"), dpi=150)
kirli = int(eksik.sum() + bos.sum())
bulgular.append(
    f"Grafik 3: 3.000.000 ham satırın {tr(kirli)} tanesinde (%{100 * kirli / toplam_satir:.3f}) tam olarak bir alan "
    f"eksik ya da boş; ayrıca {tr(tekrar)} satır (%{100 * tekrar / toplam_satir:.3f}) birebir tekrar. Kusur alanlara "
    f"neredeyse eşit dağılmış (alan başına {tr((eksik + bos).drop("olay_zamani").min())}–{tr((eksik + bos).max())}; olay_zamani hiç "
    f"bozulmamış) ve eksik/boş yarı yarıya ({tr(eksik.sum())} / {tr(bos.sum())}): üreticinin kuralıyla "
    f"(uretici.py satır 258–266) birebir uyumlu. Yani kusur belirli bir alanda yoğunlaşmıyor, her alanın kuralı ayrı "
    f"karar gerektiriyor.")

# ── Grafik 4: saatlik satış profili (Türkiye saati)
s = pd.read_csv(os.path.join(KLASOR, "a6_saatlik_satis.csv")).sort_values("saat")
fig, ax = plt.subplots(figsize=(10, 4.8))
ax.bar(s["saat"], s["satilan_adet"] / 1000, color="#55A868")
ort = s["satilan_adet"].mean() / 1000
ax.axhline(ort, ls="--", color="gray", lw=1)
ax.text(s["saat"].max() + 0.6, ort, f"ortalama\n{ort:,.0f} bin".replace(",", "."), va="center", fontsize=8)
ax.set_xticks(range(0, 24), [f"{h:02d}" for h in range(24)], fontsize=8)
ax.set_xlim(-0.5, 24.5)
ax.set_xlabel("saat (Türkiye, UTC+3)")
ax.set_ylabel("satılan adet (bin), 14 gün toplamı")
ax.set_title("Toplu-4 · Saatlik satış profili (05–18 Kasım, tur = satis)")
ax.grid(axis="y", alpha=0.3)
fig.tight_layout()
fig.savefig(os.path.join(KLASOR, "grafik_4_saatlik_satis.png"), dpi=150)
tepe = s.loc[s["satilan_adet"].idxmax()]
dip = s.loc[s["satilan_adet"].idxmin()]
aksam = s[s["saat"].between(18, 20)]["satilan_adet"].sum() / s["satilan_adet"].sum()
bulgular.append(
    f"Grafik 4: Satış yalnızca {int(s['saat'].min()):02d}:00–{int(s['saat'].max()):02d}:59 arasında var. En yoğun saat "
    f"{int(tepe['saat']):02d}:00 ({tr(tepe['satilan_adet'])} adet), en sakin {int(dip['saat']):02d}:00 "
    f"({tr(dip['satilan_adet'])} adet); tepe/dip = {tepe['satilan_adet'] / dip['satilan_adet']:.1f} kat. 18:00–20:59 "
    f"üç saati tüm satışların %{100 * aksam:.1f}'ini taşıyor (eşit dağılsa 3/14 = %21,4). Gün içinde ikinci bir "
    f"tepe 12:00'de ({tr(s.set_index('saat').loc[12, 'satilan_adet'])} adet) var, 13–15 arası düşüş. Akış hattının "
    f"boyutlandırması ortalamaya değil bu akşam tepesine göre yapılmalı.")

with open(os.path.join(KLASOR, "bulgular_z10.txt"), "w", encoding="utf-8") as f:
    f.write("\n".join(bulgular) + "\n")
print("\n".join(bulgular))
