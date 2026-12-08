# -*- coding: utf-8 -*-
"""İKİ TOPLU ANALİZ GRAFİĞİ — analiz/cikti/*.csv dosyalarından (is/toplu_is.py çıktıları).

  Grafik 1 (Toplu-1): En çok satan 10 ürün — satılan adet, kategoriye göre renkli yatay çubuk
  Grafik 2 (Toplu-2): Mağaza başına iade oranı — 20 mağaza, genel ortalama çizgisiyle

Her grafiğin bulgusu sayılardan hesaplanıp ekrana ve analiz/cikti/bulgular.txt dosyasına yazılır.

ÖNEMLİ: araclar kapsayıcısında matplotlib YOK. Bu betik bilgisayarın kendi Python'unda çalışır
(gereksinim: pandas + matplotlib; bu Mac'te Anaconda'da kurulu):
  python analiz/grafikler.py          (proje klasöründen)
"""
import os

import matplotlib
matplotlib.use("Agg")                     # pencere açmadan dosyaya çiz
import matplotlib.pyplot as plt
import pandas as pd

KLASOR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cikti")
bulgular = []

# ── Grafik 1: en çok satan 10 ürün
a1 = pd.read_csv(os.path.join(KLASOR, "a1_en_cok_satan_10_urun.csv"))
a3 = pd.read_csv(os.path.join(KLASOR, "a3_magaza_ciro.csv"))
toplam_satilan = a3["satilan_adet"].sum()          # mağazası bilinen satışlar (A3'ten)
a1 = a1.sort_values("satilan_adet")
kategoriler = sorted(a1["kategori"].unique())
renkler = dict(zip(kategoriler, plt.cm.tab10.colors))
fig, ax = plt.subplots(figsize=(9, 5.5))
ax.barh([f"ürün {u}" for u in a1["urun_id"]], a1["satilan_adet"],
        color=[renkler[k] for k in a1["kategori"]])
for y, (adet, kat) in enumerate(zip(a1["satilan_adet"], a1["kategori"])):
    ax.text(adet, y, f" {adet:,} ({kat})".replace(",", "."), va="center", fontsize=8)
ax.set_xlabel("Satılan adet (14 gün, tur = satis)")
ax.set_title("Toplu-1 · En çok satan 10 ürün (grup B231210383)")
ax.set_xlim(0, a1["satilan_adet"].max() * 1.3)
ax.legend(handles=[plt.Rectangle((0, 0), 1, 1, color=renkler[k]) for k in kategoriler], labels=kategoriler,
          loc="lower right", fontsize=8, title="kategori")
fig.tight_layout()
fig.savefig(os.path.join(KLASOR, "grafik_1_en_cok_satan.png"), dpi=150)
u1 = a1.iloc[-1]
ilk10 = a1["satilan_adet"].sum()
bulgular.append(
    f"Grafik 1: En çok satan ürün {int(u1.urun_id)} ({u1.kategori}) {int(u1.satilan_adet):,} adetle ikinci üründen "
    f"{u1.satilan_adet / a1.iloc[-2].satilan_adet:.2f} kat fazla satıyor; ilk 10 ürün mağazası bilinen tüm satış "
    f"adedinin %{100 * ilk10 / toplam_satilan:.1f}'ini oluşturuyor (çarpık talep).".replace(",", "."))

# ── Grafik 2: mağaza başına iade oranı
a4 = pd.read_csv(os.path.join(KLASOR, "a4_magaza_iade_orani.csv")).sort_values("magaza_id")
genel = a4["iade_adet"].sum() / a4["satilan_adet"].sum()
fig, ax = plt.subplots(figsize=(10, 5))
ax.bar(a4["magaza_id"].astype(str), 100 * a4["iade_orani"], color="#4C72B0")
ax.axhline(100 * genel, color="#C44E52", linestyle="--", label=f"genel ortalama %{100 * genel:.2f}")
# Eksen 0'dan başlar: kesik eksen 0,25 puanlık farkı olduğundan büyük gösterirdi (yanıltıcı grafik)
ax.set_ylim(0, 100 * a4["iade_orani"].max() * 1.25)
for x, oran in zip(a4["magaza_id"].astype(str), a4["iade_orani"]):
    ax.text(x, 100 * oran, f"{100 * oran:.2f}", ha="center", va="bottom", fontsize=7)
ax.set_xlabel("Mağaza (magaza_id)")
ax.set_ylabel("İade oranı (%) = iade adet / satılan adet")
ax.set_title("Toplu-2 · Mağaza başına iade oranı (grup B231210383)")
ax.legend()
fig.tight_layout()
fig.savefig(os.path.join(KLASOR, "grafik_2_iade_orani.png"), dpi=150)
en_yuksek = a4.loc[a4["iade_orani"].idxmax()]
en_dusuk = a4.loc[a4["iade_orani"].idxmin()]
bulgular.append(
    f"Grafik 2: Mağaza iade oranları %{100 * en_dusuk.iade_orani:.2f} (mağaza {int(en_dusuk.magaza_id)}) ile "
    f"%{100 * en_yuksek.iade_orani:.2f} (mağaza {int(en_yuksek.magaza_id)}) arasında, genel ortalama "
    f"%{100 * genel:.2f}; fark {100 * (en_yuksek.iade_orani - en_dusuk.iade_orani):.2f} puan. Üretici kodunda iade "
    f"olasılığı mağazaya bağlı olmadığı için (uretici.py satır 180) bu farklar rastlantısal kabul edilmelidir.")

with open(os.path.join(KLASOR, "bulgular.txt"), "w", encoding="utf-8") as f:
    f.write("\n".join(bulgular) + "\n")
for b in bulgular:
    print(b)
print("✓ analiz/cikti/grafik_1_en_cok_satan.png · grafik_2_iade_orani.png · bulgular.txt")
