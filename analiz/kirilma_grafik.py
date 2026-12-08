# -*- coding: utf-8 -*-
"""Z11 · Üç kırılma deneyinin tek görselde özeti → kanit/kirilma-deneyi.png

  A) Kafka 84 sn yokken: akış mikro-yığınlarının süresi ve girdisi   (analiz/cikti/kirilma_ilerleme.jsonl)
  B) S3 86 sn yokken: salt-okur Spark işinin tur süreleri              (kanit/kirilma-deneyi-s3.txt)
  C) ~2.750 olay/sn: yığın süresi ve işleme hızı                       (kanit/kirilma-deneyi-hiz.csv)

Bilgisayarın Python'unda çalışır (Anaconda: pandas + matplotlib):  python analiz/kirilma_grafik.py
"""
import json, os, re
from datetime import datetime

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def saat(s):
    """'12:18:57' → gün içi saniye"""
    t = datetime.strptime(s, "%H:%M:%S")
    return t.hour * 3600 + t.minute * 60 + t.second


fig, eks = plt.subplots(1, 3, figsize=(16, 4.6))

# ── A) Kafka kesintisi
a = [json.loads(l) for l in open(os.path.join(KOK, "analiz/cikti/kirilma_ilerleme.jsonl"))]
a = pd.DataFrame([{"t": saat(d["timestamp"][11:19]), "sure": d["durationMs"].get("triggerExecution", 0) / 1000,
                   "girdi": d["numInputRows"]} for d in a if d["name"] == "defter"])
t0 = a["t"].min()
ax = eks[0]
ax.axvspan(saat("12:18:57") - t0, saat("12:20:22") - t0, color="#C44E52", alpha=0.15, label="Kafka yok (84 sn)")
ax.bar(a["t"] - t0, a["sure"], width=a["sure"], align="edge", color="#4C72B0", alpha=0.8, label="yığın süresi (sn)")
ax.axhline(10, ls="--", color="gray", lw=1)
ax.text(1, 11, "tetik 10 sn", fontsize=8, color="gray")
ax2 = ax.twinx()
ax2.plot(a["t"] - t0, a["girdi"], "o-", color="#DD8452", ms=3, label="yığın girdisi (satır)")
ax2.set_ylabel("yığın girdisi (satır)", color="#DD8452")
ax.set_xlabel("iş başından itibaren sn")
ax.set_ylabel("yığın süresi (sn)")
ax.set_title("A · Kafka durdu: iş çökmedi, yığın 78 sn bekledi,\nsonra 3.246 birikmiş satırı 4 sn'de işledi", fontsize=10)
ax.legend(loc="upper left", fontsize=7)

# ── B) S3 kesintisi
satirlar = open(os.path.join(KOK, "kanit/kirilma-deneyi-s3.txt"), encoding="utf-8").read()
turlar = [(int(n), float(s)) for n, s in re.findall(r"tur (\d+) BAŞARILI .*· ([\d.]+) sn", satirlar)]
ax = eks[1]
ax.bar([n for n, _ in turlar], [s for _, s in turlar], color=["#C44E52" if s > 10 else "#55A868" for _, s in turlar])
for n, s in turlar:
    ax.text(n, s + 1.5, f"{s:.1f}", ha="center", fontsize=7)
ax.set_xlabel("okuma turu (her tur 3.000.000 satır)")
ax.set_ylabel("tur süresi (sn)")
ax.set_title("B · S3 durdu (86 sn): Spark hata vermeden bekledi (tur 3: 103 sn);\nDuckDB 0,1 sn'de IOException verdi", fontsize=10)

# ── C) Olay hızı
c = pd.read_csv(os.path.join(KOK, "kanit/kirilma-deneyi-hiz.csv"))
ax = eks[2]
ax.bar(c["uretim_basindan_sn"], c["sure_ms"] / 1000, width=12, color="#4C72B0", label="yığın süresi (sn)")
ax.axhline(30, ls="--", color="gray", lw=1)
ax.text(c["uretim_basindan_sn"].min(), 31, "tetik 30 sn", fontsize=8, color="gray")
ax.set_ylim(0, 40)
ax.set_xlabel("üretim başından itibaren sn (üretim 0–131 sn)")
ax.set_ylabel("yığın süresi (sn)")
ax2 = ax.twinx()
ax2.plot(c["uretim_basindan_sn"], c["girdi_satir"], "o-", color="#DD8452", ms=3, label="yığın girdisi (satır)")
ax2.set_ylabel("yığın girdisi (satır)", color="#DD8452")
ax.set_title("C · ~2.750 olay/sn (ortalamanın 69 katı): en uzun yığın 6,8 sn,\nkırılmadı; darboğaz tek Python üretici", fontsize=10)
ax.legend(loc="upper right", fontsize=7)

fig.suptitle("Z11 kırılma deneyleri · 2026-11-20 · grup B231210383", fontsize=11)
fig.tight_layout()
fig.savefig(os.path.join(KOK, "kanit/kirilma-deneyi.png"), dpi=150)
print("✓ kanit/kirilma-deneyi.png")
