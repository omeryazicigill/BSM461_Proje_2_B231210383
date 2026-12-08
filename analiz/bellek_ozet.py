# -*- coding: utf-8 -*-
"""analiz/bellek_izle.sh örneklerinden tepe bellek özeti (Z9; 2026-12-08).
Kullanım: python3 analiz/bellek_ozet.py kanit/canli_demo_bellek_ham.csv [docker'a ayrılan bellek, MiB]
Yazdığı: her kapsayıcının en büyük değeri ve aynı anda alınan örneklerin toplamının en büyüğü (tepe toplam)."""
import csv
import sys
from collections import defaultdict

yol = sys.argv[1]
ayrilan = float(sys.argv[2]) if len(sys.argv) > 2 else None
an = defaultdict(dict)
for r in csv.DictReader(open(yol, encoding="utf-8")):
    if r["bellek_mib"]:
        an[r["zaman"]][r["kapsayici"]] = float(r["bellek_mib"])
tepe = defaultdict(float)
for d in an.values():
    for k, v in d.items():
        tepe[k] = max(tepe[k], v)
toplamlar = sorted(((sum(d.values()), z) for z, d in an.items()), reverse=True)
print(f"örnek sayısı {len(an)} · ilk {min(an)} · son {max(an)}")
for k, v in sorted(tepe.items(), key=lambda x: -x[1]):
    print(f"  {k:<18} tepe {v:>8.1f} MiB")
t, z = toplamlar[0]
print(f"aynı andaki toplamın tepesi: {t:,.1f} MiB = {t/1024:.2f} GiB ({z})"
      + (f" · Docker'a ayrılan {ayrilan/1024:.2f} GiB'ın %{100*t/ayrilan:.1f}'i" if ayrilan else ""))
print("aynı andaki dağılım: " + ", ".join(f"{k} {v:.0f}" for k, v in sorted(an[z].items(), key=lambda x: -x[1])))
