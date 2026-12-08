# -*- coding: utf-8 -*-
"""MongoDB'deki akış koleksiyonlarının anlık görüntüsü (yeniden çalıştırma öncesi/sonrası karşılaştırma için).
Çalıştırma: docker compose exec araclar python analiz/mongo_anlik.py <db> <dosya.json> [karşılaştırılacak_eski.json]"""
import hashlib, json, sys
from pymongo import MongoClient
sys.path.insert(0, "/kit/araclar")
from ortak import MONGO_ADRES
db = MongoClient(MONGO_ADRES)[sys.argv[1]]
ALANLAR = {"stok_canli": ["guncel_stok", "net_hareket", "hareket_sayisi", "baslangic_stok"],
           "kritik_stok": ["guncel_stok", "kritik"],
           "magaza_saatlik_ciro": ["brut_ciro", "iade_tutari", "net_ciro", "olay_sayisi"]}
anlik = {}
for k, alanlar in ALANLAR.items():
    belgeler = {str(d["_id"]): {a: d.get(a) for a in alanlar} for d in db[k].find()}
    ozet = hashlib.sha256(json.dumps(belgeler, sort_keys=True).encode()).hexdigest()[:16]
    anlik[k] = {"belge": len(belgeler), "ozet": ozet, "degerler": belgeler}
    ek = ""
    if k == "stok_canli":
        ek = f" · toplam guncel_stok {sum(v['guncel_stok'] for v in belgeler.values())}"
    if k == "kritik_stok":
        ek = f" · kritik=true {sum(1 for v in belgeler.values() if v['kritik'])}"
    if k == "magaza_saatlik_ciro":
        ek = f" · toplam brut_ciro {round(sum(v['brut_ciro'] for v in belgeler.values()), 2)}"
    print(f"{sys.argv[1]}.{k}: {len(belgeler)} belge · içerik özeti {ozet}{ek}")
ornek = db["stok_canli"].find_one({"_id": 1}) or db["stok_canli"].find_one()
print("örnek stok_canli belgesi:", {a: ornek[a] for a in ornek if a not in ("son_olay_zamani",)})
json.dump(anlik, open(sys.argv[2], "w"), default=str)
if len(sys.argv) > 3:
    eski = json.load(open(sys.argv[3]))
    for k in ALANLAR:
        farkli = [i for i in set(eski[k]["degerler"]) | set(anlik[k]["degerler"])
                  if eski[k]["degerler"].get(i) != anlik[k]["degerler"].get(i)]
        print(f"KARŞILAŞTIRMA {k}: önce {eski[k]['belge']} / sonra {anlik[k]['belge']} belge · değeri farklı belge {len(farkli)}")
