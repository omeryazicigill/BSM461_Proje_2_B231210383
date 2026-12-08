# -*- coding: utf-8 -*-
"""Aynı üretici komutu iki kez çalışınca aynı olaylar mı çıkıyor? İki konudaki olayları siparis_id ile eşleştirir,
olay_zamani DIŞINDAKİ alanları karşılaştırır. Çalıştırma: docker compose exec araclar python analiz/uretici_tekrarlanabilirlik.py deney-wm-05 deney-yb"""
import json, sys
from confluent_kafka import Consumer, TopicPartition
sys.path.insert(0, "/kit/araclar")
from ortak import KAFKA

def oku(konu):
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": "tekrarlanabilirlik", "enable.auto.commit": False})
    olaylar = {}
    for b in c.list_topics(konu).topics[konu].partitions:
        d, y = c.get_watermark_offsets(TopicPartition(konu, b))
        c.assign([TopicPartition(konu, b, d)]); o = d
        while o < y:
            m = c.poll(5)
            if m is None: break
            if m.error(): continue
            o = m.offset() + 1
            v = json.loads(m.value())
            if v.get("siparis_id"):
                olaylar[v["siparis_id"]] = v
    c.close()
    return olaylar

a, b = oku(sys.argv[1]), oku(sys.argv[2])
ortak = sorted(set(a) & set(b))
ayni = sum(1 for s in ortak if {k: v for k, v in a[s].items() if k != "olay_zamani"} == {k: v for k, v in b[s].items() if k != "olay_zamani"})
zaman_ayni = sum(1 for s in ortak if a[s]["olay_zamani"] == b[s]["olay_zamani"])
print(f"{sys.argv[1]}: {len(a)} siparis_id · {sys.argv[2]}: {len(b)} siparis_id · ortak {len(ortak)}")
print(f"ortak siparis_id'lerde olay_zamani dışındaki alanları AYNI olan: {ayni} · olay_zamani da aynı olan: {zaman_ayni}")
s = ortak[0]
print(f"örnek {s}:\n  {json.dumps(a[s], ensure_ascii=False)}\n  {json.dumps(b[s], ensure_ascii=False)}")
