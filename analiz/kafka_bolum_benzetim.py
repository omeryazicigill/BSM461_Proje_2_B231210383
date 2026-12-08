# -*- coding: utf-8 -*-
"""Z8 · Kafka bölüm sayısı benzetimi.

Konudaki GERÇEK mesajları baştan sona okur ve şunları yazar:
  1) Bölüm başına mesaj sayısı (gerçek) ve urun_id 1'in hangi bölümde olduğu.
  2) Üreticinin bölümleyicisiyle (librdkafka varsayılanı "consistent_random": anahtarın CRC32'si mod N)
     farklı N bölüm sayıları için en dolu bölüm ÷ ortalama oranı. Önce N = gerçek bölüm sayısı için
     benzetimin gerçek sayılarla aynı çıkıp çıkmadığına bakılır (benzetim doğru mu?).
  3) Tekrar ve kirli kayıt sayısı (aynı değer baytları iki kez → tekrar).
Çalıştırma: docker compose exec araclar python analiz/kafka_bolum_benzetim.py --konu satislar
"""
import argparse, collections, hashlib, json, sys, zlib
from confluent_kafka import Consumer, TopicPartition

sys.path.insert(0, "/kit/araclar")
from ortak import KAFKA

ap = argparse.ArgumentParser()
ap.add_argument("--konu", default="satislar")
a = ap.parse_args()

c = Consumer({"bootstrap.servers": KAFKA, "group.id": "benzetim-okuyucu", "enable.auto.commit": False})
bolumler = c.list_topics(a.konu).topics[a.konu].partitions
gercek_n = len(bolumler)

bolum_sayisi = collections.Counter()      # gerçek bölüm → mesaj
anahtar_sayisi = collections.Counter()    # anahtar (urun_id metni) → mesaj
anahtar_bolum = {}                        # anahtar → gerçek bölüm
ozet_sayisi = collections.Counter()       # değer baytlarının SHA-256 özeti → kaç kez
toplam = 0
for b in bolumler:
    dusuk, yuksek = c.get_watermark_offsets(TopicPartition(a.konu, b))
    c.assign([TopicPartition(a.konu, b, dusuk)])
    okunan = dusuk
    while okunan < yuksek:
        m = c.poll(5)
        if m is None:
            break
        if m.error():
            continue
        okunan = m.offset() + 1
        anah = (m.key() or b"").decode()
        bolum_sayisi[b] += 1
        anahtar_sayisi[anah] += 1
        anahtar_bolum.setdefault(anah, set()).add(b)
        ozet_sayisi[hashlib.sha256(m.value()).hexdigest()] += 1
        toplam += 1
c.close()

print(f"konu {a.konu} · gerçek bölüm sayısı {gercek_n} · okunan mesaj {toplam}")
print("\n1) Gerçek bölüm dağılımı")
for b in sorted(bolum_sayisi):
    print(f"   bölüm {b}: {bolum_sayisi[b]:>7}  (%{100 * bolum_sayisi[b] / toplam:5.2f})")
ort = toplam / gercek_n
print(f"   en dolu ÷ ortalama = {max(bolum_sayisi.values()) / ort:.2f}")
en_cok = anahtar_sayisi.most_common(5)
print("   en sık 5 anahtar: " + ", ".join(f"urun_id {k!r}: %{100 * v / toplam:.2f} (bölüm {sorted(anahtar_bolum[k])})"
                                      for k, v in en_cok))

print("\n2) Benzetim: bölüm = crc32(anahtar) mod N  (boş anahtar rastgele bölüme gider → eşit dağıtıldı)")
def dagit(n):
    s = [0.0] * n
    for k, v in anahtar_sayisi.items():
        if k == "":
            for i in range(n):
                s[i] += v / n
        else:
            s[zlib.crc32(k.encode()) % n] += v
    return s
s = dagit(gercek_n)
uyum = all(abs(s[b] - bolum_sayisi[b]) < 1 + anahtar_sayisi.get("", 0) for b in range(gercek_n))
print(f"   N={gercek_n} benzetim: {[round(x) for x in s]}  gerçekle uyumlu mu: {'EVET' if uyum else 'HAYIR'}")
print("   N  | en dolu bölüm payı | en dolu ÷ ortalama | boş bölüm | tepe 320/sn'de en dolu bölüm (olay/sn)")
for n in [1, 2, 3, 4, 6, 8, 10, 12, 16]:
    s = dagit(n)
    pay = max(s) / toplam
    print(f"   {n:<3}| %{100 * pay:6.2f}           | {max(s) / (toplam / n):5.2f}              | {sum(1 for x in s if x == 0):<9} | {320 * pay:6.1f}")

print("\n3) Tekrar ve kirli kayıt")
tekrar = sum(v - 1 for v in ozet_sayisi.values() if v > 1)
print(f"   farklı değer (olay_id adayı): {len(ozet_sayisi)} · fazladan kopya: {tekrar} · "
      f"2'den fazla geçen değer: {sum(1 for v in ozet_sayisi.values() if v > 2)}")
print(f"   anahtarı boş (urun_id eksik) mesaj: {anahtar_sayisi.get('', 0)} · anahtarı 'None' (urun_id null): {anahtar_sayisi.get('None', 0)}")
