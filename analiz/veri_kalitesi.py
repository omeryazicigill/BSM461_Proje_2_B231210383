# -*- coding: utf-8 -*-
"""Z10 · VERİ KALİTESİ SAYIMI — ham toplu veri (s3://ham/satis/, 3 milyon satır) + Kafka 'satislar' konusu.

Ne sayar?
  1) Eksik kayıt : alan anahtarı satırda HİÇ YOK          (uretici.py satır 263: o.pop(alan))
  2) Boş alan    : anahtar var ama değeri null            (uretici.py satır 265: o[alan] = None)
     Üretici her kirli satırda yalnızca BİR alanı bozar ve olay_zamani'na hiç dokunmaz (satır 261).
  3) Tekrar      : birebir aynı JSON satırı (aynı baytlar) birden çok kez (uretici.py satır 347 toplu, 296 akış)
  4) Diğer kusurlar (ucuz kontroller): geçersiz tur, adet ≤ 0, kimlik aralık dışı, aynı ürüne farklı fiyat,
     dönem dışı zaman, "aynı içerik farklı siparis_id" (meşru tekrar riski)
  5) Akıbet: toplu_is.py'nin kuralı (satır 100–110) adım adım uygulanır → kaç satır silindi / düzeltildi /
     karantinaya ayrıldı / olduğu gibi tutuldu. Sonra gerçek tablolar (islenmis/satis, satis_karantina)
     DuckDB ile sayılıp karşılaştırılır.

Çıktılar:
  kanit/veri_kalitesi_sayim.txt         okunur rapor
  analiz/cikti/z10_kusur_sayilari.csv   grafik için (kaynak, kusur, alan, sayi)

Çalıştırma (araclar kapsayıcısında; ~1–2 dk, ~1 GB bellek):
  docker compose exec araclar python analiz/veri_kalitesi.py
"""
import csv, hashlib, json, sys, time
from collections import Counter, defaultdict
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from ortak import S3_ANAHTAR, S3_GIZLI, s3          # kitin ayarları (düzenlenmedi)

ALANLAR = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]
GECERLI_TUR = {"satis", "iade", "stok_girisi"}          # uretici.py satır 180
ZORUNLU = ["olay_zamani", "urun_id", "tur", "adet"]     # toplu_is.py satır 101–102 ile aynı kural
RAPOR = "/kit/kanit/veri_kalitesi_sayim.txt"
CSV = "/kit/analiz/cikti/z10_kusur_sayilari.csv"

satirlar = []                     # rapora yazılacak satırlar
csv_satir = []                    # (kaynak, kusur, alan, sayi)


def yaz(s=""):
    print(s, flush=True)
    satirlar.append(s)


def ozet(baytlar):
    """Satırın kimliği: SHA-1 özeti (3 milyon metni bellekte tutmamak için 20 bayt)."""
    return hashlib.sha1(baytlar).digest()


def incele(kaynak, satir_listesi):
    """Bir satır kaynağını (bayt dizisi üreteci) sayar. Toplu ve akış için aynı fonksiyon kullanılır."""
    t0 = time.time()
    toplam = 0
    kopya = Counter()             # satır özeti → kaç kez
    eksik, bos = Counter(), Counter()
    kirli = 0
    gorulen = set()               # tekrar ayıklama: ilk görülen kalır (dropDuplicates gibi)
    akibet = Counter()
    karantina_neden = Counter()
    diger = Counter()
    fiyatlar = defaultdict(set)   # urun_id → farklı birim_fiyat değerleri
    icerik_sid = defaultdict(set) # siparis_id dışındaki içerik → farklı siparis_id'ler
    sid_icerik = defaultdict(set) # siparis_id → farklı içerikler
    for ham in satir_listesi:
        if not ham.strip():
            continue
        toplam += 1
        k = ozet(ham)
        kopya[k] += 1
        o = json.loads(ham)
        sorunlu = False
        fazla_alan = set(o) - set(ALANLAR)               # beklenmeyen alan (ör. müşteri bilgisi) var mı?
        if fazla_alan:
            diger["beklenmeyen alan içeren satır"] += 1
        else:
            diger["beklenmeyen alan içeren satır"] += 0
        for a in ALANLAR:
            if a not in o:
                eksik[a] += 1; sorunlu = True
            elif o[a] is None:
                bos[a] += 1; sorunlu = True
        kirli += sorunlu
        # ---- akıbet: toplu_is.py'deki sırayla ----
        if k in gorulen:
            akibet["silindi: birebir tekrar (dropDuplicates)"] += 1
            continue
        gorulen.add(k)
        g = {a: o.get(a) for a in ALANLAR}            # eksik ya da null → None (Spark da böyle okur)
        neden = next((f"{a} boş" for a in ZORUNLU if g[a] is None), None)
        if neden is None and g["tur"] not in GECERLI_TUR:
            neden = "tur geçersiz"
        if neden:
            akibet["ayrı tutuldu: karantina"] += 1
            karantina_neden[neden] += 1
            continue
        akibet["tutuldu: temiz"] += 1
        if g["birim_fiyat"] is None:
            akibet["düzeltildi: birim_fiyat ürünün fiyatıyla dolduruldu"] += 1
        if g["magaza_id"] is None:
            akibet["tutuldu, mağaza analizlerinden hariç: magaza_id boş"] += 1
        if g["siparis_id"] is None:
            akibet["tutuldu: siparis_id boş (hiçbir analiz kullanmıyor)"] += 1
        # ---- diğer kusurlar (temiz satırlarda) ----
        if g["adet"] <= 0:
            diger["adet ≤ 0"] += 1
        if not 1 <= g["urun_id"] <= 500:
            diger["urun_id 1–500 dışında"] += 1
        if g["magaza_id"] is not None and not 1 <= g["magaza_id"] <= 20:
            diger["magaza_id 1–20 dışında"] += 1
        if g["birim_fiyat"] is not None:
            fiyatlar[g["urun_id"]].add(g["birim_fiyat"])
            if g["birim_fiyat"] <= 0:
                diger["birim_fiyat ≤ 0"] += 1
        icerik = (g["olay_zamani"], g["magaza_id"], g["urun_id"], g["adet"], g["birim_fiyat"], g["tur"])
        if g["siparis_id"] is not None:
            icerik_sid[icerik].add(g["siparis_id"])
            sid_icerik[g["siparis_id"]].add(icerik)
        diger["zaman: " + g["olay_zamani"][:10]] += 1
    if toplam == 0:
        yaz(f"=== {kaynak} ===")
        yaz("satır: 0 · kayıt bulunamadı, veri kalitesi hesabı atlandı.")
        return akibet

    fazla = sum(n - 1 for n in kopya.values() if n > 1)
    diger["aynı ürüne birden çok fiyat (ürün)"] = sum(1 for v in fiyatlar.values() if len(v) > 1)
    diger["aynı içerik, farklı siparis_id (grup)"] = sum(1 for v in icerik_sid.values() if len(v) > 1)
    diger["aynı siparis_id, farklı içerik (siparis_id)"] = sum(1 for v in sid_icerik.values() if len(v) > 1)

    yaz(f"=== {kaynak} ===  ({time.time() - t0:.0f} sn)")
    yaz(f"satır: {toplam:,} · farklı satır: {len(kopya):,}")
    yaz(f"TEKRAR: {sum(1 for n in kopya.values() if n > 1):,} olay birden çok kez · fazladan kopya {fazla:,} "
        f"(%{100 * fazla / toplam:.3f}) · en çok {max(kopya.values())} kez")
    yaz(f"KİRLİ (en az bir alan eksik ya da boş): {kirli:,} satır (%{100 * kirli / toplam:.3f})")
    yaz(f"  {'alan':<12}{'eksik kayıt':>12}{'boş alan':>10}{'toplam':>9}")
    for a in ALANLAR:
        yaz(f"  {a:<12}{eksik[a]:>12,}{bos[a]:>10,}{eksik[a] + bos[a]:>9,}")
        csv_satir.append((kaynak, "eksik kayıt", a, eksik[a]))
        csv_satir.append((kaynak, "boş alan", a, bos[a]))
    yaz(f"  {'TOPLAM':<12}{sum(eksik.values()):>12,}{sum(bos.values()):>10,}{sum(eksik.values()) + sum(bos.values()):>9,}")
    csv_satir.append((kaynak, "tekrar (fazladan kopya)", "", fazla))
    yaz("AKIBET (toplu_is.py kuralı satır satır uygulandı):")
    for ad, n in akibet.items():
        yaz(f"  {ad:<58}{n:>10,}")
    yaz("  karantina nedenleri: " + ", ".join(f"{a} {n:,}" for a, n in karantina_neden.most_common()))
    yaz(f"  kontrol: {toplam:,} = temiz {akibet['tutuldu: temiz']:,} + tekrar "
        f"{akibet['silindi: birebir tekrar (dropDuplicates)']:,} + karantina {akibet['ayrı tutuldu: karantina']:,} → "
        f"{'TUTUYOR' if toplam == akibet['tutuldu: temiz'] + akibet['silindi: birebir tekrar (dropDuplicates)'] + akibet['ayrı tutuldu: karantina'] else 'TUTMUYOR'}")
    yaz("DİĞER KONTROLLER (temiz satırlarda):")
    for ad, n in sorted(diger.items()):
        if not ad.startswith("zaman"):
            yaz(f"  {ad:<46}{n:>10,}")
    gunler = sorted((a[7:], n) for a, n in diger.items() if a.startswith("zaman"))
    if gunler:
        yaz(f"  olay_zamani günleri (UTC): {gunler[0][0]} … {gunler[-1][0]} ({len(gunler)} gün)")
    yaz()
    return akibet


# ---------------- 1) Toplu: s3://ham/satis/ ----------------
istemci = s3()
anahtarlar = sorted(o["Key"] for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket="ham", Prefix="satis/")
                    for o in sayfa.get("Contents", []))


def toplu_satirlar():
    for k in anahtarlar:
        yield from istemci.get_object(Bucket="ham", Key=k)["Body"].read().splitlines()


yaz(f"Z10 VERİ KALİTESİ SAYIMI · {datetime.now(timezone.utc).isoformat(timespec='seconds')} · analiz/veri_kalitesi.py")
yaz(f"Toplu kaynak: s3://ham/satis/ ({len(anahtarlar)} dosya)")
yaz()
akibet = incele("TOPLU s3://ham/satis", toplu_satirlar())

# ---- gerçek tablolarla karşılaştırma (DuckDB) ----
import duckdb
d = duckdb.connect()
d.execute(f"""INSTALL httpfs; LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';
    SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}'; SET s3_region='us-east-1';""")
temiz = d.execute("SELECT count(*), count(*) FILTER (WHERE magaza_id IS NULL) FROM "
                  "read_parquet('s3://islenmis/satis/tarih=*/*.parquet', hive_partitioning=true)").fetchone()
kar = d.execute("SELECT count(*) FROM read_parquet('s3://islenmis/satis_karantina/*.parquet')").fetchone()[0]
yaz("GERÇEK TABLOLAR (Spark toplu_is.py çıktısı, DuckDB ile sayıldı):")
yaz(f"  s3://islenmis/satis            : {temiz[0]:,} satır (magaza_id boş {temiz[1]:,}) · betiğin hesabı "
    f"{akibet['tutuldu: temiz']:,} → {'AYNI' if temiz[0] == akibet['tutuldu: temiz'] else 'FARKLI'}")
yaz(f"  s3://islenmis/satis_karantina  : {kar:,} satır · betiğin hesabı {akibet['ayrı tutuldu: karantina']:,} → "
    f"{'AYNI' if kar == akibet['ayrı tutuldu: karantina'] else 'FARKLI'}")
yaz()

# ---------------- 2) Akış: Kafka 'satislar' konusunun tamamı ----------------
from confluent_kafka import Consumer, TopicPartition
c = Consumer({"bootstrap.servers": "kafka:29092", "group.id": f"z10-sayim-{time.time()}",
              "enable.auto.commit": False, "auto.offset.reset": "earliest"})
meta = c.list_topics("satislar", timeout=10).topics["satislar"].partitions
araliklar = {p: c.get_watermark_offsets(TopicPartition("satislar", p), timeout=10) for p in meta}
c.assign([TopicPartition("satislar", p, ilk) for p, (ilk, son) in araliklar.items() if ilk < son])


def kafka_satirlar():
    kalan = {p: son for p, (ilk, son) in araliklar.items() if ilk < son}
    while kalan:
        m = c.poll(5)
        if m is None or m.error():
            continue
        bolum = m.partition()
        if bolum not in kalan:
            continue
        if m.offset() < kalan[bolum]:
            yield m.value()
        if m.offset() + 1 >= kalan[bolum]:
            kalan.pop(bolum)


yaz(f"Akış kaynağı: Kafka 'satislar' ({len(meta)} bölüm, toplam {sum(son - ilk for ilk, son in araliklar.values()):,} offset, okuma anı aralıkları)")
yaz()
incele("AKIŞ Kafka satislar", kafka_satirlar())
c.close()

with open(RAPOR, "w", encoding="utf-8") as f:
    f.write("\n".join(satirlar) + "\n")
with open(CSV, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["kaynak", "kusur", "alan", "sayi"])
    w.writerows(csv_satir)
print(f"✓ {RAPOR.removeprefix('/kit/')} ve {CSV.removeprefix('/kit/')} yazıldı")
