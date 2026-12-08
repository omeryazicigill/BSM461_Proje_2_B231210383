"""
Mimari şeklini (docs/architecture.mmd) PNG olarak çizer → kanit/mimari.png

Neden matplotlib? Bu bilgisayarda Mermaid çizicisi (mmdc) kurulu değil. Yeni bir şey kurmamak için
şekli, zaten kurulu olan matplotlib ile çiziyoruz. Kutular ve oklar architecture.mmd ile AYNIDIR;
bir şey değişirse iki dosya birlikte güncellenmeli.

Çalıştırma (bilgisayarın kendi Python'u, Anaconda):
    python analiz/mimari_sekil.py
"""
import os

import matplotlib
matplotlib.use("Agg")                      # ekran açmadan dosyaya çiz
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

KLASOR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # proje kökü
CIKTI = os.path.join(KLASOR, "kanit", "mimari.png")

# Sütunların sol kenarı (x) ve kutu genişliği
SUTUN = [0.3, 3.5, 7.2, 10.9, 14.6, 18.3]
GEN = 2.9

# Renkler: katmanlara göre (açık tonlar, yazı koyu)
RENK = {"kaynak": "#e8eef7", "kuyruk": "#fdebd3", "depo": "#e6f2e6", "isleme": "#efe6f5",
        "servis": "#fbe3e3", "sunum": "#e3f1f5"}

# Kutular: ad → (sütun, alt kenar y, yükseklik, katman, yazı)
KUTULAR = {
    "U":  (0, 4.3, 2.0, "kaynak", "Veri kaynağı\naraclar/uretici.py\nPython 3.12\nconfluent-kafka 2.6.1"),
    "K":  (1, 6.6, 1.9, "kuyruk", "Kafka 4.0.0 (KRaft)\nkonu satislar\n6 bölüm · RF 1\nanahtar urun_id"),
    "H":  (1, 3.6, 1.5, "depo",   "S3 (SeaweedFS 4.48)\nham/satis/tarih=…/\n*.jsonl"),
    "B":  (1, 0.6, 1.6, "depo",   "S3 (SeaweedFS 4.48)\nbaşlangıç stoku +\nurunler · magazalar CSV"),
    "SS": (2, 6.6, 1.9, "isleme", "Spark 3.5.3\nStructured Streaming\nakis_iskelet.py\ntetik 30 sn · W 25 dk"),
    "SB": (2, 2.4, 1.9, "isleme", "Spark 3.5.3 toplu iş\ntoplu_is.py\ntemizleme · A1–A7"),
    "C":  (3, 8.75, 1.3, "depo",   "S3 (SeaweedFS 4.48)\nislenmis/_checkpoint/\noffset + durum"),
    "D":  (3, 5.0, 2.2, "depo",   "Delta Lake 3.2.1\n(S3 tablolar/)\nsatis · stok_hareketleri\nstok_canli · ciro\nakis_karantina"),
    "P":  (3, 1.3, 1.9, "depo",   "S3 (SeaweedFS 4.48)\nislenmis/satis · Parquet zstd\ntarih'e bölümlü\n+ satis_karantina"),
    "M":  (4, 6.6, 1.9, "servis", "MongoDB 7.0.48\nstok · stok_canli\nkritik_stok\nmagaza_saatlik_ciro"),
    "X":  (4, 2.9, 1.9, "servis", "es_aktar.py (30 sn)\npymongo 4.10.1\nDuckDB 1.1.3\nelasticsearch-py 8.15.1"),
    "Q":  (5, 6.6, 1.9, "sunum",  "Servis sorgusu\npymongo 4.10.1\np99 ≤ 200 ms"),
    "E":  (5, 3.2, 1.5, "sunum",  "Elasticsearch 8.15.3\n4 indeks"),
    "KB": (5, 0.6, 1.5, "sunum",  "Kibana 8.15.3\n\"Satış ve Stok Takibi\""),
}

# Bazı okların etiketi kutuların üstüne düşüyor; onları elle verilen yere koyuyoruz (x, y)
ETIKET_YERI = {"O14": (14.75, 6.15), "O9": (16.45, 5.6)}

# Oklar: (nereden, nereye, etiket, eğrilik)
OKLAR = [
    ("U", "K", "O1 JSON · acks=all\nidempotent · lz4", 0.0),
    ("U", "H", "O2 JSONL", 0.0),
    ("U", "B", "O3 CSV", 0.0),
    ("K", "SS", "O4 okuma", 0.0),
    ("B", "SS", "O5 başlangıç stoku", -0.25),
    ("SS", "C", "O6 offset + durum", 0.0),
    ("SS", "D", "O7 Delta MERGE", 0.0),
    ("SS", "M", "O8 foreachBatch\nreplace _id", -0.25),
    ("M", "X", "O9 okuma", 0.0),
    ("H", "SB", "O10 ham JSON", 0.0),
    ("B", "SB", "O11 join", 0.0),
    ("SB", "P", "O12 Parquet zstd", 0.0),
    ("SB", "D", "O13 Delta\noverwrite", 0.0),
    ("P", "M", "O14 mongodb_yukle.py\nReplaceOne upsert", 0.35),
    ("P", "X", "O15 DuckDB", 0.0),
    ("X", "E", "O16 bulk, _id", 0.0),
    ("E", "KB", "O17 okuma", 0.0),
    ("M", "Q", "O18 okuma", 0.0),
]

BASLIKLAR = ["Kaynak", "Günlük / ham depo", "İşleme", "Tablo ve dosya", "Servis ve eşitleme", "Sunum"]


def ciz():
    fig, ax = plt.subplots(figsize=(21, 10.5))
    ax.set_xlim(0, 21.5)
    ax.set_ylim(0, 10.6)
    ax.axis("off")

    # Sütun başlıkları
    for x, baslik in zip(SUTUN, BASLIKLAR):
        ax.text(x + GEN / 2, 10.35, baslik, ha="center", va="center", fontsize=13, fontweight="bold",
                color="#444444")

    # Kutuları çiz ve sakla (oklar kutu kenarında dursun diye)
    kutu_nesnesi = {}
    for ad, (sutun, y, yuk, katman, yazi) in KUTULAR.items():
        x = SUTUN[sutun]
        kutu = FancyBboxPatch((x, y), GEN, yuk, boxstyle="round,pad=0.05,rounding_size=0.15",
                              facecolor=RENK[katman], edgecolor="#555555", linewidth=1.3)
        ax.add_patch(kutu)
        ax.text(x + GEN / 2, y + yuk / 2, yazi, ha="center", va="center", fontsize=10.5)
        kutu_nesnesi[ad] = kutu

    # Okları çiz
    for nereden, nereye, etiket, egri in OKLAR:
        ok = FancyArrowPatch(posA=(0, 0), posB=(1, 1), patchA=kutu_nesnesi[nereden],
                             patchB=kutu_nesnesi[nereye], arrowstyle="-|>", mutation_scale=16,
                             connectionstyle=f"arc3,rad={egri}", color="#333333", linewidth=1.2)
        # Başlangıç ve bitiş: kutu merkezleri (patchA/patchB okları kenarda keser)
        a = KUTULAR[nereden]
        b = KUTULAR[nereye]
        merkez_a = (SUTUN[a[0]] + GEN / 2, a[1] + a[2] / 2)
        merkez_b = (SUTUN[b[0]] + GEN / 2, b[1] + b[2] / 2)
        ok.set_positions(merkez_a, merkez_b)
        ax.add_patch(ok)
        # Etiket: iki merkezin ortası (eğri oklarda biraz kaydır)
        ox = (merkez_a[0] + merkez_b[0]) / 2
        oy = (merkez_a[1] + merkez_b[1]) / 2
        if egri:
            dx, dy = merkez_b[0] - merkez_a[0], merkez_b[1] - merkez_a[1]
            ox, oy = ox + egri * dy * 0.5, oy - egri * dx * 0.5
        kod = etiket.split()[0]
        if kod in ETIKET_YERI:
            ox, oy = ETIKET_YERI[kod]
        ax.text(ox, oy, etiket, ha="center", va="center", fontsize=8.8, color="#1a1a1a",
                bbox=dict(boxstyle="round,pad=0.15", facecolor="white", edgecolor="none", alpha=0.9))

    ax.text(0.3, 0.1, "Grup B231210383 · şablon satis · kaynak: docs/architecture.mmd · "
            "garanti tablosu: docs/rapor.md Tablo 3.2", fontsize=9, color="#666666")
    fig.tight_layout()
    fig.savefig(CIKTI, dpi=150)
    print("yazıldı:", CIKTI)


if __name__ == "__main__":
    ciz()
