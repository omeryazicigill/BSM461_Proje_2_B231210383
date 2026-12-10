# -*- coding: utf-8 -*-
"""
Rapor sayı kontrolü (BSM461, grup B231210383)

Ne yapar?
  1. docs/rapor.md dosyasındaki her sayıyı bulur.
  2. Her sayıyı kanıt dosyalarında arar:
       - önce kanit/olcumler.csv
       - sonra senaryo kartı (kanit/senaryo.txt)
       - sonra diğer kanıt dosyaları (kanit/*.txt, *.csv, analiz/cikti/*.csv, *.txt)
  3. Bulamazsa, sayının yazıldığı satırda "hesap" kelimesi var mı diye bakar.
  4. Raporda geçen her resim yolunun gerçekten var olup olmadığını denetler.
  5. Sonucu kanit/rapor_sayi_kontrol.txt dosyasına yazar.

Çalıştırma (proje klasöründen, yalnızca Python'un kendisi yeter):
    python3 analiz/rapor_sayi_kontrol.py
"""

import csv
import glob
import os
import re

# ── Dosya yolları ─────────────────────────────────────────────────────────────
# Betiğin bulunduğu klasörün bir üstü = proje klasörü
PROJE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAPOR = os.path.join(PROJE, "docs", "rapor.md")
OLCUMLER = os.path.join(PROJE, "kanit", "olcumler.csv")
SENARYO = os.path.join(PROJE, "kanit", "senaryo.txt")
CIKTI = os.path.join(PROJE, "kanit", "rapor_sayi_kontrol.txt")

# 12'ye kadar olan tam sayılar (ör. "3 kopya", "6 bölüm", "2 akış sorusu") her yerde geçtiği için
# aranmaz; bunlar ayar ya da sayım sözcüğüdür, ölçüm değildir.
KUCUK_SAYI_SINIRI = 12

# Kanıt dosyasında olmayan ama nedeni bilinen sayılar. Anahtar: raporda yazıldığı biçim.
# Her birinin yanında neden yazıyor. (Bu listeye yalnızca gerçekten açıklanabilen sayı eklenir.)
ACIKLAMALAR = {
    "300.000": "librdkafka message.timeout.ms varsayılanı (Kaynakça 4), ölçüm değil",
    "10 MB": "Spark autoBroadcastJoinThreshold varsayılanı (Kaynakça 8), ölçüm değil",
    "16 MB": "MongoDB belge boyutu sınırı (Kaynakça 12), ölçüm değil",
    "8601": "ISO 8601 tarih standardının adı, ölçüm değil",
    "115 aşama": "Spark UI ekran görüntüsünden okundu (kanit/spark-ui-stages.png)",
    "135 aşama": "Spark UI ekran görüntüsünden okundu (kanit/spark-ui-stages.png)",
    "84,8 MiB": "Spark UI ekran görüntüsünden okundu (kanit/spark-ui-stage-detay.png)",
    "6,3 MiB": "Spark UI ekran görüntüsünden okundu (kanit/spark-ui-stage-detay.png)",
}


# ── Yardımcı fonksiyonlar ─────────────────────────────────────────────────────
def sayi_adaylari(metin):
    """Bir sayı metninin olası değerlerini döndürür.
    Örnek: "2.991.041" → 2991041 ; "0,60" → 0.60 ; "17.65" → 17.65 (ve 1765).
    Kanıt dosyalarında hem Türkçe (1.234,5) hem İngilizce (1234.5) yazım olduğu için ikisini de deneriz."""
    adaylar = set()
    if "," in metin and "." in metin:
        # Türkçe: nokta binlik, virgül ondalık
        try:
            adaylar.add(float(metin.replace(".", "").replace(",", ".")))
        except ValueError:
            pass
        # İngilizce: virgül binlik, nokta ondalık
        try:
            adaylar.add(float(metin.replace(",", "")))
        except ValueError:
            pass
    elif "," in metin:
        try:
            adaylar.add(float(metin.replace(",", ".")))    # 1,05 → 1.05
        except ValueError:
            pass
        try:
            adaylar.add(float(metin.replace(",", "")))     # 19,200 → 19200
        except ValueError:
            pass
    elif "." in metin:
        try:
            adaylar.add(float(metin))                      # 17.65
        except ValueError:
            pass
        try:
            adaylar.add(float(metin.replace(".", "")))     # 2.991.041 → 2991041
        except ValueError:
            pass
    else:
        adaylar.add(float(metin))
    return adaylar


def rapor_sayisini_coz(metin):
    """Rapordaki (Türkçe yazılmış) sayıyı değere ve ondalık basamak sayısına çevirir.
    Türkçede nokta binlik ayırıcı, virgül ondalık ayırıcıdır."""
    sade = metin.replace(".", "")
    if "," in sade:
        tam, ondalik = sade.split(",", 1)
        return float(tam + "." + ondalik), len(ondalik)
    return float(sade), 0


def surum_mu(metin):
    """3.5.3, 7.0.48, 4.48 gibi sürüm numaralarını tanır.
    Binlik yazımda noktadan sonra her zaman tam 3 rakam gelir (2.991.041); gelmiyorsa sürümdür."""
    if "." not in metin or "," in metin:
        return False
    parcalar = metin.split(".")
    return any(len(p) != 3 for p in parcalar[1:])


# Bir metindeki sayıları bulan desen: rakam, araya nokta/virgül girebilir
SAYI_DESENI = re.compile(r"\d+(?:[.,]\d+)*")


def rapor_metnini_temizle(metin):
    """Sayı sayılmaması gereken parçaları rapordan çıkarır (satır sayısı korunur)."""
    # HTML yorumları (<!-- ... -->): satır sonlarını koruyarak boşalt
    metin = re.sub(r"<!--.*?-->", lambda m: "\n" * m.group(0).count("\n"), metin, flags=re.S)
    # Kod blokları (``` ... ```): içindekiler kod ve komut çıktısı, ölçüm değil
    metin = re.sub(r"```.*?```", lambda m: "\n" * m.group(0).count("\n"), metin, flags=re.S)
    # Satır içi kod (`...`): dosya adları, sütun adları, ayarlar
    metin = re.sub(r"`[^`\n]*`", " ", metin)
    # Bağlantı ve resim hedefleri: (../kanit/x.png), https://...
    metin = re.sub(r"\]\([^)]*\)", "]", metin)
    metin = re.sub(r"https?://\S+", " ", metin)
    # Tarih (2026-11-20), saat (12:18:57), tarih aralığı (06.11)
    metin = re.sub(r"\d{4}-\d{2}-\d{2}", " ", metin)
    metin = re.sub(r"\d{1,2}:\d{2}(?::\d{2})?", " ", metin)
    # Tablo/şekil/kod/ek numaraları ve bölüm işaretleri: "Tablo 5.1", "Şekil 10.3", "§8.6", "Ek A"
    metin = re.sub(r"(Tablo|Şekil|Kod|Bölüm|Adım|satır)\s+[A-Z]?\d+(?:[.–-]\d+)*", " ", metin)
    metin = re.sub(r"§\s?\d+(?:\.\d+)*", " ", metin)
    # Kaynakça numaraları: satır başındaki "3. Apache Kafka"
    metin = re.sub(r"(?m)^\d+\.\s", " ", metin)
    return metin


def kanit_sayilarini_oku(dosyalar):
    """Verilen dosyalardaki bütün sayıların olası değerlerini bir kümeye toplar."""
    kume = set()
    for yol in dosyalar:
        try:
            with open(yol, encoding="utf-8", errors="ignore") as f:
                icerik = f.read()
        except OSError:
            continue
        for eslesme in SAYI_DESENI.finditer(icerik):
            metin = eslesme.group(0)
            kume |= sayi_adaylari(metin)
            # CSV'de "2909741894.05,938548891.36" gibi virgülle yapışık iki sayı tek parça görünür:
            # virgülden bölüp her parçayı ayrıca ekliyoruz.
            if "," in metin:
                for parca in metin.split(","):
                    kume |= sayi_adaylari(parca)
    return kume


def kumede_var_mi(deger, basamak, kume, yuzde):
    """Rapordaki değer kümede var mı? Rapordaki sayı yuvarlanmış olabilir: kanıttaki sayıyı
    rapordaki basamak sayısına yuvarlayıp karşılaştırırız. Yüzdelerde 0,0444 ↔ %4,44 da denenir."""
    for aday in kume:
        if round(aday, basamak) == round(deger, basamak):
            return True
        if yuzde and round(aday * 100, basamak) == round(deger, basamak):
            return True
    return False


# ── Ana program ───────────────────────────────────────────────────────────────
def main():
    with open(RAPOR, encoding="utf-8") as f:
        ham_rapor = f.read()
    temiz_rapor = rapor_metnini_temizle(ham_rapor)
    ham_satirlar = ham_rapor.split("\n")

    # Kanıt kümeleri (öncelik sırasıyla)
    olcum_kumesi = kanit_sayilarini_oku([OLCUMLER])
    senaryo_kumesi = kanit_sayilarini_oku([SENARYO])
    diger_dosyalar = []
    for desen in ["kanit/*.txt", "kanit/*.csv", "analiz/cikti/*.csv", "analiz/cikti/*.txt"]:
        diger_dosyalar += glob.glob(os.path.join(PROJE, desen))
    # Bu betiğin kendi çıktısını kanıt saymıyoruz (yoksa her sayı kendini bulurdu)
    diger_dosyalar = [d for d in diger_dosyalar if os.path.abspath(d) != os.path.abspath(CIKTI)]
    diger_kume = kanit_sayilarini_oku(diger_dosyalar)

    sonuclar = []   # (satır no, sayı metni, durum, not)
    for satir_no, satir in enumerate(temiz_rapor.split("\n"), start=1):
        for eslesme in SAYI_DESENI.finditer(satir):
            metin = eslesme.group(0)
            bas = eslesme.start()
            onceki = satir[bas - 1] if bas > 0 else " "
            sonraki = satir[eslesme.end()] if eslesme.end() < len(satir) else " "
            # Harfe yapışık sayılar (Z5, O12, A1, p99, s3, N1) bir adın parçasıdır, sayı değildir
            if onceki.isalpha() or onceki == "_" or sonraki.isalpha() and sonraki not in "×x":
                continue
            if surum_mu(metin):
                sonuclar.append((satir_no, metin, "sürüm (atlandı)", ""))
                continue
            deger, basamak = rapor_sayisini_coz(metin)
            if basamak == 0 and deger <= KUCUK_SAYI_SINIRI:
                continue   # küçük tam sayı: ayar ya da sayım sözcüğü
            yuzde = "%" in satir[max(0, bas - 2):bas]
            ham_satir = ham_satirlar[satir_no - 1] if satir_no - 1 < len(ham_satirlar) else ""
            acik = [k for k in ACIKLAMALAR if (k == metin or k.startswith(metin + " ")) and k in ham_satir]

            if acik and ACIKLAMALAR[acik[0]]:
                durum = "açıklandı: " + ACIKLAMALAR[acik[0]]
            elif kumede_var_mi(deger, basamak, olcum_kumesi, yuzde):
                durum = "bulundu: olcumler.csv"
            elif kumede_var_mi(deger, basamak, senaryo_kumesi, yuzde):
                durum = "bulundu: senaryo kartı"
            elif kumede_var_mi(deger, basamak, diger_kume, yuzde):
                durum = "bulundu: diğer kanıt dosyası"
            # "hesap" ayrı bir kelime olmalı ("hesaplanmış" sayılmaz)
            elif re.search(r"\bhesap\b", ham_satir.lower()):
                durum = "hesap"
            elif acik and ACIKLAMALAR[acik[0]]:
                durum = "açıklandı: " + ACIKLAMALAR[acik[0]]
            else:
                durum = "BULUNAMADI"
            sonuclar.append((satir_no, metin, durum, ham_satir.strip()[:90]))

    # Markdown ve HTML resim yolları → docs/ klasörüne göre
    resimler = []
    yollar = re.findall(r"!\[[^\]]*\]\(([^)]+)\)", ham_rapor)
    yollar += re.findall(r'<img\b[^>]*\bsrc="([^"]+)"', ham_rapor)
    for yol in yollar:
        tam = os.path.normpath(os.path.join(PROJE, "docs", yol))
        resimler.append((yol, os.path.exists(tam)))

    # ── Özet ve dosyaya yazma ─────────────────────────────────────────────────
    sayac = {}
    for _, _, durum, _ in sonuclar:
        anahtar = durum.split(":")[0]
        sayac[anahtar] = sayac.get(anahtar, 0) + 1

    with open(CIKTI, "w", encoding="utf-8") as f:
        f.write("RAPOR SAYI KONTROLÜ — docs/rapor.md\n")
        f.write("Betik: analiz/rapor_sayi_kontrol.py\n")
        f.write(f"Aranan kanıt: olcumler.csv, senaryo.txt ve {len(diger_dosyalar)} diğer kanıt dosyası\n")
        f.write(f"12'ye kadar tam sayılar, sürüm numaraları, tarih/saat, kod ve dosya adları aranmadı.\n\n")
        f.write("ÖZET\n")
        for anahtar in sorted(sayac):
            f.write(f"  {anahtar:<22} {sayac[anahtar]}\n")
        f.write(f"  {'toplam':<22} {len(sonuclar)}\n\n")

        f.write("RESİM YOLLARI\n")
        for yol, var in resimler:
            f.write(f"  {'VAR ' if var else 'YOK!'}  {yol}\n")
        f.write("\n")

        f.write("BULUNAMAYAN SAYILAR (düzeltilmeli ya da işaretlenmeli)\n")
        eksikler = [s for s in sonuclar if s[2] == "BULUNAMADI"]
        if not eksikler:
            f.write("  yok\n")
        for satir_no, metin, durum, ham in eksikler:
            f.write(f"  satır {satir_no:>4}  {metin:<16} | {ham}\n")
        f.write("\n")

        f.write("BÜTÜN SAYILAR\n")
        for satir_no, metin, durum, ham in sonuclar:
            f.write(f"  satır {satir_no:>4}  {metin:<16} {durum}\n")

    print(f"{len(sonuclar)} sayı denetlendi → {CIKTI}")
    for anahtar in sorted(sayac):
        print(f"  {anahtar:<22} {sayac[anahtar]}")
    eksik_resim = [y for y, v in resimler if not v]
    print(f"  resim: {len(resimler)} yol, eksik {len(eksik_resim)}")


if __name__ == "__main__":
    main()
