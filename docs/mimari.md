# Mimari — Z0 (grup B231210383, şablon satis)

Gerçek zamanlı satış ve stok takibi için uçtan uca mimari. Diyagramın kaynağı
[`architecture.mmd`](architecture.mmd) dosyasında (Mermaid; GitHub ve VS Code doğrudan çizer).
Oklar **O1…O17** olarak numaralandı; her okun garantileri [`garanti_tablosu.md`](garanti_tablosu.md) dosyasında.

**İşaretler**
- **"?"** henüz karar verilmemiş noktaları gösterir.
- Ölçülmüş sayılar ayrıca belirtildi. Belirtilmeyen sayılar ölçüm değildir.

## 1. Diyagram

```mermaid
flowchart LR
  subgraph KAYNAK["Olay kaynağı + Toplama"]
    U["Veri kaynağı<br/>araclar/uretici.py<br/>Python 3.12 · confluent-kafka 2.6.1<br/>--grup B231210383 --sablon satis"]
  end

  subgraph KUYRUK["Günlük / Kuyruk"]
    K[("Kafka 4.0.0 (KRaft)<br/>konu: satislar<br/>3 bölüm (kesin sayı ?) · anahtar urun_id")]
  end

  subgraph HAM["Ham depolama — S3 (SeaweedFS 4.48)"]
    H[("s3://ham/satis/tarih=…/*.jsonl<br/>ham olaylar")]
    B[("s3://ham/satis_baslangic_stok.csv<br/>s3://ham/boyut/satis/urunler.csv · magazalar.csv")]
    P[("s3://islenmis/<br/>Parquet")]
    D[("s3a://tablolar/<br/>Delta Lake 3.2.1 tabloları")]
    C[("akış checkpoint<br/>(S3 üzerinde)")]
  end

  subgraph AKIS["Akış işleme"]
    SS["Spark 3.5.3 Structured Streaming<br/>is/akis_iskelet.py<br/>kritik stok · saatlik ciro"]
  end

  subgraph TOPLU["Toplu işleme"]
    SB["Spark 3.5.3 toplu iş<br/>is/toplu_is.py<br/>en çok satan · iade oranı"]
  end

  subgraph SERVIS["Servis deposu"]
    M[("MongoDB 7.0<br/>güncel stok · saatlik ciro")]
  end

  subgraph SUNUM["Sunum"]
    E[("Elasticsearch 8.15.3")]
    KB["Kibana 8.15.3<br/>pano"]
    Q["Servis sorgusu<br/>p99 ≤ 200 ms"]
  end

  U -- "O1 akış: JSON olay, acks=all, idempotent" --> K
  U -- "O2 toplu: --toplu, JSONL" --> H
  U -- "O3 toplu: stok + boyut CSV" --> B
  K -- "O4 okuma (offset checkpoint'te)" --> SS
  B -- "O5 başlangıç stok + boyut (statik join)" --> SS
  SS -- "O6 durum / offset" --> C
  SS -- "O7 sonuç tabloları" --> D
  SS -- "O8 ? foreachBatch ya da Python betiği" --> M
  SS -- "O9 ? foreachBatch ya da Python betiği" --> E
  H -- "O10 ham JSON okuma" --> SB
  B -- "O11 join" --> SB
  SB -- "O12 JSON → Parquet" --> P
  P -- "O13 Parquet → Delta" --> D
  SB -- "O14 ? toplu sonuçlar" --> M
  SB -- "O15 ? toplu sonuçlar" --> E
  E -- "O16 okuma" --> KB
  M -- "O17 okuma" --> Q
```

## 2. Ders omurgasıyla eşleşme

**Akış yolu**

```
[Olay kaynağı] → [Toplama]        → [Günlük/Kuyruk] → [Akış işleme]              → [Servis deposu] → [Sunum]
 uretici.py       confluent-kafka    Kafka satislar     Spark Structured Streaming   MongoDB           Kibana (ES) / servis sorgusu
```

**Toplu yol**

```
[Olay kaynağı] → [Ham depolama]                   → [Toplu işleme]                      → [Servis deposu] → [Sunum]
 uretici.py --toplu  S3 ham/satis/tarih=…/*.jsonl    Spark toplu iş → Parquet → Delta      MongoDB           Kibana (ES)
```

- Ortak tablo biçimi **Delta Lake** (`s3a://tablolar/`). Akış ve toplu sonuçlar burada buluşur.
- Kit iki yolu ayrı besliyor: akış Kafka'ya, toplu S3'e yazıyor. Yani bu tasarım bir Lambda mimarisi.
- **? Karar:** Ham verinin Kafka'dan S3'e ayrıca arşivlenip arşivlenmeyeceği (Kappa'ya yaklaşmak) henüz kararlaştırılmadı.

## 3. Bileşenler

Sürümler `docker-compose.yml`, `spark-defaults.conf` ve `araclar` imajının kurulum çıktısından alındı.

| Bileşen | Sürüm | Görevi | Z |
|---|---|---|---|
| Veri kaynağı: `araclar/uretici.py` | Python 3.12, confluent-kafka 2.6.1 | Satış, iade ve stok girişi olaylarını üretir. Akışta Kafka'ya, toplu kipte S3'e yazar. Stok ve boyut tablolarını da yazar | Z0, Z10 |
| Kafka (KRaft, ZooKeeper'sız) | 4.0.0 | Olayların sıralı ve kalıcı günlüğü. Konu `satislar`, anahtar `urun_id`. Kit konuyu 3 bölümle açtı. Veri `kafka-veri` biriminde (`/var/lib/kafka/data`; override ile düzeltildi, bkz. `garanti_tablosu.md` §3). **Kesin bölüm sayısı ?** (Adım 11'de ölçülecek) | Z3, Z8 |
| S3: SeaweedFS | 4.48 | Nesne deposu. Kovalar: `ham` (JSONL + CSV), `islenmis` (Parquet), `tablolar` (Delta). Akış checkpoint'leri de burada | Z4 |
| Spark toplu işleme (`is/toplu_is.py`) | 3.5.3 | Ham JSON → temizleme → Parquet → Delta. Toplu sorular: en çok satan ürünler, iade oranı | Z2, Z5 |
| Spark Structured Streaming (`is/akis_iskelet.py`) | 3.5.3 | Kafka'dan okur. Watermark ve pencereyle akış sorularını hesaplar: kritik stok, saatlik ciro. Durumu checkpoint'e yazar | Z8 |
| Delta Lake | 3.2.1 (`delta-spark_2.12`) | S3 üzerinde atomik yazma, sürümleme ve zaman yolculuğu sağlayan tablo biçimi | Z7 |
| MongoDB | 7.0 | Servis deposu: ürün başına güncel stok, mağaza başına saatlik ciro. Hedef p99 ≤ 200 ms. **Sonuçların buraya nasıl yazılacağı ?** (Spark `foreachBatch` mı, Python betiği mi; Adım 9/12) | Z6 |
| Elasticsearch | 8.15.3 | Kibana'nın veri kaynağı. Kibana yalnızca Elasticsearch'teki veriyi gösterebilir, bu yüzden pano için gereklidir | Z9 |
| Kibana | 8.15.3 | Pano: saatlik ciro, kritik stok uyarıları, iade oranları | Z9 |
| Boyut tabloları + başlangıç stoku | — | `urunler.csv` (kategori, marka, birim_maliyet), `magazalar.csv` (şehir, metrekare), `satis_baslangic_stok.csv`. Akış ve toplu işlerde join için kullanılır | Z5, Z8 |

MongoDB, Elasticsearch ve Kibana kitte isteğe bağlı profillerdir (`--profile servis`, `arama`, `pano`).
**Henüz başlatılmadılar.** Bu yüzden şu an bu üçü için ölçülmüş bir değer yok.

## 4. Bağlantılar

| Ok | Nereden → Nereye | Ne taşır |
|---|---|---|
| O1 | uretici → Kafka `satislar` | JSON olay. `acks=all`, idempotent üretici, lz4 sıkıştırma (`uretici.py` satır 275–276) |
| O2 | uretici → `s3://ham/satis/tarih=…/` | Toplu JSONL. Her gün için bir dosya (`uretici.py` satır 350–351) |
| O3 | uretici → `s3://ham/` | Başlangıç stoku ve boyut CSV dosyaları |
| O4 | Kafka → Spark Streaming | Olaylar. Okunan offset'ler checkpoint'te tutulur |
| O5 | S3 boyut/stok → Spark Streaming | Statik tablolar (akış-statik join, başlangıç stoku) |
| O6 | Spark Streaming → S3 checkpoint | Offset'ler ve durum (state) |
| O7 | Spark Streaming → Delta | Akış sonuç tabloları |
| O8 | Spark Streaming → MongoDB | Güncel stok, saatlik ciro (**yöntem ?**) |
| O9 | Spark Streaming → Elasticsearch | Pano için akış sonuçları (**yöntem ?**) |
| O10 | S3 ham → Spark toplu | Ham JSONL |
| O11 | S3 boyut/stok → Spark toplu | Join tabloları |
| O12 | Spark toplu → `s3://islenmis/` | Parquet |
| O13 | Parquet → Delta (`s3a://tablolar/`) | Delta tablosu |
| O14 | Spark toplu → MongoDB | Toplu sonuçlar (**yöntem ?**) |
| O15 | Spark toplu → Elasticsearch | Toplu sonuçlar (**yöntem ?**) |
| O16 | Elasticsearch → Kibana | Pano sorguları (yalnızca okuma) |
| O17 | MongoDB → servis sorgusu | Ürün stoku ve mağaza cirosu sorguları |

## 5. Açık kararlar

| Karar | Nerede verilecek |
|---|---|
| Kafka bölüm sayısı | Adım 11 (Z8). Bölüm başına işlem hacmi henüz ölçülmedi |
| Watermark süresi; 120 sn uyarı ile 30 dk geç veri arasındaki çelişki | Z8 (bkz. `proje_sorulari.md`) |
| Sonuçların MongoDB ve ES'e nasıl taşınacağı (O8, O9, O14, O15) | Adım 9 / 12 |
| Delta tablolarının bölümleme anahtarı (ör. `tarih`) | Z4 |
| Ham verinin Kafka'dan S3'e arşivlenmesi | Z0 güncellemesi |

Tek düğümlü kitin sadeleştirmeleri ve üretimde ne olması gerektiği: [`garanti_tablosu.md`](garanti_tablosu.md) §3.
