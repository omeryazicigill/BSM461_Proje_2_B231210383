<!--
  BSM461 dönem projesi raporu — Markdown kaynağı. Teslim sürümü (2026-12-10, git etiketi `teslim`).
  Kaynak belgeler: docs/*.md (bu dosya onları birleştirip kısaltır; ayrıntı için onlara bakılabilir).
  Sayı kontrolü: analiz/rapor_sayi_kontrol.py → kanit/rapor_sayi_kontrol.txt
  "(hesap)" etiketi: ölçülmüş sayılardan formülle hesaplanmış değer.
  "Sınır:" notları: denenmeyen ya da ölçülmeyen konular (dürüstçe yazıldı, sayı uydurulmadı).
  Sayfa tahmini (11 pt, 475 kelime/sayfa + şekil başına 0,4 sayfa; tablolar gerçekte biraz daha yer tutar):
    §1 0,5 · §2 0,6 · §3 2,4 · §4 0,8 · §5 1,9 · §6 1,3 · §7 1,8 · §8 2,2 · §9 2,0 · §10 3,1 · §11 2,8 · §12 0,3 · §13 0,1
    Gövde ≈ 20 sayfa (sınır 25). Kaynakça ≈ 0,4, Ekler ≈ 1,2 sayfa (sayılmaz).
-->

# BSM461 Büyük Veri — Dönem Projesi Raporu

## 1. Kapak

*Tablo 1.0 – Kapak bilgileri*

| | |
|---|---|
| Ders | BSM461 Büyük Veri |
| Grup kodu | **B231210383** |
| Şube | 2 |
| Üyeler | Kadir Duyan · Metehan Köse · Ömer Yazıcıgil |
| Şablon | `satis` (bir mağaza zinciri: satış, iade, stok girişi) |
| Depo bağlantısı | https://github.com/omeryazicigill/BSM461_Proje_2_B231210383 (herkese açık) — teslim edilen sürüm `teslim` etiketinde. |
| Teslim commit kimliği | `7c67a60cd2d0d232f7fae031b7e94047b5f59ab2` (git etiketi `teslim`; bu satır etiketten sonraki commit'te yazıldı, kod ve rapor içeriği aynı) |
| Rapor tarihi | 2026-12-10 (teslim sürümü) |

**Senaryo kartı** (kitin ürettiği kart, `kanit/senaryo.txt`; aynen):

*Tablo 1.1 – Senaryo kartı (grup B231210383, şablon satis)*

| Koşul | Değer |
|---|---|
| Sistem | bir mağaza zinciri |
| Ortalama hız | saniyede 40 satış/iade/stok olayı |
| Tepe yük | en yoğun saatte ortalamanın 8 katı |
| Uyarı süresi | akış sorusunun cevabı en geç 120 saniyede çıkmalı |
| Geç veri | olayların %5'i en fazla 30 dakika geç gelir |
| Kayıp sınırı | sayıma girmeyen (geç kalıp atılan): olayların en fazla %1'i |
| Saklama | ham veri 1095 gün saklanır |
| Servis sorgusu | p99 en fazla 200 ms |

Kartın notu: kitteki veri, bu sistemin bilgisayara sığacak kadar küçültülmüş bir örneğidir; geç veri oranı ve gecikmesi karttaki gibidir.

**Ortam** (`kanit/makine_bilgisi.txt`): Apple M5, 10 çekirdek, 24 GB bellek (25.769.803.776 bayt), macOS 27.0.1; Docker'a 10 CPU ve 7,75 GiB bellek ayrıldı. Temel ölçümler 2026-11-19 ve 2026-11-20, yük altında ek ölçümler 2026-12-08 tarihlerinde bu bilgisayarda yapıldı.

> **Adım 17 (2026-12-08):** Ömer depoyu GitHub'dan kendi terminalinde klonlayıp `README.md` adımlarıyla baştan kurdu (Claude adımları anlattı): toplu iş 29,2 sn ve ürün 1 payı %20,11, akış doğrulaması kayıp 0 · iki kez 0 · stok farkı 0 (`kanit/adim17_omer_test.txt`). Testi yapan Ömer, katkı tablosuna göre grubun en az kod yazan üyesidir (Z0, Z1, Z12, ortam kurulumu; Tablo 13.1). Test aynı Mac'te yapıldı ve imajlar önbellekteydi. Test, Ctrl+C'nin kapsayıcıdaki üreticiyi durdurmadığı bir hata buldu; `calistir.sh` düzeltildi. Önceki prova: `kanit/temiz_kurulum_testi.txt`.

---

## 2. Özet

**Sorular** (`docs/proje_sorulari.md`). Türce birbirinden farklı dört soru seçtik:

- **Akış-1 (eşik uyarısı):** Hangi ürünlerin stoğu kritik eşiğin (20 adet, grup kararı) altına düştü?
- **Akış-2 (pencereli toplama):** Mağaza başına saatlik ciro (brüt, iade, net) ne kadar?
- **Toplu-1 (sıralama):** En çok satan ürünler hangileri; kategori ve marka kırılımı nedir?
- **Toplu-2 (oran):** Ürün ve mağaza başına iade oranı nedir?

**Ne kurduk?** Kitin üreticisi olayları akışta Kafka'ya (6 bölüm, anahtar `urun_id`), toplu kipte S3'e (JSONL, `tarih=` bölümlü) yazıyor. Toplu hat (Spark 3.5.3) ham JSON'u temizleyip Parquet zstd ve Delta Lake tablosuna dönüştürüyor ve dört soruyu hesaplıyor. Akış hattı (Spark Structured Streaming) tekrarları SHA-256 kimliğiyle ayıklıyor, stoğu ve saatlik ciroyu her 30 sn'de bir Delta'ya ve MongoDB'ye **idempotent** (anahtarla MERGE / replace) yazıyor. Bir eşitleme betiği sonuçları Elasticsearch'e taşıyor; Kibana panosu bunları gösteriyor.

**En önemli üç bulgu:**

1. **Watermark kartın kayıp sınırını belirliyor.** Kitin varsayılanı W = 2 dk ile geç kalıp atılan olay %4,18 oldu; seçtiğimiz W = 25 dk ile %0,60 (sınır %1). Geç oranı %30'a çıkınca W = 25 dk de %3,67'ye düştü ve sınırı aştı (`kanit/watermark-deneyi.csv`). 120 sn uyarı şartını stokta karşıladık (uyarı gecikmesi en çok 37,0 sn), ciroda ise ancak "geçici" değerle.
2. **Delta Lake yarıda kalan yazmayı görünmez yapıyor, düz Parquet yapamıyor.** `kill -9` ile kesilen üzerine yazmada Delta 2.991.041 satırı sağlam okudu; düz Parquet klasörü okunamaz hâle geldi ve eski veri de kayboldu (`kanit/kesme_deneyi_*.txt`).
3. **Uçtan uca "etkin tam bir kez" ölçüldü.** Akış işi `kill -9` ile öldürülüp yeniden başlatıldığında, Kafka 84 sn durdurulduğunda ve ~2.750 olay/sn yükte defterde kayıp 0, iki kez yazılan 0, stok farkı 0 ürün çıktı (`kanit/yeniden-baslatma-deneyi.txt`, `kanit/kirilma-deneyi-*.txt`). Buna karşılık kitin özgün ayarında Kafka verisi kapsayıcının `/tmp` klasöründeydi; bunu bulup düzelttik.

---

## 3. Mimari ve garanti tablosu (Z0)

### 3.1 Son mimari

<figure class="mimari-sayfasi">
<img src="../kanit/mimari.png" alt="Satış ve stok hattının bileşenleri ve veri akışları">
<figcaption><strong>Şekil 3.1</strong> · Satış ve stok hattının mimarisi. <strong>Toplama</strong> görevini kaynak kutusundaki <code>araclar/uretici.py</code> üstlenir. Canlı JSON olaylarını Kafka'ya gönderir, geçmiş JSONL dosyalarını S3'e yazar. O1–O18 için garanti tablosuna bakın.</figcaption>
</figure>

Ders omurgasıyla eşleşme:

- **Akış yolu:** uretici.py → Kafka `satislar` → Spark Structured Streaming → Delta + MongoDB → es_aktar.py → Elasticsearch → Kibana.
- **Toplu yol:** uretici.py `--toplu` → S3 `ham/` → Spark toplu iş → Parquet + Delta → MongoDB / DuckDB → Elasticsearch → Kibana.

Kit iki yolu ayrı beslediği için tasarım bir **Lambda** düzenidir. Delta Lake (`s3a://tablolar/`) iki yolun ortak tablo biçimidir. Ham verinin Kafka'dan S3'e ayrıca arşivlenmesi (Kappa'ya geçiş) bu projede yapılmadı; toplu hat kitin S3'e yazdığı ham veriyi kullanıyor.

*Tablo 3.1 – Bileşenler ve sürümler (kaynak: `docker-compose.yml`, `spark-defaults.conf`, `araclar` imajı)*

| Bileşen | Sürüm | Görevi | Z |
|---|---|---|---|
| Üretici `araclar/uretici.py` | Python 3.12, confluent-kafka 2.6.1 | Satış, iade, stok girişi olayları; boyut ve açılış stoku CSV | Z0, Z10 |
| Kafka (KRaft, tek düğüm) | 4.0.0 | Konu `satislar`: 6 bölüm, RF 1, anahtar `urun_id` | Z3, Z8 |
| S3: SeaweedFS | 4.48 | Kovalar `ham`, `islenmis`, `tablolar`; akış checkpoint'leri | Z4 |
| Spark (toplu + akış) | 3.5.3, `local[*]` | `is/toplu_is.py`, `is/akis_iskelet.py` + `is/stok_guncelle.py` | Z5, Z8 |
| Delta Lake | 3.2.1 (`delta-spark_2.12`) | Atomik commit, sürüm, zaman yolculuğu | Z7 |
| MongoDB | 7.0.48 (Compose override) | Servis deposu: stok, kritik stok, saatlik ciro, özetler | Z6 |
| Mongo Spark bağlayıcısı | 10.4.1 | Akıştan MongoDB'ye `foreachBatch` yazma | Z8 |
| Eşitleme `analiz/es_aktar.py` | pymongo 4.10.1, DuckDB 1.1.3, elasticsearch-py 8.15.1 | MongoDB + Parquet → ES, 30 sn'de bir | Z9 |
| Elasticsearch / Kibana | 8.15.3 / 8.15.3 | 4 indeks; "Satış ve Stok Takibi" panosu | Z9 |

### 3.2 Garanti tablosu

Her ok için üç soru: ① kaç kopya (kit → üretim önerisi), ② sıra garantisi, ③ ağ bölünmesinde ne olur. "Kit" sütunu yapılandırmadan, "öneri" belgelerden; ağ bölünmesi kitte **denenmedi** (Z11'de servis durdurma denendi, bkz. §11).

*Tablo 3.2 – Bağlantı başına garantiler (O1–O18, Şekil 3.1 ile aynı numaralar)*

| Ok | Bağlantı | ① Kopya | ② Sıra | ③ Ağ bölünmesinde |
|---|---|---|---|---|
| O1 | üretici → Kafka (`acks=all`, idempotent, lz4) | 1 → 3 | Yalnızca bölüm içinde; anahtar `urun_id` olduğundan aynı ürünün olayları sıralı. İdempotent üretici yeniden denemede sırayı korur, üreticinin bilerek gönderdiği kopyaları engellemez | Kit: üretici tamponlar, yeniden dener (Z11-A'da 84 sn kesintide kayıp 0). Öneri (RF 3, `min.insync.replicas=2`): yeterli kopya yoksa yazma reddedilir → tutarlılık seçilir |
| O2 | üretici → S3 ham JSONL | 1 → çoğaltmalı | Nesne içinde yazıldığı sıra; nesneler arası sıra yok | Tek `put_object` ya tam ya hiç; bölünmede istek hata verir, bazı günler yazılmamış kalabilir |
| O3 | üretici → S3 stok/boyut CSV | 1 → çoğaltmalı | Önemsiz (anahtar tablolar) | O2 ile aynı |
| O4 | Kafka → Spark akış | 1 → 3 | Bölüm içinde offset sırası; olay zamanı sırası watermark ile | Sorgu bekler (Z11-A: yığın 78,3 sn bekledi); dönünce checkpoint'teki offset'ten devam. En az bir kez okuma |
| O5 | S3 açılış stoku → Spark akış | 1 → çoğaltmalı | Önemsiz | Okuma hata verir / bekler; sorgu başlayamaz |
| O6 | Spark → checkpoint (S3) | 1 → çoğaltmalı | Yığın numarası artan | Yazılamazsa yığın tamamlanmaz; dönünce son tamamlanandan devam. Checkpoint kaybı = offset kaybı |
| O7 | Spark → Delta (MERGE) | 1 → çoğaltmalı | `_delta_log` sürümleri doğrusal | Commit ya tam ya hiç; MERGE anahtarı sayesinde yeniden işletme çift yazmaz (ölçüldü, §8.6) |
| O8 | Spark → MongoDB (replace `_id`) | 1 → 3 (replica set) | Belge düzeyinde son yazan kazanır | Yığın hata verir, yeniden denenir; mutlak değer + `_id` ile idempotent. Öneri `writeConcern: majority`: azınlık tarafı yazı kabul etmez |
| O9 | MongoDB → es_aktar | 1 → 3 | Yok (her tur tam okuma) | Tur hata verir; sonraki turda yeniden dener, pano donar |
| O10 | S3 ham → Spark toplu | 1 → çoğaltmalı | Yok | Spark hata vermeden bekledi (Z11-B: 103,0 sn), sonra doğru saydı |
| O11 | S3 boyut → Spark toplu | 1 → çoğaltmalı | Önemsiz | O10 ile aynı |
| O12 | Spark toplu → Parquet | 1 → çoğaltmalı | Yok | **Atomik değil**: yarıda kalan overwrite klasörü okunamaz bıraktı (§5.4) |
| O13 | Spark toplu → Delta | 1 → çoğaltmalı | Doğrusal sürüm | Yarım commit görünmez (§5.4). Tek yazıcı varsayımı |
| O14 | Parquet → MongoDB (`ReplaceOne` upsert) | 1 → 3 | Belge düzeyi | Hata verir; yeniden çalıştırma güvenli (idempotent, §9.1) |
| O15 | Parquet → DuckDB (mağaza × saat) | 1 → çoğaltmalı | Yok | DuckDB anında hata verir (Z11-B: 0,1 sn) |
| O16 | es_aktar → ES (bulk, sabit `_id`) | 1 (replika 0) → +1 replika | Aynı `_id` üzerine yazar | Yazma hata verir; sabit `_id` olduğu için yeniden deneme kopya üretmez |
| O17 | ES → Kibana | 1 → +1 replika | Sorgudaki sıralama | Pano hata gösterir, veri değişmez |
| O18 | MongoDB → servis sorgusu | 1 → 3 | — | `primary` okuma çoğunluğu kaybeden tarafta durur; `secondaryPreferred` okur ama eski olabilir |

### 3.3 Kitin tek makine sadeleştirmeleri

*Tablo 3.3 – Sadeleştirme, sonucu ve üretimde olması gereken (kaynak: `KIT_README.md` §8 ve kendi gözlemimiz)*

| Kitte | Sonucu | Üretimde |
|---|---|---|
| Kafka tek düğüm, RF 1 | Broker ölürse yazma durur, disk giderse konu gider | 3 broker, RF 3, `min.insync.replicas=2`, `unclean.leader.election.enable=false` |
| S3 tek düğüm, çoğaltma yok (`replicaPlacement:000`) | Disk giderse ham veri, Delta ve checkpoint birlikte gider; 1095 gün saklama tek kopyayla karşılanamaz | Çok düğümlü, çoğaltmalı ya da silme kodlamalı nesne deposu |
| Spark `local[*]`, sürücü 1 GB | Paralellik 10 çekirdekle sınırlı; makine durursa iş durur | Küme yöneticisi (Kubernetes, YARN), birden çok yürütücü, izlenen yeniden başlatma |
| MongoDB tek düğüm | Çoğaltma ve otomatik devralma yok | 3 üyeli replica set, `writeConcern: majority` |
| ES tek düğüm, replika 0 | Kopya yok | En az 3 düğüm, replika ≥ 1 |
| Güvenlik kapalı (şifre, TLS yok) | İnternete açık makinede çalıştırılamaz | Kimlik doğrulama, TLS, rol tabanlı erişim |
| **Gözlem:** Kafka verisi `/tmp/kafka-logs`'taydı, bağlanan birim boştu | Kapsayıcı yeniden oluşturulunca bütün konular silinirdi | Düzeltildi: `docker-compose.override.yml` → `KAFKA_LOG_DIRS: /var/lib/kafka/data`; `--force-recreate` sonrası mesaj okundu (`kanit/kafka_kalicilik.txt`) |

---

## 4. Ölçek ve eşik kararı (Z1)

Girdiler: kart (40 olay/sn, tepe çarpanı 8, saklama 1095 gün) ve ölçülen olay boyutu **154,33 bayt/olay** (diskteki JSONL, satır sonu dahil; 20.000 satır, `kanit/olay_boyutu.txt`). Ondalık birimler (1 GB = 10⁹ bayt). Kartın "ortalama"sının 24 saatlik olduğunu varsaydık.

*Tablo 4.1 – Ölçek hesapları (hepsi hesap; formül: olay/gün = hız × 86.400 sn, boyut = olay × 154,33 B)*

| | 1× | 10× | 100× |
|---|---|---|---|
| Ortalama / tepe hız (hesap) | 40 / 320 olay/sn | 400 / 3.200 olay/sn | 4.000 / 32.000 olay/sn |
| Tepe veri hızı (hesap) | 0,049 MB/sn | 0,494 MB/sn | 4,94 MB/sn |
| Günlük olay (hesap) | 3.456.000 | 34.560.000 | 345.600.000 |
| Günlük ham JSON (hesap) | 0,533 GB | 5,33 GB | 53,3 GB |
| 1095 gün ham JSON (hesap) | 0,584 TB | 5,84 TB | 58,4 TB |
| 1095 gün, 3 kopya (hesap) | 1,75 TB | 17,5 TB | 175 TB |
| 1095 gün Parquet zstd, 9,93 B/olay (hesap) | 37,6 GB | 376 GB | 3,76 TB |

Parquet zstd'nin olay başı boyutu (9,93 bayt) 3.000.000 satırda ölçüldü (`kanit/depolama_olcum.txt`, §5.2); büyümede sabit kaldığı varsayımdır.

**Ortalamaya mı tepeye mi?** Toplama, Kafka ve akış işi **tepeye** (320 olay/sn) göre boyutlanır, çünkü tepe saatte geride kalmak 120 sn uyarı sınırını bozar. Depolama **ortalamaya** göre boyutlanır, çünkü disk günlük toplamla dolar. Servis deposu, p99 ≤ 200 ms en yoğun anda da tutmalı olduğu için tepeye göre.

**Eşik: tek makine mi, dağıtık mı?** H1 ders notu §7, s. 11, 10–100 GB için sunucu sınıfı bellek veya diskten işlemeyi, 100–500 GB için tek makinede diskten işlemeyi, 500 GB ile birkaç TB arasında güçlü bir sunucu veya küçük kümeyi karşılaştırmayı önerir. Sürekli işlenen ve birkaç TB'ı aşan veri için dağıtık seçenek öne çıkar (Kaynakça [18]). Bu aralıkları tam arşiv üzerinden değerlendirdik (Tablo 4.1).

- **1×:** 584 GB ham JSON, H1'in güçlü tek sunucu veya küçük küme aralığında. Tek kopya mevcut 691 GiB boş diske sığıyor. Üç kopya (1,75 TB) için ilk sınır disk. Parquet zstd arşivi 37,6 GB (hesap). Tarih filtresiyle ve diskten okuyarak tek makinede analiz yapılabilir. Ölçülen tüketici ve Spark işleme hızları 320 olay/sn tepe yükünün üzerinde.
- **10× (hesap):** 5,84 TB ham JSON mevcut makinenin diskini aşıyor. İlk sınır ham arşivin saklanması. 376 GB Parquet, H1'in tek makinede diskten işleme aralığında. Tam arşiv sorgusunun süresi bu ölçekte ölçülmedi.
- **100× (hesap):** 58,4 TB ham JSON için dağıtık depolama gerekir. 3,76 TB Parquet, H1'deki birkaç TB sınırı civarında. 32.000 olay/sn tepe yükü, deneydeki tek Kafka tüketicisinin 17.946 mesaj/sn okuma hızını ve Spark'ın 25.211 satır/sn işleme hızını aşıyor. Hız kıyasına göre akışta ilk dar boğaz tüketici tarafı. Çok tüketicili üretim kapasitesi bu deneyden çıkarılamaz.

**Karar:** 1× deneme ve seçici Parquet sorguları tek makinede çalışabilir. Üretim tasarımında uzun süreli ham veri saklama, bağımsız kopyalar ve ölçek büyüdüğünde paralel tüketim için Kafka, nesne deposu ve Spark ayrı bileşenler olarak kullanılır.

---

## 5. Depolama: dosya biçimi, S3 ve Delta Lake (Z2, Z4, Z7)

### 5.1 Ham veri ve S3 düzeni

Toplu kipte üretici 3.000.000 olayı 14 güne (2026-11-05 … 2026-11-18) yaydı; içinde 5.877 tekrar var, üretim 17,65 sn sürdü (`kanit/uretici_toplu_3m.txt`). Ham veri `s3://ham/satis/tarih=YYYY-MM-DD/parca-<hex>.jsonl` düzeninde, gün başına 1 nesne: 14 nesne, toplam 462.961.210 bayt (`kanit/depolama_olcum.txt`, `kanit/s3_ham_duzen.txt`). `tarih=` Hive tarzı klasör adıdır; Spark ve DuckDB bunu sütun yapar ve `tarih = …` filtresinde diğer günlerin dosyalarını hiç açmaz (bölüm budama).

### 5.2 JSON ile Parquet (Z2)

Aynı 3.000.000 ham satır, karşılaştırma adil olsun diye **temizlenmeden** ve elle verilen şemayla okunup `tarih`'e bölümlü Parquet olarak üç kodekle yazıldı (`is/depolama_olcum.py`). Her yazma 1 kez, her sorgu 3 kez ölçüldü; sorgular her biçimde aynı sonucu verdi.

*Tablo 5.1 – Biçim ve kodek karşılaştırması, 3.000.000 satır (`kanit/depolama_olcum.txt`, `olcumler.csv` satır 12–34)*

| Biçim | Boyut | Olay başına | JSON'a göre | Yazma | S1 ortalama (tam tarama) | S2 ortalama (1 gün × 1 mağaza) |
|---|---|---|---|---|---|---|
| JSON (JSONL) | 462.961.210 B | 154,33 B | 1× | — | 0,79 sn | 0,10 sn |
| Parquet snappy | 55.434.184 B | 18,48 B | 8,35× küçük | 5,6 sn ¹ | 0,26 sn | 0,06 sn |
| **Parquet zstd** | **29.785.987 B** | **9,93 B** | **15,54× küçük** | 2,4 sn | **0,14 sn** | **0,04 sn** |
| Parquet gzip | 34.078.357 B | 11,36 B | 13,59× küçük | 2,8 sn | 0,17 sn | 0,06 sn |

¹ İlk yazılan snappy'dir; JVM ısınması bu süreye girer. JSON'da şema çıkarımı tek başına 1,05 sn sürdü, çıkarım + S1 toplamı 1,81 sn oldu; bu yüzden şemayı elle veriyoruz.

**Neden hızlı?** S1'in fiziksel planında (`kanit/explain-0-format.txt`) `ReadSchema` 7 sütundan yalnızca 4'ünü okuyor (sütunlu biçim) ve `PushedFilters: [EqualTo(tur,satis)]` filtresi okuyucuya itiliyor. S2'de buna `PartitionFilters: (tarih = 2026-11-12)` ekleniyor: 14 günün yalnızca 1'i okunuyor. JSON'da filtre itilse bile her satır yine ayrıştırılmak zorunda.

**Karar: Parquet + zstd.** En küçük (snappy'nin yaklaşık yarısı) ve en hızlı sorgu; tam taramada JSON'dan 5,6 kat hızlı (hesap: 0,79 / 0,14). Ölçek küçük (463 MB, ağ yok) olduğu için mutlak süreler değil **oranlar** anlamlı. 1× ölçekte 1095 günlük veri zstd ile 37,6 GB (hesap, §4).

### 5.3 Nesne deposunda dosya düzeni ve küçük dosya sorunu (Z4)

*Tablo 5.2 – Aynı 3.000.000 satır, farklı bölümleme sütunları, Parquet zstd (`kanit/bolumleme_olcum.txt`, `olcumler.csv` satır 61–80; her biri 1 kez)*

| Bölümleme | Dosya | Toplam | Ortalama dosya | Yazma |
|---|---|---|---|---|
| `tarih` | **14** | 30.497.305 B | 2.178.379 B | 4,5 sn |
| `magaza_id` | 294 | 36.935.439 B | 125.631 B | 8,6 sn |
| `tarih, magaza_id` | 294 | 36.744.403 B | 124.981 B | 5,3 sn |
| `urun_id` | **7.014** | 49.724.654 B | **7.089 B** | **68,7 sn** |
| `urun_id` + önce `repartition("urun_id")` | 501 | 35.369.421 B | 70.598 B | 7,5 sn |

- `urun_id` ile bölümlemek **küçük dosya sorunu** yaratıyor: 14 okuma görevinin her biri gördüğü her ürün için ayrı dosya yazıyor (14 × ~500). Ortalama dosya 7 kB'a iniyor, toplam boyut %63 büyüyor (hesap: 49,7 / 30,5 MB), yazma 15 kat uzuyor (hesap: 68,7 / 4,5 sn).
- **Karar: toplu tablolar `tarih`'e göre bölümlenir.** Sorgular çoğunlukla tarihle filtreliyor, dosya sayısı az kalıyor ve 1095 günlük saklama tarih bölümlerini silerek uygulanabiliyor. `magaza_id` ve `urun_id` sütun olarak kalıyor; Parquet istatistikleri onlar için de filtre itmeyi çalıştırıyor.
- **Nesne listeleme maliyeti.** Spark bir S3 önekindeki dosyaları keşfederken nesne deposuna listeleme istekleri gönderir. Sonuçlar sayfalara bölündükçe ek ağ gidiş gelişleri oluşur. HDFS'te dizin bilgisi NameNode'dan alınır. Bu projede ürün bazlı düzende listelenecek 7.014 dosya, tarih düzeninde 14 dosya var (Tablo 5.2). Geniş bir taramada daha fazla nesne keşfetmek ve dosya bilgisini toplamak Spark'ın sorgu öncesi hazırlığını uzatabilir. Tarih bölümlerine daraltılan okumada yalnızca ilgili önekler listelenebilir. Bu projede listeleme süresi ayrı ölçülmedi.

- **Nesne deposunda atomik "rename" yok.** Spark dosya sisteminde işi geçici klasöre yazıp yeniden adlandırarak bitirir; S3'te rename = kopyala + sil. §5.4 bunun sonucunu ölçüyor.

### 5.4 Delta Lake (Z7)

Delta tablosu sıradan Parquet dosyaları + `_delta_log/000…N.json` işlem günlüğünden oluşur; her commit hangi dosyaların tabloya **ait olduğunu** yazar (`spark-defaults.conf`: `delta-spark_2.12:3.2.1`). Kaynak, temiz satış verisi: 2.991.041 satır.

- **İkinci yazma (yeni gün):** Sürüm 0 son gün hariç 2.808.632 satır, sürüm 1 (`append` 2026-11-18) 2.991.041 satır. Fark 182.409 satır, kaynaktaki o günün satır sayısıyla aynı; `versionAsOf 0` ve `timestampAsOf` aynı sürümü okudu (`kanit/delta_yeni_gun.txt`).
- **Hatalı yüklemenin geri alınması:** Son gün yanlışlıkla iki kez eklendi → sürüm 1: 3.173.450 satır. `RESTORE TO VERSION AS OF 0` → sürüm 2: 2.991.041 satır. RESTORE geçmişi silmiyor, yeni sürüm ekliyor (`kanit/delta_surumler.txt`).
- **Ana tablonun geçmişi:** `DESCRIBE HISTORY` ile 9 sürüm; sürüm 0 kitin özgün iskeletiyle 2.994.123 satır, 1–8 geliştirilmiş işle 2.991.041 satır (`kanit/delta_gecmis.txt`).

**Yarıda kesilen yazma deneyi (`analiz/kesme_deneyi.sh`).** İki hedefe önce aynı temiz veri tam yazıldı (2.991.041 satır, 38 dosya). Sonra her hedefte temiz veri × 6 ile **overwrite** başlatıldı ve hedefte en az 20 yeni dosya görünür görünmez Spark süreci `kill -9` ile öldürüldü (başlatma → kesme: Delta 13 sn, Parquet 12 sn). Yeni bir Spark oturumu iki hedefi okudu.

*Tablo 5.3 – Kesme deneyi sonucu (`kanit/kesme_deneyi_delta.txt`, `kanit/kesme_deneyi_parquet.txt`, `olcumler.csv` satır 198–201)*

| | Delta (`tablolar/satis_kesme`) | Düz Parquet (`islenmis/satis_kesme_pq/`) |
|---|---|---|
| Okuma | ✅ 2.991.041 satır, kesmeden önceki tam sürüm | ❌ `UNABLE_TO_INFER_SCHEMA` |
| Günlük / işaret | Yalnızca sürüm 0; yeni commit yok | `_SUCCESS` yok |
| Dosyalar | 76 dosya; güncel sürüm bunların 38'ini kullanıyor, 38'i yetim (`VACUUM DRY RUN` aynı 38'i listeledi) | 103 dosyanın hepsi `_temporary/` altında; kalıcı `.parquet`: 0 |
| Eski veri | **Korundu** | **Kayboldu**: overwrite önce eskiyi sildi |

**Yorum.** Düz Parquet'te overwrite önce hedefi boşaltıyor, yeniyi `_temporary/`'ye yazıyor ve iş bitince taşıyor; iş ortada ölünce klasörde ne eski ne yeni veri kaldı. Delta'da yeni dosyalar yazıldı ama commit dosyası yazılmadığı için tabloya ait değiller; okuyucu yalnızca son commit'in listelediği dosyaları görüyor. Bedeli S3'te yetim dosyalar; `VACUUM` (varsayılan bekleme 7 gün) ile temizlenir.

**Kısıtlar.** (1) S3'te Delta varsayılan olarak tek sürücü yazıcı varsayar (`S3SingleDriverLogStore`); akış ve toplu iş aynı tabloya aynı anda yazacaksa çok kümeli LogStore gerekir — **denemedik**. (2) Delta yazımları kodek belirtilmediği için snappy; zstd yalnızca Parquet çıktısına uygulandı. (3) Ana tabloda VACUUM çalıştırmadık; eski sürümler yer kaplıyor.

> **Sınır:** Aynı Delta tablosuna eşzamanlı iki yazıcı (çok kümeli LogStore) denenmedi. Bizim düzenimizde her tabloya tek iş yazıyor (akış ve toplu tablolar ayrı), bu yüzden tek sürücü varsayımı yetiyor.

---

## 6. Bölümleme, çoğaltma ve tutarlılık (Z3)

### 6.1 Bölümleme adayları ve sıcak nokta

"En dolu ÷ ortalama": veri 8 kovaya dağıtılınca en kalabalık kovanın ortalamanın kaç katı olduğu (1,00 = kusursuz denge).

*Tablo 6.1 – Bölümleme adayları, 3.000.000 satır, `pmod(hash, 8)` (`kanit/bolumleme_olcum.txt`, `olcumler.csv` satır 35–52)*

| Aday | Farklı anahtar | En büyük anahtarın payı | En dolu ÷ ortalama |
|---|---|---|---|
| `tarih` | 14 | %10,37 | 3,02 |
| `magaza_id` | 21 ¹ | %10,73 | 1,72 |
| `urun_id` | 501 ¹ | **%20,11** (ürün 1) | 2,16 |
| `tur` | 4 ¹ | %89,95 | 7,52 |
| `(magaza_id, urun_id)` | 10.245 | %2,16 | 1,38 |
| `(tarih, magaza_id)` | 294 | %1,12 | **1,15** |

¹ `null` dahil (kirli kayıtlar).

- **Sıcak nokta:** Ürün 1 verinin beşte biri. Kafka anahtarı `urun_id` olduğu ve librdkafka CRC32 bölümleyicisi kullandığı için (50 gerçek mesajda 50/50 eşleşme, `kanit/bolumleme_olcum.txt`) ürün 1'in bütün olayları tek bölüme gider. Bölüm sayısını artırmak bunu çözmez.
- **Tuzlama:** `urun_id` + tuz N = 8 ile oran 1,00'e, yalnızca ürün 1–3 tuzlanınca 1,18'e iniyor; bileşik `(urun_id, magaza_id)` 1,15. Bedeli: iki aşamalı toplama (düz `groupBy` 0,35 sn, tuzlu 0,40 sn, aynı sonuç; bu ölçekte hızlandırmıyor) ve akışta **ürün başına sıra garantisinin kaybı**.
- **Karar:** S3/Delta için `tarih`; Kafka için `urun_id` (ürün başına sıra korunur, sıcak nokta bilerek kabul edildi, §8.1); Spark'ta gerekirse sıcak ürünlerde tuzlama.

### 6.2 Çoğaltma

Kitte her bileşen **tek kopya** (Tablo 3.3). Üretim önerisi: Kafka RF 3 + `min.insync.replicas=2` + `acks=all`; MongoDB 3 üyeli replica set + `writeConcern: majority`; ES replika ≥ 1; S3 çoğaltmalı ya da silme kodlamalı. 1095 günlük saklama, tek diskte tek kopyayla güvenceye alınamaz: 1× ölçekte 3 kopya 1,75 TB (hesap, §4).

### 6.3 CAP ve PACELC

Bu bölüm bir ölçüm değil, yapılandırmaya ve resmi belgelere dayalı akıl yürütmedir. Ağ bölünmesi kitte **denenmedi** (§11, "Denenmeyenler").

*Tablo 6.2 – Bileşen başına CAP / PACELC seçimi (üretim yapılandırmasıyla)*

| Bileşen (önerilen ayar) | Bölünmede (P → A mı C mi?) | Bölünme yokken (E → L mi C mi?) | Gerekçe |
|---|---|---|---|
| Kafka (`acks=all`, RF 3, `min.insync.replicas=2`) | **C**: eşzamanlı kopya sayısı 2'nin altına düşerse yazma reddedilir | **C**: lider, ISR'deki kopyalar onaylamadan yanıt vermez; gecikme ödenir | Kafka belgeleri, "Replication" |
| MongoDB (`writeConcern: majority`, `primary` okuma) | **C**: azınlık tarafında birincil kalmaz, yazı kabul edilmez | **C**: çoğunluk onayı beklenir | MongoDB "Write Concern" |
| MongoDB, `secondaryPreferred` okuma ile | **A** (okuma): eski veri dönebilir | **L** | Pano okumaları için kabul edilebilir |
| Elasticsearch (replika ≥ 1) | **C**: ana düğüm seçimi çoğunluk ister | Yazma **C** (kopyalara yazılır); okuma görünürlüğü **L** (`refresh_interval` 5 sn) | ES “Reading and Writing documents” (Kaynakça [19]) |
| S3 (SeaweedFS) | Kitte tek düğüm: bölünmede erişilemez. Çoğaltmalı kurulumda davranış yapılandırmaya bağlı — **incelenmedi** | — | — |
| Delta Lake | Altındaki S3'ün garantisini devralır; tek yazıcıda commit atomik | **C** (okuyucu yalnızca commit edilmiş sürümü görür) | Delta "Storage configuration" |

**Sistem düzeyinde seçim:** Stok ve kesin ciro (para, muhasebe) için **tutarlılık** seçilir: bölünmede yazma durur, dönünce checkpoint'ten devam edilir (Z11-A'da ölçülen davranış). Pano ise **erişilebilirlik** tarafında durur: eski değeri gösterir, `guncelleme_zamani` bunu belli eder.

### 6.4 Tekrarlar ve idempotentlik

Ham toplu veride 5.877 birebir tekrar (%0,196) ve 6.205 kirli satır (%0,207) var; her tekrar tam 2 kez geçiyor ve üreticinin raporladığı sayıyla aynı (`kanit/kirli_tekrar_sayim.txt`). Tekrar ayıklanmazsa adet, ciro ve stok azalışı iki kez sayılır.

Sistemin "en az bir kez" teslimi "etkin tam bir kez" sonuca şu üç katmanla çevriliyor:

1. **Ayıklama:** toplu hatta `dropDuplicates()`, akışta `olay_id = SHA-256(değer baytları)` ile `dropDuplicatesWithinWatermark` (§8.3).
2. **Anahtarla yazma:** Delta'ya MERGE (`olay_id`, `urun_id`, `(magaza_id, saat)`), MongoDB'ye `_id` ile replace, ES'e sabit `_id` ile bulk index. Aynı yığın yeniden yazılırsa sonuç değişmez.
3. **Mutlak değer:** Stok ve ciro "3 azalt" gibi artırımlı değil, mutlak değer olarak yazılıyor.

`siparis_id` tek başına anahtar olamaz: her üretici çalıştırmasında `S000000001`'den başlıyor; akış konusunda 19.174 `siparis_id` birden çok farklı olayda geçiyor (`kanit/veri_kalitesi_sayim.txt`). Üretimde kaynağın küresel tekil bir olay kimliği (UUID) göndermesi gerekir.

---

## 7. Toplu iş hattı (Z5)

### 7.1 Hat ve temizleme

`is/toplu_is.py` (kitin iskeletinden geliştirildi; özgün hâli `kanit/toplu_is_kit_orijinal.py.txt`): ham JSON elle şemayla okunur → tekrar ayıklanır → zorunlu alanı eksik kayıtlar karantinaya ayrılır → eksik `birim_fiyat` ürünün sabit fiyatıyla doldurulur → Parquet zstd (`s3a://islenmis/satis/`, `tarih`'e bölümlü) ve Delta (`s3a://tablolar/satis`) yazılır → yedi analiz (A1–A7) hesaplanır. Boyut tabloları (`urunler` 500, `magazalar` 20, başlangıç stoku 500 satır) elle şemayla okunur; CSV başlıkları `assert` ile denetlenir.

*Tablo 7.1 – Temizleme sayıları, 6 çalıştırmanın hepsinde aynı (`kanit/toplu_is_calisma.txt`, `olcumler.csv` satır 88–92)*

| Adım | Satır |
|---|---|
| Ham | 3.000.000 |
| Birebir tekrar (atıldı) | 5.877 |
| Karantina (`olay_zamani`, `urun_id`, `tur`, `adet` boş ya da `tur` geçersiz) | 3.082 |
| **Temiz** | **2.991.041** |
| `birim_fiyat` dolduruldu / `magaza_id` boş ama tutuldu | 1.015 / 1.061 |

Betik `ham = temiz + tekrar + karantina` eşitliğini `assert` ile doğruluyor. Sonuçlar DuckDB ile bağımsız yazılmış ayrı bir kodla yeniden hesaplandı: **6 / 6 kontrol eşleşti** (`kanit/capraz_dogrulama.txt`).

### 7.2 Analizlerin sonuçları

- **Toplu-1 (A1, A5):** En çok satan ürün 1 (elektronik, marka-02): 1.623.645 adet, 1.691.529.597,45 TL ciro; ikinci ürün 750.905 adet. En yüksek cirolu kategori elektronik: 2.909.741.894,05 TL ciro, 938.548.891,36 TL brüt kâr (`analiz/cikti/a1_…csv`, `a5_…csv`).
- **Toplu-2 (A2, A4):** Genel iade oranı (iade adet / satılan adet) %4,44; mağazalar %4,31 (mağaza 18) ile %4,56 (mağaza 15) arasında (`a4_magaza_iade_orani.csv`).
- **A3:** En yüksek net ciro mağaza 13 (Eskişehir) 966.580.501,36 TL ve mağaza 10 (İzmir) 963.788.007,43 TL; bunlar grubun "büyük mağaza" ayarından geliyor (`araclar/grup.py`).
- **A6:** Satış yalnızca 09:00–22:59 (Türkiye saati); en yoğun saat 19:00, en yoğun gün Cuma (`a6_*.csv`).
- **A7:** 14 günün sonunda en düşük stok ürün 427'de 1.181 adet; hiçbir ürün eksiye düşmüyor.

### 7.3 Fiziksel plan ve shuffle

`kanit/explain-1.txt` (A5 kategori sorgusu: filter + join + groupBy + orderBy). Exchange = shuffle, yani verinin bölümler arasında yeniden dağıtılması.

*Tablo 7.2 – A5 planındaki Exchange düğümleri (`kanit/explain-1.txt`, `kanit/spark-ui-stage15-ozet.txt`)*

| Düğüm | Neden var? |
|---|---|
| `Exchange hashpartitioning(<7 sütun>, 8)` — shuffle 1 | `dropDuplicates()` aynı satırları aynı bölüme toplamak için tüm sütunların karmasını kullanıyor. Spark UI'da bu aşama 84,8 MiB shuffle yazdı (`kanit/spark-ui-stage-detay.png`) |
| `Exchange hashpartitioning(urun_id, 8)` — shuffle 2 | Eksik fiyatı doldurmak için `groupBy(urun_id).max(birim_fiyat)` |
| `BroadcastExchange` → `BroadcastHashJoin` (×2) | 500 satırlık fiyat tablosu (kodda `F.broadcast`) ve `urunler.csv` (Spark kendiliğinden, eşik 10 MB) yayınlanıyor; büyük taraf karıştırılmıyor. Planda SortMergeJoin yok |
| `HashAggregate` → `Exchange hashpartitioning(kategori, 8)` — shuffle 3 | Kısmi toplama sayesinde milyonlarca satır yerine 64 satır taşınıyor |
| `Exchange rangepartitioning(ciro DESC, 8)` — shuffle 4 | `orderBy` için genel sıralama |

**Okuma planı.** `explain-1.txt` içindeki A5 JSON taramasında `PushedFilters`, olay zamanı, ürün, tür ve adet için boş değer kontrollerini ve geçerli tür kümesini okuyucuya iletir. Fiyat dalına ayrıca `IsNotNull(birim_fiyat)` gider. O dalın `ReadSchema` satırı yalnızca olay zamanı, ürün, adet, fiyat ve türü gösterir. Sipariş ve mağaza kimliği bu dalda okunmaz. Aynı kategoriye ait kısmi toplamlar farklı bölümlerde olduğundan tek doğru toplam için yeniden dağıtım gerekir. Küçük boyut tablolarını yayınlamak, birleştirmenin büyük tarafındaki shuffle'ı önler.

### 7.4 Performans iyileştirmesi: önbellek

Temiz veri 7 analizde, birkaç sayımda ve 2 yazmada kullanılıyor; önbellek yoksa Spark her eylemde ham JSON'u S3'ten yeniden okuyup tekrar ayıklama shuffle'ını yeniden yapıyor. Tek değişen `--onbellek` bayrağı.

*Tablo 7.3 – Önbellek etkisi, işin tamamı, 3 çalıştırma (`kanit/performans.txt`, `olcumler.csv` satır 151–152)*

| Sürüm | 1. | 2. | 3. | Ortalama |
|---|---|---|---|---|
| Önbellek kapalı | 102,7 sn | 101,2 sn | 96,5 sn | **100,1 sn** |
| Önbellek açık | 29,0 sn | 28,8 sn | 33,0 sn | **30,3 sn** |

**3,31 kat hızlanma** (hesap: 100,1 / 30,3). Bedeli: önbellekte 103.470.216 bayt bellek (`kanit/spark-ui-stage15-ozet.txt`); 1 GB'lık sürücüde sorun çıkmadı. Join stratejisi ayrıca ölçülmedi, çünkü yayın join'i zaten her yerde kullanılıyor.

### 7.5 Spark UI gözlemi

![Şekil 7.1 – Spark UI, aşamalar listesi (önbellek açık)](../kanit/spark-ui-stages.png)

*Şekil 7.1 – Spark UI "Stages" sayfası (`kanit/spark-ui-stages.png`; diğer görüntüler `kanit/spark-ui-*.png`).*

Spark UI'a göre işte 115 aşama tamamlandı, 135 aşama atlandı (sonucu önceden hesaplanmış shuffle'lar; `kanit/spark-ui-stages.png`). En ağır aşama 15 (önbelleği dolduran sayım): 14 görev, her biri bir günün JSON dosyası; görev süresi en az 1.065 ms, medyan 1.294 ms, en çok 2.350 ms (`kanit/spark-ui-stage15-ozet.txt`). Uzun görevler Cuma dosyaları; bu görevlerin her birinde 6,3 MiB diske taşma (spill) oldu (`kanit/spark-ui-stage-detay.png`). Aşama içi dengesizliğin sebebi **günlerin boyut farkı** (grubun gün ağırlığı Cuma 1,7, Pazartesi 0,9). 10 çekirdekte 14 görev iki dalgada çalıştığı için en büyük dosyalar aşamanın süresini belirliyor.

**Kit iskeletinde düzeltilen hata:** İskelet "en büyük anahtarın payı"nı payı son 3 günden, paydayı tüm tablodan alarak %3,6 yazıyordu; doğru değer %20,11.

---

## 8. Akış hattı (Z8)

Kodlar: `is/akis_iskelet.py` (kit iskeletinden; özgün hâli `kanit/akis_iskelet_kit_orijinal.py.txt`), `is/stok_guncelle.py` (`foreachBatch` yazımları), `is/akis_dogrula.py` (Kafka'yı toplu okuyup doğru cevabı hesaplar ve tablolarla karşılaştırır). Bütün ölçümler 2026-11-20.

### 8.1 Kafka konusu: 6 bölüm, anahtar `urun_id`

Tepe (320 olay/sn) ve 2× tepe (640 olay/sn) 60'ar sn üretildi: tüketici grubu gecikmesi her iki hızda da 0 mesaj. Tek tüketicinin en yüksek okuma hızı 3 bölümde 17.945,9, 6 bölümde 18.024,4 mesaj/sn (`kanit/kafka_olcum_p3.txt`, `kanit/kafka_olcum_p6.txt`). Yani bölüm sayısını hacim belirlemiyor.

Ürün 1 mesajların %20,17'si. Gerçek ölçümle tutan `CRC32 mod N` benzetimine göre en dolu bölümün payı 3 bölümde %41,21, 6 bölümde %27,59 (`kanit/kafka_bolum_benzetim_p6.txt`). **Karar: 6 bölüm.** Spark bölüm başına 1 görev açar ve 6 görev 10 çekirdeğe sığar. En dolu bölüm %41'den %28'e iner. Bölüm sayısı sonradan artırılırsa `CRC32 mod N` değişir ve aynı ürünün sırası geçiş anında bozulur; bu yüzden baştan pay bıraktık.

**Üretici onayı ve tekrar denemesi.** `acks=all` ile Kafka lideri eşzamanlı kopyaların onayını bekler. Yavaş kopyalar yazma gecikmesini artırabilir ve asgari eşzamanlı kopya sayısı sağlanmazsa yazma reddedilir. Yerel RF 1 düzeninde onaya tek broker katılır. İdempotent üretici, aynı gönderim yeniden denendiğinde üretici kimliği ve sıra numarasıyla kopya yazılmasını önler. Bu, uygulamanın ayrı gönderim olarak yolladığı birebir kayıtları kapsamaz. Bunları Spark ayıklar. Bir satışın kaybolması veya iki kez sayılması stok sonucunu bozduğu için dayanıklılık önceliklidir. Alternatif `acks=1` bu projede ölçülmedi.

### 8.2 Şema ve kurallar

Alanlar: `olay_zamani` (ISO, ms, UTC), `siparis_id`, `magaza_id`, `urun_id`, `adet`, `birim_fiyat`, `tur`; Kafka'dan ayrıca `timestamp` → `islem_zamani`. Stok hareketi: `satis` → −adet, `iade` ve `stok_girisi` → +adet. Zorunlu alan kuralı toplu hatla aynı; ihlal eden olay Delta `akis_karantina` tablosuna ham değeri ve nedeniyle yazılır. `magaza_id` ya da `birim_fiyat` boşsa olay stoka girer, ciroya girmez.

### 8.3 Tekrar ayıklama

`olay_id = SHA-256(Kafka değer baytları)`, operatör `withWatermark("islem_zamani", "5 minutes").dropDuplicatesWithinWatermark(["olay_id"])`. Üretici kopyayı aynı baytlarla gönderdiği için iki kopyanın özeti aynı. Watermark **Kafka zamanında**: kopya Kafka'ya milisaniyeler içinde girer; olay zamanında olsaydı 30 dk geç gelen olaylar stoktan da atılırdı.

- İki ayrı üretici çalıştırmasında aynı `siparis_id`'li 14.997 olayın 14.997'sinde `olay_zamani` dışındaki bütün alanlar aynı çıktı (`kanit/uretici_tekrarlanabilirlik.txt`). Bu yüzden ne `siparis_id` ne de "`siparis_id` hariç içerik" güvenli bir anahtar.
- Ayıklanan kopya sayısı Kafka'daki fazladan kopya sayısına her deneyde birebir eşit (wm05'te 32/32, wm30'da 27/27, tepede 106/106); stok ayıklaması **0** geç olay attı.
- Ayıklanmasaydı tepe deneyinde 51 ürünün stoğu yanlış çıkardı: toplam fark 631 adet, en büyük fark ürün 5'te +194 (`kanit/tekrar-etkisi.txt`).

### 8.4 Watermark ve pencere: ciro için W = 25 dk

Ciro mağaza başına `olay_zamani` üzerinde 1 saatlik sabit pencere (`net = brüt − iade`, toplu hatla aynı tanım). Kart: olayların %5'i en fazla 30 dk geç, atılan ≤ %1. Üreticide gecikme 30 sn … 30 dk arasında düzgün dağıldığı için atılan ≈ %5 × (30 − W) / 29,5 (hesap) → W ≥ ~24 dk. **W = 25 dk** seçildi ve deneyle sınandı: 50 olay/sn × 300 sn (15.000 olay), aynı uygulamada aynı veriyi W = 25 dk ve kitin varsayılanı W = 2 dk ile işleyen iki sorgu. "Atılan" = `numRowsDroppedByWatermark` toplamı.

*Tablo 8.1 – Watermark deneyi (`kanit/watermark-deneyi.csv`, `olcumler.csv` satır 210–213)*

| Geç oranı | W | Ciroya uygun tekil olay | Watermark dışı atılan | Oran | Kart (≤ %1) |
|---|---|---|---|---|---|
| %5 (kart) | **25 dk** | 14.109 | 85 | **%0,60** | ✅ |
| %5 | 2 dk | 14.109 | 590 | %4,18 | ❌ |
| %30 | 25 dk | 14.087 | 517 | %3,67 | ❌ |
| %30 | 2 dk | 14.087 | 3.475 | %24,67 | ❌ |

**120 sn uyarı şartı ile W = 25 dk çelişiyor; ödünü şöyle verdik:**

*Tablo 8.2 – Çıktılar ve ne zaman çıktıkları*

| Çıktı | Ne zaman | Ölçüm |
|---|---|---|
| Stok, kritik stok (Akış-1) | Her tetikte (30 sn); olay zamanı watermark'ına bağlı değil | Tepe yükte (320 olay/sn × 180 sn) son olayın Kafka'ya girişinden `stok_canli` yazımına: medyan 10,8 sn, p95 26,3 sn, p99 32,3 sn, en çok **37,0 sn**; yığının ilk olayı için +30 sn tetik → **< 120 sn** (`analiz/cikti/tepe_gecikme.txt`) |
| Saatlik ciro, geçici (update) | Her tetikte; geç olay gelince düzelir | Pano bunu kullanır (`kesin = false`) |
| Saatlik ciro, kesin (append) | Pencere bitişinden W = 25 dk sonra | Rapor ve muhasebe bunu kullanır |

Ciro için **120 sn hedefi erken yayımlanan geçici değer** içindir. Geç olay geldikçe bu değer güncellenir. **Kesin saatlik ciro** ancak saatlik pencereyi watermark kapattığında yayımlanır. Bu sonuç için 120 sn garantisi verilemez. Stok uyarısı ciro penceresinin kapanmasını beklemez. Daha kısa W kesin değeri öne çekerdi ama kayıp sınırı aşılırdı (2 dk → %4,18). Tepe yükte stok yığını medyan 13,8 sn, en çok 17,7 sn sürdü; kayıp 0, iki kez 0, stok farkı 0 ürün (`analiz/cikti/tepe_dogrula_1.txt`).

### 8.5 Stok mantığı

`guncel_stok = baslangic_stok + Σ hareket` (açılış stoğu `s3a://ham/satis_baslangic_stok.csv`, 500 ürün); `startingOffsets = earliest`, çünkü stok açılıştan bu yana tüm hareketleri toplamalı. Kritik eşik 20 adet (kartta yok, **grup kararı**: en küçük başlangıç stoku 50 adet). Toplu hattın dönem sonu stoğunu açılış alıp Kafka'yı o andan okumak, Kafka saklama süresi (7 gün) dönemi kapsamadığında gerekir; bu eşleştirme kitte **yapılmadı**.

> **Sınır:** Toplu hattın kesim anı ile Kafka offset'inin eşleştirilmesi yapılmadı. Bu kitte gerekmiyor: akış açılış stoğundan başlıyor ve Kafka'da dönemin tamamı duruyor. Kafka saklama süresinden (7 gün) uzun bir dönemde gerekir.

### 8.6 Çıktılar, checkpoint ve idempotent yazma

Her sorgu ayrı checkpoint kullanır (`s3a://islenmis/_checkpoint/<sorgu>/`).

*Tablo 8.3 – Sorgular ve neden idempotent oldukları*

| Sorgu | Kip | Hedef | Yazma |
|---|---|---|---|
| `karantina`, `defter` | append | Delta `akis_karantina`, `stok_hareketleri` | MERGE `olay_id`, yoksa ekle |
| `stok` | update | Delta `stok_canli` + Mongo `stok_canli`, `kritik_stok` | MERGE `urun_id` / replace `_id`, mutlak değer |
| `ciro_gecici` | update | Delta `…_gecici` + Mongo `magaza_saatlik_ciro` | MERGE / replace, `_id` = mağaza + saat |
| `ciro_kesin` | append | Delta `magaza_saatlik_ciro` | MERGE (`magaza_id`, `saat`), yoksa ekle |

Deneylerde bulunup düzeltilen iki hata: (1) `foreachBatch` yığını kullanmazsa Spark yığını hiç çalıştırmıyor (offset'ler ilerledi, `numInputRows = 0`); (2) Delta'nın akış append'i yalnızca checkpoint'le korunuyor — yeni checkpoint'le yeniden işletmede karantina 18 → 36 satıra çıktı. MERGE'e geçince tepe deneyinde 55 → 55 kaldı (`kanit/yeniden-baslatma-deneyi.txt`).

**Yeniden başlatma deneyi:** Üretici çalışırken akış işi `kill -9` ile öldürüldü; o anda yarıda kalmış yığınlar vardı (defter 15, stok 13). İş aynı checkpoint'le döndü ve yarıda kalan yığınları aynı offset aralığıyla yeniden çalıştırdı. 18.036 Kafka mesajı / 17.982 geçerli tekil olay; defterde iki kez 0, kayıp 0; toplam stok doğru = defter = akış = 132.621. MongoDB'ye aynı veri yeni checkpoint'le ikinci kez yazıldı: 449 + 1 + 40 belgenin değeri değişen **0**; stok, Kafka'dan hesaplanan doğru stoğa eşit (80.548, `analiz/cikti/mongo_dogrula_2.txt`).

*Tablo 8.4 – Teslim garantisi (ölçüme dayalı)*

| Bölüm | Garanti |
|---|---|
| Üretici → Kafka | En az bir kez + idempotent üretici; üreticinin bilerek gönderdiği kopyalar ayrı mesaj |
| Kafka → Spark | En az bir kez (checkpoint'teki offset'ten yeniden okuma) |
| Spark → Delta / MongoDB | **Etkin tam bir kez**: en az bir kez okuma + anahtarla MERGE/replace + mutlak değer. MongoDB yazması atomik değil: yarıda kesilen yığında bazı belgeler eski kalabilir, yığın yeniden çalışınca tamamlanır |
| Konsol uyarı satırı | En az bir kez (yığın yeniden çalışınca tekrar basılabilir) |
| Uçtan uca ciro | Kesin ciro watermark dışı kalan olayları içermez (kart koşulunda %0,60): bilinçli kayıp |

---

## 9. Servis deposu ve pano (Z6, Z9)

### 9.1 MongoDB servis deposu (Z6)

Kitin `servis` profili: MongoDB 7.0.48, tek düğüm, replica set yok (`kanit/mongodb_kurulum.txt`). Toplu sonuçlar `is/mongodb_yukle.py` ile, akış sonuçları Spark'tan yazılıyor (§8.6).

**Erişim deseni ve model.** Sorgular anahtarla tek belge okuma (tek ürün stoğu, tek mağaza) ile küçük sıralı listelerdir (kritik stok, mağaza cirosu, en çok satan 10). Kullanıcı ve sıklık kartta yok; grubun varsayımı olarak `docs/mongodb_modeli.md` §1'de yazılı.

*Tablo 9.0 · Servis erişim deseni. Kullanıcı ve sıklık proje varsayımıdır. Tüm satırlar için kartın sınırı p99 ≤ 200 ms.*

| Sorgu | Kim kullanır [varsayım] | Sıklık [varsayım] | Koleksiyon / indeks |
|---|---|---|---|
| (a) Kritik stok eşiğinin altındaki ürünler | Mağaza / depo panosu | Her 10–30 sn'de bir | `stok` · `{guncel_stok: 1}` |
| (b) Tek ürünün güncel stoğu | Satış noktası, sipariş ekranı | Çok sık (her satışta) | `stok` · `_id` |
| (c) Mağaza bazlı ciro (sıralı liste / tek mağaza) | Yönetim panosu | Dakikada bir | `magaza_satis` · `{net_ciro: -1}`, `_id` |
| (d) En çok satan 10 ürün | Yönetim panosu | Dakikada bir | `urun_satis` · `{toplam_adet: -1}` |
| (e) Mağazanın saatlik cirosu | Pano (akış) | Her yeni pencerede | `magaza_saatlik_ciro` · `{magaza_id: 1, saat: 1}` benzersiz. Akış hattı (Z8) günceller |

- **Gömme:** Mağaza bilgisi (`sehir`, `metrekare`) `magaza_satis` içine gömüldü: 20 mağaza, bilgi neredeyse hiç değişmiyor, panoda ciroyla birlikte okunuyor. Bedeli: güncelleme anomalisi riski (düşük).
- **Referans + küçük özet:** Ürün bilgisi `urunler`'de; `stok` belgesine yalnızca `kategori, marka` özeti gömülü. Maliyet ve fiyat referansla (`$lookup`).
- **Ayrı koleksiyon:** Saatlik ciro mağaza belgesine dizi olarak gömülmedi; 1095 günde mağaza başına sınırsız büyüyen bir dizi oluşurdu (16 MB belge sınırı).

**İdempotent yükleme:** Her belge `_id` ile `ReplaceOne(upsert=True)`. Betik iki kez çalıştırıldı: ikinci çalıştırmada eklenen 0, koleksiyon boyları değişmedi (`kanit/mongodb_yukleme.txt`).

*Tablo 9.1 – Servis sorguları, her biri 20 ısıtma + 1000 çalıştırma (`kanit/mongodb_sorgular.txt`, `olcumler.csv` satır 162–193)*

| Sorgu | Plan | p50 | p99 |
|---|---|---|---|
| (a) Kritik stok `guncel_stok < 20` | IXSCAN → FETCH | 0,082 ms | 0,158 ms |
| (a′) Aynı koşul, indekssiz alan | COLLSCAN | 0,126 ms | 0,154 ms |
| (b) Tek ürün stoğu (`_id`) | IDHACK | 0,074 ms | 0,105 ms |
| (c) Mağaza cirosu, 20 mağaza sıralı | IXSCAN → FETCH | 0,097 ms | 0,117 ms |
| (d) En çok satan 10 ürün | IXSCAN → LIMIT | 0,086 ms | 0,107 ms |
| (e1) Stok + kategori, gömülü | IDHACK | 0,074 ms | 0,095 ms |
| (e2) Stok + kategori, `$lookup` | $match → $lookup | 0,093 ms | 0,121 ms |

**Neyi kanıtlıyor, neyi kanıtlamıyor?** Sorgular doğru indeksi kullanıyor ve en büyük p99 (0,158 ms) kartın 200 ms sınırının çok altında. Ama istemci ve sunucu aynı bilgisayarda (ağ yok), koleksiyonlar birkaç yüz belge ve bellekte, ölçüm sırasında yazma yükü yoktu. Bu boyutta indeksin etkisi de görünmüyor (a ile a′ neredeyse aynı).

**Yazma yükü altında (2026-12-08):** Akış işi aynı MongoDB sunucusuna yazarken aynı 8 sorgu 150'şer sn aralıksız çalıştırıldı (`is/yuk_altinda_olcum.py`, `kanit/yuk_altinda_olcum.txt`). Üretici 40 olay/sn iken en büyük p99 0,357 ms; tepe hızda (320 olay/sn) 0,414 ms. Sınırın yine çok altında; boştaki ölçümden (en büyük p99 0,158 ms) yüksek; en yavaş tek sorgu 19,408 ms. Akış ayrı bir veritabanına yazdı ve istemci aynı bilgisayardaydı.

> **Sınır:** Ağ üzerinden bağlanan istemciyle ölçülmedi; ağ gecikmesi bu sayılara eklenir.

**Neden MongoDB, shard anahtarı?** Farklı şekilli belgeler, ikincil indeksli aralık sorguları ve kitte hazır gelmesi. Redis tek anahtar okumada daha hızlı olurdu ama "eşiğin altındakiler" gibi sorgular için ek yapı ister; PostgreSQL bu boyutta yeterli olurdu (ölçülmedi). Shard gerekirse `stok` ve `urun_satis` için hashed `_id`; `olay_zamani` / `ObjectId` gibi monoton anahtarlar tek sıcak shard üretir. Ürün 1 sıcak noktası shard ile çözülmez, çünkü aynı anahtar hep aynı parçaya gider. 1× ölçekte shard gerekmiyor.

### 9.2 Elasticsearch + Kibana panosu (Z9)

**Akış:** `analiz/es_aktar.py` 30 sn'de bir MongoDB'yi (akış + toplu belgeler) ve Parquet'ten DuckDB ile hesapladığı mağaza × saat cirosunu okuyup 4 indekse (`satis_stok`, `satis_magaza_saatlik`, `satis_urun_ozet`, `satis_magaza_ozet`) `_id = <kaynak>|<anahtar>` ile bulk yazıyor. Aynı belge aynı `_id` ile üzerine yazıldığı için eşitleme kaç kez çalışırsa çalışsın belge sayısı değişmiyor (`kanit/es_aktarim.txt`, `kanit/es_canli_demo.txt`: 10 tur).

**Neden Kibana MongoDB'yi doğrudan okumuyor?** Kibana yalnızca ES okur. Ayrıca bu düzen işlem deposu ile pano yükünü ayırıyor: kaç pano açık olursa olsun MongoDB'ye 30 sn'de bir tek okuma gidiyor. ES türetilmiş bir izdüşüm; indeks silinse de `es_aktar.py` ile yeniden doluyor.

**Eşleme kararları:** `dynamic: strict` (yanlış alan adı sessizce yeni alan açamaz), 1 birincil bölüm ve 0 replika (tek düğüm; en büyük indeks 1,2 MB, `kanit/es_aktarim.txt`), `refresh_interval: 5s`, kimlik ve kategoriler `keyword`, para `double`, `guncel_stok` `long` (negatif olabilir), iki kaynak tek indekste `kaynak = toplu | akis` alanıyla ayrılıyor.

![Şekil 9.1 – "Satış ve Stok Takibi" panosu, son 3 gün, toplu + akış](../kanit/kibana-pano-tam.png)

*Şekil 9.1 – Kibana panosu (`kanit/kibana-pano-tam.png`; yalnızca akış filtresiyle: `kanit/kibana-pano-akis.png`). 8 görsel: toplam ciro, mağaza başına saatlik net ciro, kritik stoktaki ürünler ve sayısı, en çok satan / iade edilen 10 ürün, mağaza karşılaştırması, iade oranı (Vega-Lite).*

**Canlı demo (2026-11-20):** Akış işi, üretici (50 olay/sn × 240 sn = 12.000 olay) ve `es_aktar --dongu 30` (10 tur, hata 0) birlikte çalıştı. Akış belgeleri 449 → 500 (stok) ve 40 → 62 (saatlik ciro) oldu; toplu belgeler değişmedi. Görüntüden okunan toplam net ciro: toplu 9.005.700.755,29 TL, akış 210.310.294,92 TL; iade oranı toplu %4,44, akış %4,22; kritik ürün toplu 0, akış 53.

**Sınırlar:** Panodaki akış değeri en kötü yaklaşık 95 sn geride kalabilir (hesap: tetik 30 + eşitleme 30 + refresh 5 + Kibana yenileme 30 sn). ES ve Kibana demodan sonra birlikte yaklaşık 2,1 GiB bellek kullanıyordu (hesap: 1,425 GiB + 665,6 MiB, `kanit/es_kurulum.txt`); Docker'a ayrılan 7,75 GiB'ın dörtte birinden fazlası. Kaynakta silinen belge ES'te kalıyor. Vega paneli zaman seçicisini izlemiyor. Güvenlik kapalı (kitin yerel ayarı).

**Ölçüm (2026-12-08, canlı demo düzeni):** Spark akışı, ES, Kibana, üretici (40 → 320 olay/sn) ve 30 sn'lik eşitleme birlikte çalışırken:

- **Tepe bellek:** Aynı anda alınan örneklerin toplamı en çok 5,65 GiB; Docker'a ayrılan 7,75 GiB'ın %72,9'u. En büyükler Spark 1957,9 MiB, ES 1494,0 MiB, Kafka 831,7 MiB, Kibana 677,8 MiB (`kanit/canli_demo_bellek.txt`).
- **Olay → ES'te aranabilir:** Var olmayan 21 numaralı mağaza adına 6 işaret olayı gönderildi; ES'te en erken 13,1 sn, ortalama 47,5 sn, en geç 68,3 sn sonra göründü (`kanit/yuk_altinda_olcum.txt`). Kibana 30 sn'de bir yenilendiği için panoda en kötü ≈ 68,3 + 30 sn; yukarıdaki ~95 sn hesabına yakın.

---

## 10. Veri kalitesi ve bulgular (Z10)

### 10.1 Kirli veri: ne silindi, ne düzeltildi, ne ayrı tutuldu?

*Tablo 10.0 · Üreticinin dört veri kusuru. Örnekler `kanit/kusur_ornekleri.txt` dosyasından.*

| Kusur | Verideki örnek |
|---|---|
| Çarpık anahtar | Toplu örnekte `urun_id=1` olayların %20,08'ini oluşturdu. |
| Geç olay | `S000000049` Kafka'ya olay zamanından 1.215 sn sonra ulaştı. |
| Tekrar | `S000000318` aynı JSON içeriğiyle iki kez geldi. |
| Kirli kayıt | `S000006636` olayında `magaza_id` alanı yok. `S000010264` olayında alanın değeri null. |

Üretici üç kusuru bilerek ekliyor (`araclar/uretici.py` `kirlet()`): olayların %0,2'sinde `olay_zamani` dışındaki bir alan ya silinir ya `null` yapılır; %0,2'si aynı baytlarla iki kez gönderilir. Sayım ham metin üzerinden yapıldı, çünkü Spark ve DuckDB "alan yok" ile "alan null" farkını kaybeder (`analiz/veri_kalitesi.py`, `kanit/veri_kalitesi_sayim.txt`).

*Tablo 10.1 – Kusur ve karar (toplu: 3.000.000 satır; akış: Kafka `satislar`, 69.740 mesaj)*

| Kusur | Karar | Toplu | Akış | Neden |
|---|---|---|---|---|
| Birebir tekrar | **Silindi**, ilk kopya kalır | 5.877 | 140 | İletim hatası; sayılırsa stok ve ciro şişer |
| `olay_zamani`, `urun_id`, `tur`, `adet` boş/eksik ya da `tur` geçersiz | **Ayrı tutuldu** (karantina, ham değer + neden) | 3.082 | 69 | Tahmin edilemez; kaynaktan düzeltilebilsin diye saklanır |
| `birim_fiyat` boş/eksik | **Düzeltildi** (ürünün sabit fiyatı; akışta ciroya alınmadı) | 1.015 | 15 | Aynı ürüne birden çok fiyat: 0 ürün; doldurma bilgi uydurmaz |
| `magaza_id` boş/eksik | **Tutuldu**, mağaza analizlerinden hariç | 1.061 | 20 | Stok ve ürün analizi için geçerli |
| `siparis_id` boş/eksik | **Tutuldu** | 1.035 | 18 | Hiçbir analiz kullanmıyor |
| Akışta negatif stok | **Düzeltilmedi**, "kritik" olarak gösterildi | — | 53 kritik ürün, en düşük −199 | Sıfıra kırpmak hatayı saklardı |

Toplu hattın kuralı satır satır yeniden uygulandı ve gerçek tablolarla birebir aynı çıktı: 3.000.000 = 2.991.041 temiz + 5.877 tekrar + 3.082 karantina. Kirli 6.205 satır ile işlenen 6.193 satır arasındaki 12 fark (hesap: 3.082 + 1.015 + 1.061 + 1.035 = 6.193), hem kirli hem tekrar olan 12 satır (tekrar olarak silindiler).

**Riskler.** (1) Bayt düzeyinde ayıklama, iki üreticinin aynı milisaniyede aynı içeriği aynı sayaçla üretmesi hâlinde meşru bir satışı silebilir; toplu veride "aynı içerik, farklı `siparis_id`" 4 grup ve akışta 1.066 grup var, bunlar silinmedi. (2) Akışta negatif stok: açılış stoğu tek, ama konuya birden çok üretici çalıştırması yazdı. (3) Karantina büyür ve unutulur; panoya "karantina satırı / gün" eklenmeli (bugünkü oran toplu %0,103, akış %0,099 — hesap).

### 10.2 KVKK

- Veride müşteri kimliği, adı, telefonu, e-postası, kart bilgisi, IP adresi ya da çalışan bilgisi **yok**; 3 milyon satırın ve 69.740 Kafka mesajının hiçbirinde 7 alan dışında anahtar yok (`kanit/veri_kalitesi_sayim.txt`). Dürüst sonuç: veri bu hâliyle KVKK anlamında kişisel veri içermiyor.
- **Dolaylı tanımlama riski:** `magaza_id` + milisaniyeli `olay_zamani` + ürün + adet, dış bir kayıtla (kamera, vardiya çizelgesi) birleşirse kasadaki çalışana ya da müşteriye bağlanabilir. Şehir düzeyinde toplama her zaman gizlemez: İstanbul'da tek mağaza var. Öneri: raporlarda en küçük grup ≥ 3 mağaza; panoda olay sayısı 5'in altındaki mağaza × saat kovaları gizlenir (bugün dönemdeki 3.920 kovanın en küçüğü 104 satış/iade olayı, 5'ten az olan 0; `kanit/z10_en_kucuk_kova.txt`).
- **Saklama (kart: 1095 gün):** ham S3 tarih bölümleri gün gün silinir; Delta'da silinen satır `VACUUM` çalışana kadar eski sürümde kalır; Kafka 7 gün; MongoDB ve ES türetilmiş, yeniden kurulabilir. Kitte otomatik silme **kurulmadı**.
- **Erişim:** Kitte güvenlik kapalı. Üretimde rol tabanlı erişim (mağaza müdürü yalnızca kendi mağazasını görür), ham ve karantina kovalarına yalnızca veri mühendisi, erişim günlüğü gerekir. Mağaza cirosu ve `birim_maliyet` ticari sırdır.

### 10.3 Grafikler ve bulgular

![Şekil 10.1 – En çok satan 10 ürün](../analiz/cikti/grafik_1_en_cok_satan.png)

*Şekil 10.1 – En çok satan 10 ürün (`analiz/cikti/grafik_1_en_cok_satan.png`).* **Bulgu:** Ürün 1 (elektronik) 1.623.645 adetle ikinci üründen 2,16 kat fazla satıyor; ilk 10 ürün, mağazası bilinen satış adedinin %53,0'ı. Talep çarpık; bu, §6'daki sıcak noktanın iş tarafındaki karşılığı.

![Şekil 10.2 – Mağaza başına iade oranı](../analiz/cikti/grafik_2_iade_orani.png)

*Şekil 10.2 – Mağaza başına iade oranı (`analiz/cikti/grafik_2_iade_orani.png`).* **Bulgu:** Oranlar %4,31 ile %4,56 arasında (fark 0,25 puan). Üretici kodunda iade olasılığı mağazaya bağlı değil; bu farklar rastlantısal, mağaza sıralaması iş kararında kullanılmamalı. Eksen bilerek 0'dan başlıyor.

![Şekil 10.3 – Ham veride kusur türleri](../analiz/cikti/grafik_3_kusur_turleri.png)

*Şekil 10.3 – Ham veride kusur türleri (`analiz/cikti/grafik_3_kusur_turleri.png`).* **Bulgu:** Kusur alanlara neredeyse eşit dağılmış (alan başına 995–1.070 satır), `olay_zamani` hiç bozulmamış, eksik ve boş yarı yarıya (3.155 / 3.050). Tek bir kural yetmiyor: kusurların yaklaşık yarısı karantinaya gidiyor, kalanı düzeltiliyor ya da tutuluyor.

![Şekil 10.4 – Saatlik satış profili](../analiz/cikti/grafik_4_saatlik_satis.png)

*Şekil 10.4 – Saatlik satış profili, Türkiye saati (`analiz/cikti/grafik_4_saatlik_satis.png`).* **Bulgu:** En yoğun saat 19:00 (862.078 adet), en sakin 09:00 (197.613 adet); tepe / dip 4,4 kat. 18:00–20:59 tüm satışların %30,4'ünü taşıyor (eşit dağılımda %21,4 olurdu). Akış hattı ortalamaya değil bu akşam tepesine göre boyutlanmalı (kartın 8× tepe çarpanıyla birlikte, §4).

---

## 11. Bu sistem nerede kırılır? (Z11)

Deneyler asıl veriye dokunmadı: her biri ayrı Kafka konusu, ayrı checkpoint ve Delta yolu, ayrı MongoDB veritabanı kullandı; servisler yalnızca `docker compose stop` / `start` ile durduruldu. Her deneyden sonra `dogrula.py` ✅. Tarih 2026-11-20, saatler UTC.

![Şekil 11.1 – Z11 kırılma deneylerinin özeti](../kanit/kirilma-deneyi.png)

*Şekil 11.1 – Üç deneyin özeti (`kanit/kirilma-deneyi.png`, `analiz/kirilma_grafik.py`).*

*Tablo 11.1 – Kırılma noktaları*

| # | Tetikleyen ne? | Belirtisi, neye bakınca görürüz? | Ne yaparız? |
|---|---|---|---|
| A | Kafka 84 sn durdu | Akış güncellemeleri gecikti. Kafka ve Spark ilerleme kayıtlarında kesinti göründü, deneyde kayıp görülmedi. | Birden çok broker ve kopya kullan. Tüketici gecikmesini ve pano güncelliğini izle. |
| B | S3 86 sn durdu | Spark okuma turu bekledi. DuckDB günlüğünde bağlantı hatası oluştu. | Zaman aşımı ve yeniden denemeleri sınırla. Yazılan tabloları atomik commit ile koru. |
| C | Yük yaklaşık 2.750 olay/sn'ye çıktı | Üreticinin gerçek hızı hedefin altında kaldı. Konu bulunmadan ayrı başlatılan iş hata verdi. | Konuyu önceden oluştur. Üretici ve Spark kapasitelerini ayrı ölç. |
| D | Geç veri oranı %30 oldu | Watermark dışında kalan %3,67, %1 sınırını aştı. | Geç kalma dağılımını izle. Watermark ve geçici sonuç politikasını yeniden değerlendir. |
| E | Aynı satış tekrar geldi | Ham sayım ile tekil defter sayımı ayrıştı. İkinci kopya stok sonucunu değiştirmedi. | İdempotent yazımı koru. Gerçek sistemde kaynaktan benzersiz olay kimliği al. |
| F | Kafka günlüğü kapsayıcı içindeki `/tmp` yolunda tutuldu | Kapsayıcı yeniden oluşturulduğunda konu verisi kayboldu. | Günlük dizinini kalıcı birime yönlendir ve yeniden oluşturma sonrasında doğrula. |

### A. Kafka servisi durursa

**Tetikleyici:** Üretici 40 olay/sn (kart ortalaması), akış işi Delta + MongoDB'ye yazıyor, tetik 10 sn. `docker compose stop kafka`, ardından `start`; toplam kesinti 84 sn (stop → sağlıklı).
**Gözlenen:** Üretici durmadı; bağlantı hatalarını yazıp olayları istemci tamponunda tuttu. Kafka dönünce tampondaki olayların hepsi yazıldı: 9.619 mesaj = 9.600 olay + 19 tekrar kopyası. Spark çökmedi ve **uyarı da vermedi**: Kafka yokken başlayan yığın 78,3 sn bekledi (normalde 2–8 sn), ardından birikmiş 3.246 satırı 4,0 sn'de işledi. Defter 9.588 satır = Kafka'daki geçerli tekil olay; kayıp 0, iki kez 0; Delta ve MongoDB stok farkı 0 ürün (`kanit/kirilma-deneyi-kafka.txt`).
**Etkilenen:** Üretici → Kafka ve Kafka → Spark; dolaylı olarak pano, kesinti boyunca eski değeri gösterir ve kullanıcı bunu fark etmez.
**Nerede kırılır (çıkarım, denenmedi):** (1) Tetik 30 sn ve yığın ~8 sn ile yaklaşık 80 sn'den uzun bir kesinti 120 sn uyarı şartını bozar; bu deneydeki 84 sn sınırda. (2) Kitin üreticisi `message.timeout.ms` ayarlamıyor; librdkafka varsayılanı 300.000 ms. 5 dk'dan uzun kesintide tampondaki olaylar zaman aşımıyla **sessizce kaybolur** (teslim geri çağrısı yok). (3) RF 1: Kafka diski giderse konu gider.
**Çözüm:** 3 broker, RF 3, `min.insync.replicas=2`; üreticide teslim geri çağrısı ve kesintiye göre `message.timeout.ms`; akışta `StreamingQueryProgress` izleme (yığın süresi > 2 × tetik ise uyarı) ve panoda "son güncelleme"yi öne çıkarmak.

### B. S3 servisi durursa

**Tetikleyici:** Salt-okur bir Spark işi 3.000.000 ham satırı 12 kez okuyup sayıyor; iki başarılı turdan sonra `docker compose stop s3`; kesinti 86 sn. Asıl `toplu_is.py` bilerek **kullanılmadı**: çıktılarını overwrite ile yazdığı için asıl tabloları bozabilirdi (bu da bir bulgu).
**Gözlenen:** Spark turu hata vermeden 103,0 sn bekledi, S3 dönünce 3.000.000 satırı doğru saydı; sonraki turlar normal sürede bitti. DuckDB ise 0,1 sn'de `IOException` verdi. Ham veri kesintiden sonra eksiksiz (`kanit/kirilma-deneyi-s3.txt`).
**Etkilenen:** Toplu iş, akış işinin checkpoint'leri ve Delta tabloları, panonun DuckDB ile hesaplanan saatlik cirosu. Akış işi S3 dururken **denenmedi**; beklenti (hipotez) B'deki gibi beklemesi ve S3 dönünce aynı offset'ten devam etmesidir.
**Nerede kırılır:** (1) Sessiz bekleme: zamanlanmış bir toplu iş saatlerce asılı kalabilir ve kimse fark etmez. (2) Aynı kesintiye iki araç farklı tepki veriyor: Spark bekliyor, DuckDB hemen düşüyor. (3) Yarıda kalan overwrite: düz Parquet ve karantina çıktıları §5.4'teki gibi okunamaz hâle gelebilir; Delta güvenli. (4) S3 tek kopya: 1095 günlük saklama tek diskle karşılanamaz.
**Çözüm:** s3a için zaman aşımı ve yeniden deneme sınırı (`fs.s3a.connection.timeout`, `fs.s3a.retry.limit`) koyup işin belirli sürede hata vermesini sağlamak; Parquet ve karantina yazımlarını Delta'ya taşımak; `es_aktar`'da DuckDB hatasını yakalayıp sonraki turda yeniden denemek; çoğaltmalı nesne deposu.

### C. Olay hızı artarsa

**Tetikleyici:** Üretici `--hiz 3000 --sure 120`, akış işi tetik 30 sn.
**Gözlenen:** Üretici istenen hıza ulaşamadı: 360.000 olay / 131 sn ≈ 2.750 olay/sn (kart ortalamasının yaklaşık 69 katı, hesap). Yığın başına en çok 87.180 satır, en uzun yığın 6,8 sn (tetik hiç aşılmadı), en yüksek işleme hızı 25.211 satır/sn; Spark kapsayıcısının belleği en çok 1,947 GiB. Doğruluk: 678 kopya ayıklandı, kayıp 0, iki kez 0, 500 üründe stok farkı 0 (`kanit/kirilma-deneyi-hiz.txt`, `.csv`). Darboğaz Spark değil, **tek Python sürecindeki üretici**.
**Gerçek kırılma:** İlk denemede konu yoktu ve üretici ilk mesajla otomatik oluşturdu. Akış işi offset alamadı; üç sorgu `UnknownTopicOrPartitionException` ile öldü ve iş üretimin ilk saniyesinde bitti (`kanit/kirilma-deneyi-hiz-deneme1.txt`). Deney A'da aynı durum yalnızca uyarı olarak kalmıştı: bu bir **yarış durumu**.
**Nerede kırılır (çıkarım):** 100× hızda (32.000 olay/sn, hesap) ürün 1'in bölümü tek başına yaklaşık 6.400 olay/sn taşır (hesap: %20 × 32.000); ciro sorgusunun tekrar ayıklama durumu 25 dk boyunca milyonlarca kimlik tutar; Docker'a ayrılan 7,75 GiB bellek ES/Kibana ile birlikte dolmaya yaklaşır.
**Çözüm:** Konuları altyapı koduyla önceden oluşturmak ve `auto.create.topics.enable=false`; akış işini "sorgu ölürse yeniden başlat" düzeniyle çalıştırmak (checkpoint sayesinde güvenli, §8.6); yüksek hızda sıcak anahtara tuz, `maxOffsetsPerTrigger` ve RocksDB durum deposu.

### D. Geç veri oranı artarsa

**Tetikleyici:** Geç oranı kartın %5'i yerine %30 (Tablo 8.1).
**Gözlenen:** W = 25 dk ile atılan olay %0,60'tan %3,67'ye çıktı; kart sınırı 3,7 kat aşıldı (hesap: 3,67 / 1). Stok etkilenmedi: stok ayıklaması Kafka zamanına göre çalışıyor ve geç olayı atmıyor (`kanit/watermark_wm30_ozet.txt`).
**Etkilenen:** Kesin ciro ve panodaki saatlik ciro.
**Nerede kırılır:** Watermark, kartın geç veri varsayımına bağlı. W'yi büyütmek kaybı azaltır ama kesin ciroyu W kadar geciktirir ve durumu büyütür.
**Çözüm:** Geç olayları atmak yerine ayrı bir düzeltme akışına yazmak ve ertesi gün toplu hatla eklemek (Lambda düzeninin asıl kazancı); geç olay oranını panoda izlemek ve %5'i aşınca uyarı vermek.

### E. Aynı satış tekrar gelirse

**Gözlenen:** Fazladan kopya ile ayıklanan kopya her deneyde eşit: tepe 106 / 106, Z11-A 19 / 19, Z11-C 678 / 678; defterde iki kez 0. Ayıklanmasaydı tepe deneyinde 51 ürünün stoğu yanlış çıkardı (§8.3).
**Nerede kırılır:** Meşru, bayt düzeyinde aynı iki satış kopya sayılır. Bugün meşru olayları ayıran tek alan milisaniyeli `olay_zamani`; aynı grup kodu her çalıştırmada aynı olay dizisini üretiyor (§8.3). Ciro tarafındaki ayıklama watermark süresiyle sınırlı; pencere kapandıktan sonra gelen kopya zaten geç olay olarak atılır.
**Çözüm:** Kaynakta küresel tekil olay kimliği (UUID ya da `kasa_id` + kasa sayacı) ve ayıklamanın o kimlikle yapılması.

### F. Kafka verisi kapsayıcının `/tmp`'sindeydi

Kitin özgün ayarında Kafka'nın günlük dizini `/tmp/kafka-logs` idi ve compose'un bağladığı birim boştu; kapsayıcı yeniden oluşturulsaydı bütün konular silinirdi. Akış stoğu tüm Kafka geçmişinden hesaplandığı için bu, akış hattının tamamını etkilerdi. Kit dosyasına dokunmadan `docker-compose.override.yml` ile `KAFKA_LOG_DIRS: /var/lib/kafka/data` verildi; `--force-recreate` sonrasında test mesajı okundu (`kanit/kafka_kalicilik.txt`). 2026-12-07'de bilgisayar yeniden açıldıktan sonra da `satislar` konusu 6 bölümüyle yerindeydi (Ek A).

### Denenmeyenler

- **Ağ bölünmesi** (Kafka çalışıyor ama Spark ulaşamıyor) denenmedi; `stop` hem süreci hem DNS kaydını kaldırıyor.
- 5 dk'dan uzun Kafka kesintisi, akış çalışırken S3 kesintisi, MongoDB ve ES kesintisi denenmedi. Beklenti: MongoDB yazma hatası yığını düşürür, checkpoint ilerlemez, yeniden çalışma `_id` ile güvenlidir; ES durursa yalnızca pano donar.
- Spark'ı kıracak hıza tek üreticiyle ulaşılamadı; birden çok üretici süreci gerekir.

> **Sınır:** Ağ bölünmesi, 5 dk'dan uzun Kafka kesintisi, akış çalışırken S3 kesintisi, MongoDB ve Elasticsearch kesintisi ve birden çok üreticiyle yüksek hız denenmedi; yukarıdaki beklentiler ölçüm değil, çıkarımdır.

---

## 12. Yapay zekâ kullanım beyanı (Z12)

*Tablo 12.1 – Yapay zekâ kullanımı (paylar grubun tahminidir)*

| Araç | Hangi adımda | Ne kadarı |
|---|---|---|
| ChatGPT (OpenAI) | Proje konusunun ve veri akışının tartışılması; Claude'a verilen iş tanımlarının (prompt) yazılması | Planlama: tartışma ChatGPT ile, akış kararları grubun · prompt metinleri ~%80 ChatGPT |
| Claude (Anthropic) — Claude Code, Claude uygulamasının Remote Control özelliğiyle Omer'in Mac bilgisayarında | Z0–Z11: veri ve kit incelemesi, kurulum (Docker, override dosyası), kodlar (`is/`, `analiz/`, `pano/`), deneylerin çalıştırılması ve ölçümü, `docs/*.md` belgeleri, rapor taslağı, sayı kontrol betiği, sunum tasarımı | Kod ve kurulum ~%90 · deney ve ölçümler ~%80 · rapor metni ~%85 · sunum ~%80 |
| Grup | Konunun ve akışın belirlenmesi, her aşamanın incelenmesi ve onayı (Omer), sistemin test edilmesi, iş bölümü (Tablo 13.1), raporun düzenlenmesi ve sunum | Akış kararları, kontrol, test ve onay: grup |

Akış şöyleydi: grup konuyu ChatGPT ile tartışıp veri akışını belirledi, ChatGPT bu kararlardan Claude için iş tanımlarını yazdı, Claude kodu yazıp sistemi kurdu ve deneyleri çalıştırdı, grup sonuçları kontrol edip sistemi test etti. Kodun ve metnin büyük kısmı yapay zekâ ile üretildi; grup akışı belirledi, sonuçları kontrol etti ve her üye kendi bölümündeki kararları sunumda savunur. Yapay zekânın ürettiği her sayı bir kanıt dosyasına bağlıdır (`kanit/`, `olcumler.csv`) ve `analiz/rapor_sayi_kontrol.py` ile denetlenmiştir (Ek B).

---

## 13. Katkı beyanı

*Tablo 13.1 – Grup içi iş bölümü*

| # | Adım | Kadir Duyan | Metehan Köse | Ömer Yazıcıgil |
|:-:|---|:-:|:-:|:-:|
| 1 | Z0 · Mimari şema ve garanti tablosu |  |  | ✓ |
| 2 | Z1 · Ölçek ve eşik hesapları |  |  | ✓ |
| 3 | Z2 · JSON / Parquet ölçümleri |  | ✓ |  |
| 4 | Z3 · Bölümleme ve sıcak nokta |  | ✓ |  |
| 5 | Z4 · S3 nesne deposu |  | ✓ |  |
| 6 | Z5 · Spark toplu analiz |  | ✓ |  |
| 7 | Z6 · MongoDB servis deposu | ✓ |  |  |
| 8 | Z7 · Delta Lake |  | ✓ |  |
| 9 | Z8 · Kafka ve akış hattı | ✓ |  |  |
| 10 | Z9 · Satış ve stok panosu (Kibana) | ✓ |  |  |
| 11 | Z10 · Veri kalitesi, KVKK, grafikler |  | ✓ |  |
| 12 | Z11 · Kırılma analizi ve deneyler | ✓ |  |  |
| 13 | Z12 · Yapay zekâ beyanı |  |  | ✓ |
| 14 | Ortam kurulumu (Docker, kit) |  |  | ✓ |
| 15 | Rapor yazımı ve düzenleme | ✓ | ✓ | ✓ |
| 16 | Sunum hazırlığı | ✓ | ✓ | ✓ |
| 17 | Adım 17 · Sıfırdan kurulum testi |  |  | ✓ |

Sunumda her üye tabloda işaretli adımlarını anlatır.

Onay (ad + tarih): Kadir Duyan ☑ 2026-12-08 · Metehan Köse ☑ 2026-12-08 · Ömer Yazıcıgil ☑ 2026-12-08

| Üye | İmza | Tarih |
|---|---|---|
| Kadir Duyan | ____________________ | __________ |
| Metehan Köse | ____________________ | __________ |
| Ömer Yazıcıgil | ____________________ | __________ |

---

## Kaynakça

1. BSM461 dönem projesi başlangıç kiti, `KIT_README.md`. https://github.com/sumeyyekaynak/bsm461-proje-kit (README'si `KIT_README.md` ile bayt bayt aynı, 2026-12-07'de kontrol edildi).
2. BSM461 dönem projesi ödev yönergesi, Bölüm 6 (rapor düzeni). Sakarya Üniversitesi SABİS ders sayfasında öğrencilere paylaşıldı; herkese açık bağlantısı yok.
3. Apache Kafka 4.0 Documentation (replikasyon, `acks`, `min.insync.replicas`). https://kafka.apache.org/40/documentation.html
4. librdkafka Configuration properties (`message.timeout.ms`, bölümleyici). https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
5. Apache Spark 3.5.3 Documentation. https://spark.apache.org/docs/3.5.3/
6. Apache Spark, Structured Streaming Programming Guide (watermark, `dropDuplicatesWithinWatermark`, `foreachBatch`). https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html
7. Apache Spark, Structured Streaming + Kafka Integration Guide. https://spark.apache.org/docs/latest/structured-streaming-kafka-integration.html
8. Apache Spark, Performance Tuning (önbellek, yayın join'i, AQE). https://spark.apache.org/docs/latest/sql-performance-tuning.html
9. Delta Lake, Table batch reads and writes (zaman yolculuğu). https://docs.delta.io/latest/delta-batch.html
10. Delta Lake, Storage configuration (S3 tek sürücü LogStore). https://docs.delta.io/latest/delta-storage.html
11. Delta Lake, Table utility commands (`DESCRIBE HISTORY`, `RESTORE`, `VACUUM`). https://docs.delta.io/latest/delta-utility.html
12. MongoDB 7.0 Manual, Data Modeling. https://www.mongodb.com/docs/v7.0/core/data-modeling-introduction/
13. MongoDB 7.0 Manual, Write Concern. https://www.mongodb.com/docs/v7.0/reference/write-concern/
14. MongoDB 7.0 Manual, Shard Keys. https://www.mongodb.com/docs/v7.0/core/sharding-shard-key/
15. Elasticsearch Reference 8.15, Mapping. https://www.elastic.co/guide/en/elasticsearch/reference/8.15/mapping.html
16. Elasticsearch Reference 8.15, Size your shards. https://www.elastic.co/guide/en/elasticsearch/reference/8.15/size-your-shards.html
17. Kibana Guide 8.15, Dashboards. https://www.elastic.co/guide/en/kibana/8.15/dashboard.html
18. Sümeyye Kaynak, BSM 461 H01 ders notu, *Veri Tek Makineye Sığmadığında*, §7, s. 11. SABİS.
19. Elasticsearch Guide 8.15, *Reading and Writing documents*. https://www.elastic.co/guide/en/elasticsearch/reference/8.15/docs-replication.html

---

## Ekler

### Ek A – Ortam doğrulaması

![Şekil A.1 · Ortam doğrulama ekran görüntüsü](../kanit/ortam.png)

`dogrula.sh --tam` kontrolünde Spark → S3 Parquet yazma ve okuma, Delta sürüm okuma ve Spark → Kafka sınamaları da tamamlandı. Çıktı ve koşullar için `kanit/temiz_kurulum_testi.txt` dosyasına bakın.

**7 Aralık çekirdek kontrolü**

`docker compose exec araclar python araclar/dogrula.py` (`kanit/dogrula_2026-12-07.txt`):

```
  ✅  Kafka  · yaz → oku                             yazılan mesaj geri okundu
  ✅  S3     · kovalar ve yaz → oku                  kovalar: ham, islenmis, tablolar · yaz/oku çalışıyor
  ✅  DuckDB · s3:// üzerinden Parquet               DuckDB s3:// üzerinden Parquet yazdı ve okudu (1 satır)
  ➖  Elasticsearch (yalnızca --profile arama ile)   kapalı — açmak için: docker compose --profile arama up -d
  ✅  MongoDB (yalnızca --profile servis ile)        MongoDB 7.0.48

  🎉 Çekirdek kit çalışıyor.
```

Aynı gün birimler (`bsm461_kafka-veri`, `bsm461_s3-veri`, `bsm461_mongo-veri`, `bsm461_es-veri`) yerindeydi: Kafka `satislar` 6 bölüm; S3 `ham` kovasında 17 nesne, `islenmis` ve `tablolar` dolu; MongoDB'de `bsm461` (toplu) ve `bsm461_canli` (akış) koleksiyonları dolu.

### Ek B – Rapordaki sayıların denetimi

`analiz/rapor_sayi_kontrol.py` bu dosyadaki her sayıyı çıkarıp `kanit/olcumler.csv`, senaryo kartı ve diğer kanıt dosyalarıyla karşılaştırır; sonuç `kanit/rapor_sayi_kontrol.txt`. Bulunamayan ve açıklaması olan sayılar o dosyanın sonunda listelenir.

### Ek C – Veri sözlüğü (özet; tamamı `docs/veri_sozlugu.md`)

*Tablo C.1 – Satış olayı alanları (`araclar/uretici.py`)*

| Alan | Tip | Anlam |
|---|---|---|
| `olay_zamani` | metin (ISO-8601, UTC, ms) | Olayın gerçekleştiği an; hiç bozulmuyor |
| `siparis_id` | metin, `S` + 9 hane | Olay sayacı (sipariş değil); her çalıştırmada baştan başlar |
| `magaza_id` | tamsayı, 1 … 20 | Mağaza |
| `urun_id` | tamsayı, 1 … 500 | Ürün; Kafka anahtarı |
| `adet` | tamsayı | `satis`/`iade`: 1 … 5 · `stok_girisi`: 20 … 200 |
| `birim_fiyat` | ondalık | Ürün başına sabit fiyat |
| `tur` | metin | `satis`, `iade`, `stok_girisi` |

Boyut tabloları: `urunler.csv` (`urun_id, kategori, marka, birim_maliyet`, 500 satır), `magazalar.csv` (`magaza_id, sehir, metrekare`, 20 satır), `satis_baslangic_stok.csv` (`urun_id, baslangic_stok`, 500 satır).

### Ek D – Uzun kod parçaları

*Kod D.1 – Akışta olay kimliği ve tekrar ayıklama (`is/akis_iskelet.py`)*

```python
def ayristir(ham):
    return (ham.select(F.sha2(F.col("value"), 256).alias("olay_id"),
                       F.col("value").cast("string").alias("ham_deger"),
                       F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                       F.col("partition").alias("kafka_bolum"), F.col("offset").alias("kafka_offset"),
                       F.col("timestamp").alias("islem_zamani"))
               .select("olay_id", "ham_deger", "o.*", "kafka_bolum", "kafka_offset", "islem_zamani")
               .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))

def tekrarsiz_hareketler():
    return (ayristir(kafka_oku()).filter(ZORUNLU)
            .withWatermark("islem_zamani", a.tekrar_suresi)
            .dropDuplicatesWithinWatermark(["olay_id"])
            .withColumn("hareket", SG.hareket_sutunu())
            .drop("ham_deger"))
```

*Kod D.2 – Defterin idempotent yazılması (`is/stok_guncelle.py`)*

```python
def defter_yaz(yigin: DataFrame, yigin_no: int):
    from delta.tables import DeltaTable
    kaynak = yigin.dropDuplicates(["olay_id"]).withColumn("yigin_no", F.lit(yigin_no))
    if not _delta_var_mi(Ayar.defter_yolu):
        kaynak.write.format("delta").mode("append").save(Ayar.defter_yolu)
        return
    (DeltaTable.forPath(Ayar.spark, Ayar.defter_yolu).alias("t")
        .merge(kaynak.alias("s"), "t.olay_id = s.olay_id")
        .whenNotMatchedInsertAll()
        .execute())
```

*Kod D.3 – Toplu temizleme kuralı (`is/toplu_is.py`)*

```python
tekrarsiz = ham.dropDuplicates()
zorunlu = (F.col("olay_zamani").isNotNull() & F.col("urun_id").isNotNull() & F.col("tur").isNotNull()
           & F.col("adet").isNotNull() & F.col("tur").isin("satis", "iade", "stok_girisi"))
karantina = tekrarsiz.filter(~zorunlu)
gecerli = tekrarsiz.filter(zorunlu)
fiyat = (gecerli.filter(F.col("birim_fiyat").isNotNull())
                .groupBy("urun_id").agg(F.max("birim_fiyat").alias("urun_fiyati")))
temiz = (gecerli.join(F.broadcast(fiyat), "urun_id", "left")
                .withColumn("fiyat_dolduruldu", F.col("birim_fiyat").isNull())
                .withColumn("birim_fiyat", F.coalesce("birim_fiyat", "urun_fiyati"))
                .drop("urun_fiyati"))
```

### Ek E – Ek ölçümler

*Tablo E.1 – Kafka bölüm sayısına göre en dolu bölüm (`CRC32 mod N` benzetimi, `kanit/kafka_bolum_benzetim_p6.txt`)*

| N | 3 | 4 | 6 | 8 | 10 | 12 |
|---|---|---|---|---|---|---|
| En dolu bölümün payı | %41,21 | %40,40 | %27,59 | %26,39 | %23,98 | %25,14 |
| En dolu ÷ ortalama | 1,24 | 1,62 | 1,66 | 2,11 | 2,40 | 3,02 |

*Tablo E.2 – Tuzlama ve bileşik anahtar, 8 kova (`kanit/bolumleme_olcum.txt`, `olcumler.csv` satır 53–58)*

| Yöntem | En dolu ÷ ortalama |
|---|---|
| `urun_id` (Kafka benzetimi) | 2,10 |
| `urun_id` + tuz, N = 4 | 1,15 |
| `urun_id` + tuz, N = 8 | 1,00 |
| Yalnız ürün 1–3 tuzlu, N = 8 | 1,18 |
| Bileşik (`urun_id`, `magaza_id`) | 1,15 |

*Tablo E.3 – MongoDB sorguları, p95 ve en büyük (`kanit/mongodb_sorgular.txt`)*

| Sorgu | p95 | En büyük |
|---|---|---|
| (a) kritik stok | 0,109 ms | 0,445 ms |
| (a′) indekssiz | 0,145 ms | 0,170 ms |
| (b) tek ürün | 0,089 ms | 0,166 ms |
| (c) 20 mağaza | 0,110 ms | 0,142 ms |
| (c′) tek mağaza | 0,086 ms | 0,108 ms |
| (d) en çok satan 10 | 0,099 ms | 0,124 ms |
| (e1) gömülü | 0,086 ms | 0,108 ms |
| (e2) `$lookup` | 0,108 ms | 0,146 ms |
