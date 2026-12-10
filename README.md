# BSM461_Proje_2_B231210383 — Gerçek zamanlı satış ve stok takibi

| | |
|---|---|
| Ders | BSM 461 Büyük Veriye Giriş — dönem projesi |
| Şube | 2 |
| Grup kodu | `B231210383` |
| Şablon | `satis` (bir mağaza zinciri: satış, iade, stok girişi) |
| Üyeler | Kadir Duyan · Metehan Köse · Ömer Yazıcıgil |
| Depo | https://github.com/omeryazicigill/BSM461_Proje_2_B231210383 |
| Rapor | [docs/rapor.md](docs/rapor.md) (teslim sürümü, git etiketi `teslim`) · Sunum: [sunum/sunum.md](sunum/sunum.md) |

Başlangıç kitinin kendi belgesi değiştirilmeden [KIT_README.md](KIT_README.md) dosyasında duruyor.

---

## İçindekiler

1. [Projenin amacı](#1-projenin-amacı)
2. [Gerekenler ve sürümler](#2-gerekenler-ve-sürümler)
3. [En kısa yol: `calistir.sh` ile adım adım](#3-en-kısa-yol-calistirsh-ile-adım-adım)
4. [Servisleri başlatma ve profiller](#4-servisleri-başlatma-ve-profiller)
5. [Geçmiş veriyi üretme](#5-geçmiş-veriyi-üretme)
6. [Toplu analiz işi](#6-toplu-analiz-işi)
7. [Canlı satış üreticisi](#7-canlı-satış-üreticisi)
8. [Spark akış işi](#8-spark-akış-işi)
9. [MongoDB'yi açma](#9-mongodbyi-açma)
10. [Elasticsearch ve Kibana panosu](#10-elasticsearch-ve-kibana-panosu)
11. [Test ve doğrulama komutları](#11-test-ve-doğrulama-komutları)
12. [Kanıtlar ve belgeler nerede?](#12-kanıtlar-ve-belgeler-nerede)
13. [Sorun çıkarsa](#13-sorun-çıkarsa)
14. [Durdurma](#14-durdurma)
15. [Kitten farklar ve depoya girmeyen dosyalar](#15-kitten-farklar-ve-depoya-girmeyen-dosyalar)
16. [Test durumu (Adım 17)](#16-test-durumu-adım-17)

---

## 1. Projenin amacı

Bir mağaza zincirinin satış, iade ve stok olaylarını gerçek zamanlı izleyen bir veri sistemi:

- **Akış yolu:** üretici → **Kafka** (`satislar`, 6 bölüm) → **Spark Structured Streaming** → **Delta Lake** (S3) + **MongoDB** → **Elasticsearch** → **Kibana**.
  Cevapladığı sorular: hangi ürünün stoğu kritik eşiğin (20 adet) altına düştü, mağaza başına saatlik ciro ne kadar?
- **Toplu yol:** üretici `--toplu` → **S3** (SeaweedFS) ham JSON → **Spark** toplu iş → Parquet + Delta → MongoDB → Kibana.
  Cevapladığı sorular: en çok satan ürünler, ürün ve mağaza başına iade oranı.

Sistemin gerçek koşulları senaryo kartında: [kanit/senaryo.txt](kanit/senaryo.txt) (ortalama 40 olay/sn, tepe 8×, uyarı ≤ 120 sn,
olayların %5'i en fazla 30 dk geç, kayıp ≤ %1, saklama 1095 gün, servis sorgusu p99 ≤ 200 ms). Mimari: [docs/rapor.md §3](docs/rapor.md).

---

## 2. Gerekenler ve sürümler

**Bilgisayarınıza yalnızca Docker kurmanız yeter.** Python, Spark, Kafka vb. hepsi kapsayıcıların içinde çalışır.

| | Sürüm / değer | Not |
|---|---|---|
| Docker Desktop (macOS / Windows) ya da Docker Engine + Compose (Linux) | Bu projede: Docker Desktop **4.99.0**, Engine 29.9.3, Compose **v5.7.0** | Compose v2 ve üstü yeter (`docker compose` komutu, tire yok) |
| Docker'a ayrılan bellek | Çekirdek + MongoDB için **en az 5 GB**, pano (Elasticsearch + Kibana) da açılacaksa **en az 7 GB** | Ölçüm: hepsi açıkken ~3,5 GiB, akış işi çalışırken Spark tek başına ~2 GiB'a çıktı (`docs/pano.md` §5, `kanit/kirilma-deneyi-hiz.txt`) |
| Boş disk | En az 10 GB | İmajlar ~3 GB + veri ~2 GB |
| İnternet | İlk kurulumda gerekli | İmajlar ve ilk Spark işinde kütüphaneler (~300 MB) indirilir |
| Git | Herhangi bir sürüm | Depoyu klonlamak için |
| (İsteğe bağlı) Python 3 + pandas + matplotlib | Bu Mac'te Anaconda | **Yalnızca** grafikleri yeniden çizmek için (`analiz/grafikler.py`, `analiz/z10_grafikler.py`). Grafikler zaten `analiz/cikti/` içinde |

Kapsayıcılardaki sürümler (`docker-compose.yml`, `araclar/Dockerfile`, `spark-defaults.conf`):

| Bileşen | Sürüm |
|---|---|
| Kafka (KRaft, tek düğüm) | `apache/kafka:4.0.0` |
| S3: SeaweedFS | `chrislusf/seaweedfs:4.48` |
| Spark (toplu + akış) | `apache/spark:3.5.3` (Scala 2.12, Java 17, Python 3) |
| Delta Lake | `delta-spark_2.12:3.2.1` |
| MongoDB + Spark bağlayıcısı | `mongo:7.0.48` (Compose override) · `mongo-spark-connector_2.12:10.4.1` |
| Elasticsearch / Kibana | 8.15.3 / 8.15.3 |
| Python araçları (`araclar` imajı) | Python 3.12, confluent-kafka 2.6.1, boto3 1.35.54, pandas 2.2.3, pyarrow 18.0.0, duckdb 1.1.3, elasticsearch 8.15.1, pymongo 4.10.1 |

**İlk kurulumda sertifika hatası:** İmaj veya paket indirme sırasında `CERTIFICATE_VERIFY_FAILED` görülürse §13’teki sertifika adımlarını kontrol edin.

**Bellek ayarı:** macOS'ta Docker Desktop → *Settings* → *Resources* → *Memory*. Windows'ta Docker Desktop'ı **WSL 2** ile kurun ve
`%UserProfile%\.wslconfig` dosyasına şunu yazıp PowerShell'de `wsl --shutdown` çalıştırın:

```ini
[wsl2]
memory=8GB
```

---

## 3. En kısa yol: `calistir.sh` ile adım adım

Kod yazmadan bütün projeyi çalıştırmak için. Her satırı **sırayla**, proje klasöründe çalıştırın.
`calistir.sh` yalnızca bu README'deki `docker compose` komutlarını çağırır; ne yaptığı her komutun yanında yazıyor.

**macOS / Linux** (Terminal):

```bash
git clone https://github.com/omeryazicigill/BSM461_Proje_2_B231210383.git
cd BSM461_Proje_2_B231210383
./calistir.sh baslat          # 1. servisleri başlat (ilk seferde 5–15 dk: imajlar iner)
./calistir.sh dogrula         # 2. hepsi ✅ olmalı
./calistir.sh veri            # 3. geçmiş veri: 3.000.000 olay, 14 gün (~20 sn)
./calistir.sh toplu           # 4. Spark toplu iş (~1 dk; ilk seferde kütüphaneler iner)
./calistir.sh mongo           # 5. toplu sonuçları MongoDB'ye yükle
./calistir.sh sorgu           # 6. MongoDB servis sorguları ve süreleri
```

Canlı kısım için **iki ayrı terminal** açın (ikisi de proje klasöründe):

```bash
./calistir.sh akis            # Terminal 1: Spark akış işi (Ctrl+C ile durur)
```

```bash
./calistir.sh uretici 40      # Terminal 2: saniyede 40 satış/iade/stok olayı (Ctrl+C ile durur)
```

Bir–iki dakika sonra **önce üreticiyi** Ctrl+C ile durdurun, akış işinin son yığını yazması için **~40 sn bekleyin**,
sonra akış işini de Ctrl+C ile durdurup:

```bash
./calistir.sh akis-dogrula    # kayıp 0, iki kez 0, stok farkı 0 olmalı
./calistir.sh pano            # Elasticsearch + Kibana + pano (en az 7 GB Docker belleği)
./calistir.sh durdur          # hepsini durdur (veri silinmez)
```

Pano adresi: http://localhost:5601/app/dashboards#/view/satis-ve-stok-takibi

**Windows** (PowerShell): aynı komutlar `.\calistir.ps1` ile: `.\calistir.ps1 baslat`, `.\calistir.ps1 dogrula`, … İlk kez
"betik çalıştırma kapalı" hatası alırsanız aynı pencerede bir kez: `Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass`.
Klonlamadan **önce** bir kez `git config --global core.autocrlf input` çalıştırın (bkz. §13).

Bütün komutların listesi: `./calistir.sh yardim`. Aşağıdaki bölümler aynı adımların uzun hâlidir.

---

## 4. Servisleri başlatma ve profiller

Önce Docker Desktop'ı açın ve "Engine running" yazısını bekleyin.

| Ne açılır | Komut | Adres |
|---|---|---|
| Çekirdek: Kafka, S3, Spark, araçlar | `docker compose up -d` | Kafka `localhost:9092`, S3 `http://localhost:8333`, Spark UI `http://localhost:4040` (iş çalışırken) |
| + MongoDB (`servis` profili) | `docker compose --profile servis up -d` | `mongodb://localhost:27017` |
| + Elasticsearch (`arama` profili) | `docker compose --profile servis --profile arama up -d` | `http://localhost:9200` |
| + Kibana (`pano` profili, ES ile birlikte açılır) | `docker compose --profile servis --profile arama --profile pano up -d` | `http://localhost:5601` |

Durum: `docker compose --profile servis ps` → `kafka` ve `s3` **healthy** olmalı.

Akış işinden **önce** Kafka konusunu 6 bölümle oluşturun (`./calistir.sh baslat` bunu kendisi yapar):

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic satislar --partitions 6 --replication-factor 1
```

---

## 5. Geçmiş veriyi üretme

Veri üreticisi **her zaman** grubumuzun koduyla çalışır: `--grup B231210383 --sablon satis`. Aynı kod aynı veriyi üretir.

```bash
docker compose exec araclar python araclar/uretici.py --grup B231210383 --sablon satis --toplu 3000000 --gun 14
```

- Raporun verisi budur: 3.000.000 olay, 14 gün, içinde 5.877 tekrar (`kanit/uretici_toplu_3m.txt`).
- Yazdığı yerler: `s3://ham/satis/tarih=YYYY-MM-DD/*.jsonl`, `s3://ham/satis_baslangic_stok.csv`, `s3://ham/boyut/satis/urunler.csv` ve `magazalar.csv`.
- ⚠️ Her çalıştırma `s3://ham/satis` altındaki **eski toplu veriyi silip** yeniden yazar (`--ekle` verilmezse).
- Hızlı deneme için daha az olay: `--toplu 200000`.
- Senaryo kartını görmek için: `docker compose exec araclar python araclar/senaryo.py --grup B231210383 --sablon satis`

---

## 6. Toplu analiz işi

```bash
docker compose exec spark spark-submit is/toplu_is.py --sablon satis
```

- Yaptığı: ham JSON → tekrar ayıklama → karantina (`s3a://islenmis/satis_karantina/`) → Parquet zstd (`s3a://islenmis/satis/`) →
  Delta (`s3a://tablolar/satis`) → analizler A1–A7 → `analiz/cikti/a*.csv` ve plan `kanit/explain-1.txt`.
- Seçenekler: `--onbellek kapali` (performans karşılaştırması), `--bekle 150` (Spark UI http://localhost:4040 150 sn açık kalsın).
- Ayrıntı: [docs/toplu_hat.md](docs/toplu_hat.md).
- ℹ️ Üretici tarihleri **çalıştırdığınız güne göre** seçer (son 14 gün). Sayılar (3.000.000 satır, 5.877 tekrar, 2.991.041 temiz satır)
  rapordakiyle aynı çıkar, ama gün adları ve tarihler farklı olur.
- ⚠️ Bu iş ve `is/mongodb_sorgular.py` her çalıştırmada `kanit/olcumler.csv` dosyasına yeni ölçüm satırları **ekler**; toplu iş
  `kanit/explain-1.txt` ve `analiz/cikti/a*.csv` dosyalarını yeniden yazar. Teslim edilen kanıtları değiştirmek istemiyorsanız
  çalıştırdıktan sonra `git status` ile bakın ve `git checkout -- kanit analiz/cikti` ile geri alın.

Toplu sonuçları MongoDB'ye yükleme ve sorgular (MongoDB açık olmalı):

```bash
docker compose exec araclar python is/mongodb_yukle.py
```

```bash
docker compose exec araclar python is/mongodb_sorgular.py
```

Yük altında ölçüm (rapor §9.1 ve §9.2, `kanit/yuk_altinda_olcum.txt`, `kanit/canli_demo_bellek.txt`): akış işi
(`--konu satislar_yuk --etiket yuk_olcum --mongo-db bsm461_yuk`), üretici (aynı konu, 40 sonra 320 olay/sn) ve
`analiz/es_aktar.py --yalniz-akis --akis-db bsm461_yuk --dongu 30` çalışırken:

```bash
analiz/bellek_izle.sh kanit/canli_demo_bellek_ham.csv &      # tepe bellek örnekleri (bitince kill)
docker compose exec araclar python is/yuk_altinda_olcum.py mongo  --sure 150 --etiket "40 olay/sn"
docker compose exec araclar python is/yuk_altinda_olcum.py isaret --adet 6 --konu satislar_yuk
python3 analiz/bellek_ozet.py kanit/canli_demo_bellek_ham.csv 7934
```

---

## 7. Canlı satış üreticisi

```bash
docker compose exec araclar python araclar/uretici.py --grup B231210383 --sablon satis --hiz 40
```

- `--hiz 40`: senaryo kartının ortalaması (olay/sn). Tepe yük için `--hiz 320`.
- `--sure 120`: 120 sn sonra kendiliğinden durur. Vermezseniz Ctrl+C'ye kadar sürer.
- Geç olay (%5, en fazla 30 dk), tekrar (%0,2) ve kirli kayıt (%0,2) kendiliğinden eklenir.

---

## 8. Spark akış işi

Delta + MongoDB'ye yazan tam hat (MongoDB açık olmalı). `spark.jars.packages` listesinin **tamamı** verilmeli
(bu ayar `spark-defaults.conf`'taki listeye eklenmez, onun yerine geçer):

```bash
docker compose exec spark spark-submit --conf spark.jars.packages=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.1,org.mongodb.spark:mongo-spark-connector_2.12:10.4.1 is/akis_iskelet.py --sablon satis --cikti tam
```

Yalnızca Delta'ya yazan, ek indirme gerektirmeyen sürüm:

```bash
docker compose exec spark spark-submit is/akis_iskelet.py --sablon satis --cikti delta
```

- Her 30 sn'de bir mikro-yığın; stok ve kritik stok (eşik 20), mağaza başına saatlik ciro (W = 25 dk).
- Konsolda `KRİTİK STOK` satırları görünür. MongoDB koleksiyonları: `bsm461.stok_canli`, `bsm461.kritik_stok`, `bsm461.magaza_saatlik_ciro`.
- Checkpoint: `s3a://islenmis/_checkpoint/`. İş yeniden başlarsa kaldığı yerden devam eder.
- Seçenekler: `--sure 300` (300 sn sonra dur), `--kritik-esik 20`, `--ciro-watermark "25 minutes"`.
- Ayrıntı: [docs/akis_hatti.md](docs/akis_hatti.md).

---

## 9. MongoDB'yi açma

```bash
docker compose exec mongo mongosh bsm461
```

`mongosh` içinde örnek sorgular:

```javascript
db.getCollectionNames()
db.stok_canli.find({guncel_stok: {$lt: 20}}).sort({guncel_stok: 1}).limit(10)   // kritik stoktaki ürünler (akış)
db.magaza_satis.find({}, {magaza: 1, net_ciro: 1}).sort({net_ciro: -1})          // mağaza cirosu (toplu)
db.urun_satis.find().sort({toplam_adet: -1}).limit(10)                            // en çok satan 10 ürün (toplu)
db.magaza_saatlik_ciro.find().sort({saat: -1}).limit(5)                           // son saatlik ciro (akış)
```

Çıkmak için `exit`. Bilgisayardan bir araçla (ör. MongoDB Compass) bağlanmak için adres: `mongodb://localhost:27017`.

---

## 10. Elasticsearch ve Kibana panosu

Kısa yol: `./calistir.sh pano`. Uzun hâli:

```bash
docker compose --profile servis --profile arama --profile pano up -d
```

Kibana'nın açılmasını bekleyin (1–3 dk, http://localhost:5601 açılınca). Sonra verileri ES'e aktarın (4 indeks):

```bash
docker compose exec araclar python analiz/es_aktar.py --akis-db bsm461
```

Panoyu yükleyin: Kibana → *Stack Management* → *Saved objects* → *Import* → `pano/kibana_pano.ndjson` ya da:

```bash
curl -X POST "http://localhost:5601/api/saved_objects/_import?overwrite=true" -H "kbn-xsrf: true" --form file=@pano/kibana_pano.ndjson
```

Pano: http://localhost:5601/app/dashboards#/view/satis-ve-stok-takibi. Akış çalışırken panoyu 30 sn'de bir güncellemek için:

```bash
docker compose exec araclar python analiz/es_aktar.py --yalniz-akis --akis-db bsm461 --dongu 30
```

Bellek geri gelsin diye iş bitince: `docker compose --profile arama --profile pano stop kibana elasticsearch`. Ayrıntı: [docs/pano.md](docs/pano.md).

---

## 11. Test ve doğrulama komutları

| Ne denetler | Komut |
|---|---|
| Kafka, S3, DuckDB, MongoDB (açıksa ES) çalışıyor mu? | `./dogrula.sh` ya da `docker compose exec araclar python araclar/dogrula.py` |
| Spark → S3 / Delta / Kafka | `./dogrula.sh --tam` ya da `docker compose exec spark spark-submit is/dogrula_spark.py` |
| Akış sonuçları Kafka'daki gerçek veriyle aynı mı? (kayıp, iki kez yazılan, stok farkı) | `docker compose exec spark spark-submit is/akis_dogrula.py --konu satislar` |
| Toplu sonuçları DuckDB ile bağımsız yeniden hesaplama (6 kontrol) | `docker compose exec araclar python analiz/satis_analiz.py` |
| Ham veride eksik, boş, tekrar sayımı | `docker compose exec araclar python analiz/veri_kalitesi.py` |
| Rapordaki her sayı bir kanıtta var mı? | `docker compose exec araclar python analiz/rapor_sayi_kontrol.py` → `kanit/rapor_sayi_kontrol.txt` |

`dogrula.sh` PowerShell'de çalışmaz; Windows'ta Python komutlarını kullanın.

**Rapor ve sunum PDF'i (yalnızca Mac):** `./calistir.sh pdf` → `teslim_taslak/BSM461_Proje_2_B231210383.pdf` (A4, 11 pt) ve
`teslim_taslak/BSM461_Proje_2_B231210383_sunum.pdf` (16:9). Anaconda ile gelen `pandoc` ve Google Chrome kullanılır; başka bir şey kurulmaz.

---

## 12. Kanıtlar ve belgeler nerede?

| Yer | İçinde ne var |
|---|---|
| [kanit/olcumler.csv](kanit/olcumler.csv) | **Bütün ölçümler tek tabloda**: tarih, bileşen, ne ölçüldü, değer, birim, kaç kez, kaynak dosya |
| `kanit/*.txt`, `kanit/*.csv` | Ham ölçüm çıktıları (her satırın kaynak dosyası `olcumler.csv`'de yazılı) |
| `kanit/*.png` | Ekran görüntüleri: Spark UI, Kibana panosu, mimari şekli, kırılma deneyleri, ortam |
| `analiz/cikti/` | Toplu analiz sonuçları (`a1…a7*.csv`), grafikler (`grafik_*.png`), deney günlükleri ve ilerleme kayıtları |
| [kanit/senaryo.txt](kanit/senaryo.txt) | Grubun senaryo kartı |
| [docs/rapor.md](docs/rapor.md) | Dönem raporu (teslim sürümü, Markdown) |
| [sunum/sunum.md](sunum/sunum.md) | Sunum (6 slayt; her `## ` başlığı bir slayt) |
| `teslim_taslak/` | `./calistir.sh pdf` ile üretilen rapor ve sunum PDF'leri (depoya girmez) |

Belgeler (`docs/`):

| Dosya | Konu |
|---|---|
| `mimari.md`, `architecture.mmd`, `garanti_tablosu.md` | Z0 — mimari ve garanti tablosu |
| `olcek_hesaplari.md` | Z1 — ölçek ve eşik |
| `depolama.md` | Z2, Z4 — dosya biçimi, S3 düzeni |
| `bolumleme.md` | Z3 — bölümleme ve tekrarlar |
| `toplu_hat.md` | Z5 — Spark toplu iş |
| `mongodb_modeli.md` | Z6 — servis deposu |
| `delta_tablo.md` | Z7 — Delta Lake |
| `akis_hatti.md` | Z8 — akış hattı |
| `pano.md` | Z9 — Elasticsearch + Kibana |
| `veri_kalitesi.md` | Z10 — veri kalitesi ve KVKK |
| `kirilma_analizi.md` | Z11 — bu sistem nerede kırılır? |
| `proje_sorulari.md`, `veri_sozlugu.md` | Sorular ve veri sözlüğü |

---

## 13. Sorun çıkarsa

| Belirti | Neden | Çözüm |
|---|---|---|
| `s3` hep **unhealthy**, `spark` ve `araclar` başlamıyor | Docker Desktop 4.99'da kapsayıcı içinde `localhost` önce IPv6'ya (`::1`) çözülüyor, SeaweedFS yalnızca IPv4'te dinliyor | `docker-compose.override.yml` sağlık kontrolünü `127.0.0.1` yapar; bu dosyayı silmeyin. Docker Compose onu kendiliğinden okur |
| Kapsayıcı yeniden oluşturulunca Kafka konuları kayboldu | Kafka imajı varsayılan olarak `/tmp/kafka-logs`'a yazıyordu, birim boş kalıyordu | Override dosyasındaki `KAFKA_LOG_DIRS: /var/lib/kafka/data` bunu düzeltir (`kanit/kafka_kalicilik.txt`) |
| Akış işi hemen `UnknownTopicOrPartitionException` ile duruyor | Konu henüz yok; üretici onu ilk mesajla oluşturuyor (yarış durumu) | Önce konuyu oluşturun (§4) ya da `./calistir.sh baslat` / `akis` kullanın; ikisi de konuyu oluşturur |
| Akış işi `ClassNotFoundException … mongodb` ya da Kafka/Delta sınıfı bulamıyor | `--packages` / `--conf spark.jars.packages` varsayılan listenin **yerine** geçiyor | §8'deki tam listeyi verin (Kafka + hadoop-aws + Delta + Mongo bağlayıcısı) |
| Akış işi eski veriyi yeniden işlemiyor ya da ayarı değiştirdim ama etkisi yok | İş, checkpoint'teki (`s3a://islenmis/_checkpoint/`) offset'ten devam ediyor | Normal davranış. Baştan işlemek gerekirse `--etiket deneme1` ile **ayrı** bir checkpoint ve tablo yolu kullanın; asıl checkpoint'i silmeyin. Yeniden işleme güvenli: yazımlar anahtarla MERGE/replace |
| Kapsayıcı `exited (137)`, özellikle Elasticsearch | Docker'a ayrılan bellek yetmiyor | Docker belleğini artırın (§2). Pano işi bitince `docker compose --profile arama --profile pano stop kibana elasticsearch`. Aynı anda tek ağır iş çalıştırın |
| `port is already allocated` (9092, 8333, 4040, 9200, 5601, 27017) | Başka bir program ya da başka bir kopya aynı portu kullanıyor | O programı kapatın. Aynı projenin ikinci kopyası açıksa önce onu `docker compose stop` ile durdurun |
| `Conflict. The container name "/bsm461-kafka" is already in use` | Kit kapsayıcı adlarını sabit veriyor; başka bir klasördeki kopya aynı adları kullanıyor | Diğer kopyada `docker compose --profile servis down` (birimler ve veri kalır) |
| Windows'ta `./dogrula.sh: bad interpreter` ya da `$'\r': command not found` | Git, dosyaları Windows satır sonuna (CRLF) çevirdi | Klonlamadan önce `git config --global core.autocrlf input`; ya da `calistir.ps1` ve Python komutlarını kullanın |
| `calistir.ps1` çalışmıyor: "running scripts is disabled" | PowerShell betik izni | `Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass` |
| Apple M4/M5'te Java çöküyor (`SIGILL`) | JVM'in SVE algılaması | Kitin `JAVA_TOOL_OPTIONS: -XX:UseSVE=0` ayarı bunu çözer; değiştirmeyin |
| `CERTIFICATE_VERIFY_FAILED` | HTTPS taraması yapan antivirüs (ör. Avast) veya kurumsal proxy indirme bağlantısında farklı bir sertifika sunuyor olabilir | Hatayı veren bileşenin sertifika zincirini kontrol edin. Yönetilen bir bağlantıda kurumun veya güvenlik yazılımının doğrulanmış kök sertifikasını ilgili sistem ya da kapsayıcı güven deposuna ekleme prosedürünü izleyin |
| İlk Spark işi uzun süre "downloading" yazıyor | Kütüphaneler ilk kez iniyor (`spark-ivy` birimine) | Bekleyin; ikinci çalıştırmada inmez. İnternet bağlantısını kontrol edin |
| Çalıştırdıktan sonra `git status` `kanit/` ve `analiz/cikti/` altında değişiklik gösteriyor | Toplu iş, MongoDB sorguları ve veri kalitesi betiği ölçümlerini kanıt dosyalarına yazıyor | Bilerek yeni ölçüm almadıysanız `git checkout -- kanit analiz/cikti` ile geri alın |
| Kibana "Your data is not secure" uyarısı | Kitte güvenlik bilerek kapalı | Yerel çalışmada sorun değil |

Diğer kit sorunları: [KIT_README.md](KIT_README.md) §7.

---

## 14. Durdurma

```bash
./calistir.sh durdur
```

Uzun hâli: `docker compose --profile servis --profile arama --profile pano stop`. Devam etmek için `./calistir.sh baslat`.
`docker compose --profile servis down` kapsayıcıları kaldırır ama **veri birimlerde kalır**.

> ⚠️ **`docker compose down -v` kullanmayın.** Kafka, S3, MongoDB ve Elasticsearch verisinin **hepsini** siler ve geri alınamaz.

---

## 15. Kitten farklar ve depoya girmeyen dosyalar

Kitin altyapı dosyaları (`docker-compose.yml`, `spark-defaults.conf`, `log4j2.properties`, `araclar/`, `bin/`, `dogrula.sh`,
`KIT_README.md`) değiştirilmedi. Kitin iki iskelet işi ödevin istediği gibi geliştirildi: `is/toplu_is.py` (özgün hâli
`kanit/toplu_is_kit_orijinal.py.txt`) ve `is/akis_iskelet.py` (özgün hâli `kanit/akis_iskelet_kit_orijinal.py.txt`). Eklenenler:

| Dosya | Neden |
|---|---|
| `docker-compose.override.yml` | S3 sağlık kontrolü (IPv6), Kafka kalıcılığı ve MongoDB yama sürümü (§13) |
| `calistir.sh`, `calistir.ps1` | Kod yazmadan çalıştırmak için kısa yollar (§3) |
| `sunum/`, `docs/pdf/rapor.css` | Sunum kaynağı ve PDF biçim dosyaları (§11) |
| `is/`, `analiz/`, `pano/`, `docs/`, `kanit/` | Projenin işleri, ölçüm betikleri, pano, belgeler ve kanıtlar |
| `.gitignore` | Kitin satırları korundu; büyük veri ve önbellek kalıpları eklendi |

**Depoya girmeyen dosyalar:** Ham ve işlenmiş veri (yaklaşık 1,8 GB: S3'te `ham` 463 MB, `islenmis` 611 MB, `tablolar` 703 MB),
Kafka verisi, MongoDB ve Elasticsearch verisi, Spark kütüphane önbelleği Docker **birimlerinde** durur ve depoya girmez.
Hepsi §5–§10'daki komutlarla yeniden üretilir. `.gitignore` ayrıca `*.parquet`, `_delta_log/`, `_checkpoint/`, `__pycache__/`
ve `.DS_Store`'u dışarıda bırakır. Depodaki en büyük dosya `kanit/ortam.png` (1,8 MB); toplam ~6,7 MB.

---

## 16. Test durumu (Adım 17)

Ödev yönergesi bu adımı **en az kod yazan grup üyesinin** temiz bir klasörde yapmasını istiyor.

**2026-12-08 — GitHub'dan klonlama testi (Ömer):** Ömer kendi terminalinde depoyu GitHub'dan klonladı ve §3'ü baştan sona
kendisi yazarak çalıştırdı (Claude adımları anlattı). Sonuç ✅: veri 3.000.000 satır, toplu iş 29,2 sn ve ürün 1 payı %20,11,
MongoDB p99 ≤ 0,223 ms, akış doğrulaması kayıp 0 · iki kez 0 · stok farkı 0 (496 ürün). Notlar: testi yapan Ömer, katkı tablosuna göre grubun
en az kod yazan üyesidir (Z0, Z1, Z12, ortam kurulumu); aynı Mac'te yapıldı ve Docker imajları önbellekteydi; ayrı proje adı
`bsm461adim17` kullanıldı. **Bulunan hata:** uretici ve akis Ctrl+C ile kapsayıcının içinde durmuyordu → `calistir.sh`
düzeltildi ve düzeltme test edildi; §3'e "üreticiyi durdurduktan sonra ~40 sn bekle" notu eklendi.
Ayrıntı: [kanit/adim17_omer_test.txt](kanit/adim17_omer_test.txt).

Aşağıdaki tablo, Claude'un (yapay zekâ) 2026-12-07'de yaptığı bir **provadır**: depoya girecek dosyalar boş bir klasöre kopyalandı,
asıl verilere dokunmamak için ayrı bir Docker proje adıyla (`bsm461temiz`) çalıştırıldı ve yalnızca bu README izlendi.
Ayrıntı: [kanit/temiz_kurulum_testi.txt](kanit/temiz_kurulum_testi.txt).

| # | README adımı | Komut | Sonuç |
|---|---|---|---|
| 1 | §3 / §4 Servisleri başlat + Kafka konusu | `./calistir.sh baslat` | ✅ 13 sn; `Created topic satislar.` (imajlar bu bilgisayarda zaten vardı, **ilk indirme denenmedi**) |
| 2 | §11 Çekirdek doğrulama | `./calistir.sh dogrula` | ✅ Kafka, S3, DuckDB, MongoDB 7.0.48 |
| 3 | §11 Spark doğrulama | `./dogrula.sh --tam` | ✅ 73 sn (Spark kütüphaneleri yeni birime indi); Parquet, Delta, Kafka ✅ |
| 4 | §5 Geçmiş veri | `./calistir.sh veri` | ✅ 17 sn; 3.000.000 satır, içinde 5.877 tekrar |
| 5 | §6 Toplu iş | `./calistir.sh toplu` | ✅ 31 sn; A1–A7 yazıldı, ürün 1 payı %20,11. **Bulgu:** `kanit/olcumler.csv`'ye 9 satır ekledi → README'ye uyarı eklendi |
| 6 | §6 MongoDB yükleme | `./calistir.sh mongo` | ✅ indeksler kuruldu |
| 7 | §6 MongoDB sorguları | `./calistir.sh sorgu` | ✅ bütün p99 < 1 ms (sınır 200 ms). `olcumler.csv`'ye 32 satır ekledi |
| 8 | §8 Akış işi (Delta + MongoDB) | `./calistir.sh akis 270` | ✅ 5 sorgu başladı (Mongo bağlayıcısı yeni birime indi), kritik stok uyarısı göründü, "süre doldu" ile durdu |
| 9 | §7 Canlı üretici | `./calistir.sh uretici 40 120` (akışla aynı anda) | ✅ 4.800 olay |
| 10 | §11 Akış doğrulama | `./calistir.sh akis-dogrula` | ✅ 4.812 mesaj, 12 kopya ayıklandı; kayıp 0, iki kez 0, stok farkı 0 ürün |
| 11 | §10 ES + Kibana + pano | `./calistir.sh pano` | ✅ 24 sn; 4 indeks, toplu 4.940 + akış 447 belge, hata 0; "Satış ve Stok Takibi" panosu Kibana'da var (ekran görüntüsü alınmadı) |
| 12 | §9 `mongosh` örnek sorguları | `docker compose exec mongo mongosh bsm461` | ✅ dört sorgu da sonuç döndürdü (`-T --eval` ile, etkileşimsiz) |
| 13 | §11 Çapraz doğrulama | `python analiz/satis_analiz.py` (araclar) | ✅ 6 / 6 eşleşti |
| 14 | §11 Veri kalitesi sayımı | `python analiz/veri_kalitesi.py` (araclar) | ✅ |
| 15 | §11 Rapor sayı kontrolü | `./calistir.sh kontrol` | ✅ bulunamayan 0, eksik resim 0 |
| 16 | §14 Durdurma | `./calistir.sh durdur` | ✅ veri birimleri duruyor |
| 17 | §11 Rapor ve sunum PDF'i (2026-12-10, ayrı çalıştırma) | `./calistir.sh pdf` | ✅ rapor 27 sayfa (Kapak–§13: 24), sunum 6 slayt |
| — | `pano-canli`, `durum`, `--onbellek kapali`, `--bekle`, `--cikti delta` | | **test edilmedi** (bu provada) |
| — | Windows: `calistir.ps1`, `.wslconfig`, `core.autocrlf` | | Bu Mac provasında denenmedi. Sonraki Windows kurulumu ekip tarafından bildirildi. |
| — | GitHub'dan gerçek `git clone` | | ✅ 2026-12-08, Ömer (yukarıdaki not) |
| — | Sıfırdan imaj indirme ve `araclar` imajını derleme | | Bu Mac provasında imajlar önbellekteydi. Sonraki Windows ilk indirme testi ekip tarafından bildirildi. |
| — | Grafikleri yeniden çizme (`analiz/grafikler.py`, bilgisayarın Python'u) | | **test edilmedi** |

> Daha güçlü bir kanıt için aynı adımlar başka bir bilgisayarda (imajlar önbellekte olmadan) tekrarlanabilir; bu yapılmadı.
