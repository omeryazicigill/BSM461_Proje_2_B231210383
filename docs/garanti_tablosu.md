# Garanti tablosu — Z0 (grup B231210383)

Her ok (O1…O17) [`mimari.md`](mimari.md) ve [`architecture.mmd`](architecture.mmd) dosyalarındaki numaralarla aynıdır.

Değerlerin kaynağı üç türlü:
- **Kit:** `docker-compose.yml`, `uretici.py` ya da kitin kendi belgesi (`KIT_README.md` §8).
- **Gözlem:** Bu bilgisayarda gördüğümüz bir şey. Kaynağı yanında yazıyor.
- **Öneri:** Üretim için bizim önerimiz, henüz denenmedi.

Hiçbiri performans ölçümü değildir. Ağ bölünmesi davranışları kitte henüz **denenmedi** (Z11'de denenecek).

## 1. Bileşen başına kopya sayısı

| Bileşen | Kitte (tek bilgisayar) | Üretim önerisi |
|---|---|---|
| Kafka | 1 broker, `replication factor = 1`, offsets konusu da 1 kopya (`docker-compose.yml`) | 3 broker, `replication.factor=3`, `min.insync.replicas=2`, `unclean.leader.election.enable=false` |
| S3 (SeaweedFS) | Tek düğüm, çoğaltma yok. **Gözlem:** S3 günlüğünde `replicaPlacement:000` | Çok düğümlü, çoğaltmalı ya da silme kodlamalı (erasure coding) depo |
| Spark | `local[*]`: sürücü ve yürütücüler aynı süreçte, küme yok | Küme (ör. 1 sürücü + N yürütücü). Durum checkpoint'i çoğaltmalı depoda |
| Delta Lake | Altındaki S3 kadar: 1 kopya | Altındaki deponun çoğaltması (S3 ile aynı) |
| MongoDB | Tek düğüm, replica set yok (`docker-compose.yml`) | 3 üyeli replica set, `writeConcern: majority` |
| Elasticsearch | Tek düğüm, replika 0 (`KIT_README.md` §8) | En az 3 düğüm, her shard için 1 replika |
| Kibana | 1 | 1–2 (durumsuz, ES'e bağlı) |

## 2. Bağlantı başına garantiler

| Ok | Bağlantı | ① Kaç kopya (kit → öneri) | ② Sıra garantisi | ③ Ağ bölünürse ne olur? |
|---|---|---|---|---|
| O1 | uretici → Kafka | 1 → 3 | Yalnızca **aynı bölüm içinde** sıra korunur. Anahtar `urun_id` olduğu için **aynı ürünün olayları sıralıdır**. Ürünler ve bölümler arasında genel sıra yoktur. İdempotent üretici yeniden denemelerde sırayı ve tekilliği korur. Ama üreticinin **bilerek** gönderdiği tekrarları engellemez, çünkü onlar ayrı `produce` çağrısıdır (`uretici.py` satır 296–297) | Kit: broker'a ulaşılamazsa yazma durur, üretici yeniden dener. Süre dolarsa mesaj hata verir. **Öneri (RF=3, min.insync=2):** Lider tarafında 2'den az eşzamanlı kopya kalırsa `acks=all` yazmalar reddedilir. Kafka bu durumda kullanılabilirlik yerine **tutarlılığı** seçer |
| O2 | uretici → S3 ham (toplu) | 1 → çoğaltmalı | Dosya (nesne) içinde satır sırası yazıldığı gibidir. Dosyalar arasında sıra yoktur. `olay_zamani` sırası garanti değildir, saatler rastgele seçilir (`uretici.py` satır 340–341) | Tek bir `put_object` ya tamamen yazılır ya hiç yazılmaz. Bölünmede istek hata verir, üretici durur. Yarım kalan bir çalıştırma bazı günleri yazmış, bazılarını yazmamış olabilir |
| O3 | uretici → S3 stok/boyut CSV | 1 → çoğaltmalı | Sıra önemsiz: anahtar tablolar | O2 ile aynı. Dosya tek parça yazılır |
| O4 | Kafka → Spark Streaming | 1 → 3 | Bölüm içinde offset sırası. Spark bir mikro-yığındaki bölümleri paralel işler, genel sıra yoktur. Olay zamanı sırası watermark ile ele alınır | Spark Kafka'ya ulaşamazsa sorgu hata verir ya da bekler. Yeniden başlayınca checkpoint'teki offset'ten devam eder. Kaynak tarafı **en az bir kez** (at-least-once) okur |
| O5 | S3 boyut/stok → Spark Streaming | 1 → çoğaltmalı | Sıra önemsiz | Okuma hata verir, sorgu başlayamaz ya da yeniden denenir |
| O6 | Spark Streaming → checkpoint (S3) | 1 → çoğaltmalı | Mikro-yığın numarası artan sırayla yazılır | Checkpoint yazılamazsa yığın tamamlanmaz. Yeniden başlayınca son tamamlanan yığından devam edilir. **Checkpoint kaybolursa durum ve offset'ler de kaybolur** |
| O7 | Spark Streaming → Delta | 1 → çoğaltmalı | Delta işlem günlüğü (`_delta_log`) sürümleri doğrusal ve artan sıradadır | Bir yığının yazısı ya **tamamen** görünür olur (commit) ya da hiç görünmez. Checkpoint ile birlikte Delta sink yeniden denenen yığını iki kez işlemez (Spark belgesine göre **tam bir kez**). Bu davranış bizim kurulumumuzda **henüz denenmedi** (Z7/Z8) |
| O8 | Spark Streaming → MongoDB (**?**) | 1 → 3 (replica set) | Belge düzeyinde son yazan kazanır. Sıra, yazma yöntemine bağlı (**?**) | Yazma hata verir, yığın yeniden denenir. Yeniden deneme **en az bir kez** demektir. Sonucun doğru kalması için `urun_id` / (`magaza_id`, `saat`) anahtarıyla **upsert** (idempotent yazma) önerilir. Öneri: `writeConcern: majority` ile azınlık tarafına yazma kabul edilmez |
| O9 | Spark Streaming → Elasticsearch (**?**) | 1 (replika 0) → shard başına 1 replika | Sıra yok. Aynı `_id` ile yeniden yazma eskisinin üstüne yazar | Yazma hata verir ve yeniden denenir (en az bir kez). Belge `_id` değeri sabit seçilirse tekrar oluşmaz. ES yazılanı yaklaşık 1 sn sonra aranabilir yapar (near real-time) |
| O10 | S3 ham → Spark toplu | 1 → çoğaltmalı | Sıra yok. Gerekirse sorguda `ORDER BY` | Görev hata verir, Spark görevi yeniden dener. Tamamen başarısız olursa iş durur, kısmi sonuç yazılmaz (Delta'ya yazıyorsa) |
| O11 | S3 boyut → Spark toplu | 1 → çoğaltmalı | Sıra önemsiz | O10 ile aynı |
| O12 | Spark toplu → Parquet (`islenmis`) | 1 → çoğaltmalı | Dosya sırası yok | Düz Parquet yazısı **atomik değildir**. İş yarıda kesilirse klasörde yarım dosyalar kalabilir. Bu, Delta'ya geçmenin bir nedeni (Z7) |
| O13 | Parquet → Delta (`tablolar`) | 1 → çoğaltmalı | Doğrusal sürüm sırası | Commit ya tamamen olur ya hiç olmaz, yarım kalan iş görünmez. Kit tek yazıcılı. Birden çok kümeden aynı anda yazmak S3'te ek kilit ayarı ister (**kapsam dışı**) |
| O14 | Spark toplu → MongoDB (**?**) | 1 → 3 | O8 ile aynı | O8 ile aynı |
| O15 | Spark toplu → Elasticsearch (**?**) | 1 → +1 replika | O9 ile aynı | O9 ile aynı |
| O16 | Elasticsearch → Kibana | 1 → +1 replika | Sorgu sırası, sorgudaki sıralamadır | Kibana ES'e ulaşamazsa pano hata gösterir, veri değişmez. Replika varsa okuma diğer düğümden sürer |
| O17 | MongoDB → servis sorgusu | 1 → 3 | — | Kit: tek düğüm, erişilemezse sorgu hata verir. **Öneri:** Okuma `primary`'den yapılırsa çoğunluğu kaybeden tarafta okuma da durur. `secondaryPreferred` seçilirse okumak mümkün olur, ama sonuç biraz eski olabilir |

## 3. Kitin tek bilgisayar sadeleştirmeleri

Kitin kendi listesi `KIT_README.md` §8'de. Buna bu bilgisayarda yaptığımız bir gözlemi ekledik.

| Sadeleştirme (kitte) | Sonucu | Üretimde ne olmalı |
|---|---|---|
| Kafka tek düğüm, RF = 1 | Broker ölürse veri kaybolur ve yazma durur | 3 broker, RF = 3, `min.insync.replicas = 2` |
| S3 tek düğüm, çoğaltma yok | Disk bozulursa ham veri, Delta tabloları ve checkpoint birlikte kaybolur | Çoğaltmalı ya da silme kodlamalı nesne deposu |
| Spark `local[*]` | Gerçek küme yok. Paralellik bilgisayarın 10 çekirdeğiyle sınırlı (`docker info` → `CPUs=10`). Makine durursa iş durur | Küme yöneticisi (YARN, Kubernetes, Standalone), birden çok yürütücü |
| Elasticsearch tek düğüm, replika 0 | Küme yeşil ya da sarı görünür, ama kopyası yoktur | En az 3 düğüm, replika ≥ 1 |
| MongoDB tek düğüm (replica set yok) | Çoğaltma da otomatik devralma (failover) da yok | 3 üyeli replica set |
| Güvenlik kapalı (şifre ve TLS yok) | Kit asla internete açık bir makinede çalıştırılmamalı | Kimlik doğrulama, TLS, yetkilendirme, gizli anahtar yönetimi |
| **Gözlem:** Kafka verisi diskte birimde (volume) değil | `kafka-log-dirs.sh` Kafka'nın `logDir` olarak `/tmp/kafka-logs` kullandığını gösteriyor. Compose dosyasının bağladığı `/var/lib/kafka/data` birimi **boş** (`ls -la` ile görüldü). Yani Kafka verisi kapsayıcının içinde duruyor: `docker compose stop`/`start` ile korunur, ama kapsayıcı yeniden oluşturulursa (ör. `docker compose down` + `up`) **silinir** | Kafka günlük dizini kalıcı ve çoğaltmalı diskte olmalı. **Düzeltildi (2026-11-19):** `docker-compose.override.yml` dosyasına `KAFKA_LOG_DIRS: /var/lib/kafka/data` eklendi. `kafka-log-dirs.sh` artık `/var/lib/kafka/data` gösteriyor. Test mesajı `docker compose up -d --force-recreate kafka` sonrasında da okundu (`kanit/kafka_kalicilik.txt`). Kitin özgün davranışı bir **Z11 bulgusu** olarak burada kayıtlı |

## 4. CAP — ilk taslak

Z3'te kesinleşecek. Bu bölüm bir ölçüm değil, belgelere ve yapılandırmaya dayalı bir ön değerlendirme.

| Bileşen | Bölünmede seçimi (ilk taslak) | Gerekçe |
|---|---|---|
| Kafka (`acks=all`, `min.insync.replicas=2`) | **CP** | Yeterli kopya yoksa yazmayı reddeder |
| MongoDB (`writeConcern: majority`, `primary` okuma) | **CP** | Çoğunluğu olmayan taraf yazı kabul etmez |
| Elasticsearch | Daha çok **CP** | Ana düğüm seçimi çoğunluk ister. Replika okumaları kısa süre eski veri döndürebilir |
| S3 (SeaweedFS) | Yapılandırmaya bağlı (**?**) | Z3/Z4'te incelenecek |
| Delta Lake | Tek yazıcıda tutarlı (atomik commit) | Altındaki deponun garantilerine dayanır |
