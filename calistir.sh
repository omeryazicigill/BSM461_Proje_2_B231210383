#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# calistir.sh — projeyi tek komutla çalıştırmak için kısa yollar (grup B231210383, şablon satis)
#
# Kullanım:   ./calistir.sh <komut> [seçenek]
# Komutların listesi için:   ./calistir.sh yardim
#
# Bu betik yeni bir şey yapmaz; README.md'deki docker compose komutlarını sırayla çağırır.
# Windows PowerShell için aynı komutlar: calistir.ps1
# ─────────────────────────────────────────────────────────────────────────────
set -u
cd "$(dirname "$0")"          # betik hangi klasörden çağrılırsa çağrılsın proje klasöründe çalış

GRUP="B231210383"             # grubumuzun kodu: bütün üretici komutlarında bu kullanılır
SABLON="satis"
KONU="satislar"               # Kafka konusu (6 bölüm, docs/akis_hatti.md §1)

# Akış işi MongoDB'ye de yazacaksa Spark'a bütün paket listesi verilmeli
# (--conf spark.jars.packages, spark-defaults.conf'taki listeyi DEĞİŞTİRİR, ona eklemez).
PAKETLER="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.1,org.mongodb.spark:mongo-spark-connector_2.12:10.4.1"

# Bütün profiller: servis = MongoDB, arama = Elasticsearch, pano = Kibana
TUM_PROFILLER="--profile servis --profile arama --profile pano"

# Uzun süren komutlar (uretici, akis, pano-canli) Ctrl+C ile durdurulur. "exec -T" ile Ctrl+C yalnızca
# bilgisayardaki docker istemcisini kapatıyor, kapsayıcının içindeki süreç ÇALIŞMAYA DEVAM EDİYORDU
# (2026-12-08 Adım 17 testinde bulundu: üretici Ctrl+C'den sonra Kafka'ya yazmayı sürdürdü).
# Terminalden çalıştırılınca -T verilmez; Docker bir TTY açar ve Ctrl+C içerideki sürece iletilir.
CTRLC_T="-T"
if [ -t 0 ] && [ -t 1 ]; then CTRLC_T=""; fi

komut="${1:-yardim}"
shift || true

# Docker açık mı? Değilse anlaşılır bir hata ver.
docker_kontrol() {
  if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker çalışmıyor. Docker Desktop'ı açın, 'Engine running' yazısını bekleyip yeniden deneyin."
    exit 1
  fi
}

# Kafka konusunu (yoksa) 6 bölümle oluşturur. Konu yokken başlayan akış işi çöker (docs/kirilma_analizi.md §C).
konu_olustur() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$KONU" --partitions 6 --replication-factor 1 2>&1 | grep -v JAVA_TOOL_OPTIONS
}

case "$komut" in
  baslat)        # Kafka + S3 + Spark + araçlar + MongoDB'yi başlatır, konuyu hazırlar
    docker_kontrol
    docker compose --profile servis up -d || exit 1
    konu_olustur
    echo "✅ Servisler başladı. Şimdi: ./calistir.sh dogrula"
    ;;

  dogrula)       # Her servis ayakta mı? (Kafka, S3, DuckDB, MongoDB; açıksa Elasticsearch)
    docker compose exec -T araclar python araclar/dogrula.py
    ;;

  veri)          # Geçmiş (toplu) veriyi S3'e üretir. Varsayılan 3.000.000 olay / 14 gün (raporun verisi)
    adet="${1:-3000000}"
    echo "S3'e $adet olay yazılıyor (14 gün). Dikkat: s3://ham/satis altındaki eski toplu veri silinip yeniden yazılır."
    docker compose exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon "$SABLON" --toplu "$adet" --gun 14
    ;;

  toplu)         # Spark toplu işi: temizleme → Parquet + Delta → analizler A1–A7 (analiz/cikti/)
    docker compose exec -T spark spark-submit is/toplu_is.py --sablon "$SABLON"
    ;;

  mongo)         # Toplu sonuçları MongoDB'ye yükler (tekrar çalıştırmak güvenli)
    docker compose exec -T araclar python is/mongodb_yukle.py
    ;;

  sorgu)         # MongoDB servis sorgularını çalıştırır ve sürelerini yazar
    docker compose exec -T araclar python is/mongodb_sorgular.py
    ;;

  uretici)       # Canlı satış üreticisi → Kafka. Seçenek: hız (olay/sn, varsayılan 40) ve süre (sn, 0 = Ctrl+C'ye kadar)
    hiz="${1:-40}"; sure="${2:-0}"
    konu_olustur
    docker compose exec $CTRLC_T araclar python araclar/uretici.py --grup "$GRUP" --sablon "$SABLON" --hiz "$hiz" --sure "$sure"
    ;;

  akis)          # Spark akış işi → Delta + MongoDB. Seçenek: süre (sn, 0 = Ctrl+C'ye kadar)
    sure="${1:-0}"
    konu_olustur
    docker compose exec $CTRLC_T spark spark-submit --conf spark.jars.packages="$PAKETLER" \
      is/akis_iskelet.py --sablon "$SABLON" --cikti tam --sure "$sure"
    ;;

  akis-dogrula)  # Akışın yazdığı tabloları Kafka'daki gerçek veriyle karşılaştırır (kayıp / iki kez / stok farkı)
    docker compose exec -T spark spark-submit is/akis_dogrula.py --konu "$KONU"
    ;;

  pano)          # Elasticsearch + Kibana'yı açar, verileri ES'e aktarır, panoyu Kibana'ya yükler
    docker_kontrol
    docker compose $TUM_PROFILLER up -d || exit 1
    echo "Kibana'nın açılması bekleniyor (1–3 dk)..."
    for i in $(seq 1 60); do
      if curl -s http://localhost:5601/api/status | grep -q '"level":"available"'; then break; fi
      sleep 5
    done
    docker compose exec -T araclar python analiz/es_aktar.py --akis-db bsm461 || exit 1
    curl -s -X POST "http://localhost:5601/api/saved_objects/_import?overwrite=true" \
      -H "kbn-xsrf: true" --form file=@pano/kibana_pano.ndjson > /dev/null \
      && echo "✅ Pano yüklendi: http://localhost:5601/app/dashboards#/view/satis-ve-stok-takibi"
    ;;

  pano-canli)    # Akış çalışırken ES'i 30 sn'de bir günceller (Ctrl+C ile durur)
    docker compose exec $CTRLC_T araclar python analiz/es_aktar.py --yalniz-akis --akis-db bsm461 --dongu 30
    ;;

  kontrol)       # Rapordaki sayıları kanıt dosyalarıyla karşılaştırır → kanit/rapor_sayi_kontrol.txt
    docker compose exec -T araclar python analiz/rapor_sayi_kontrol.py
    ;;

  durdur)        # Bütün servisleri durdurur. VERİ SİLİNMEZ. Devam etmek için: ./calistir.sh baslat
    docker compose $TUM_PROFILLER stop
    ;;

  durum)         # Hangi kapsayıcı çalışıyor, ne kadar bellek kullanıyor?
    docker compose $TUM_PROFILLER ps
    docker stats --no-stream
    ;;

  pdf)           # Rapor ve sunum PDF'lerini üretir (yalnızca Mac: pandoc + Google Chrome gerekir) → teslim_taslak/
    PANDOC="$(command -v pandoc || echo /opt/anaconda3/bin/pandoc)"
    CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
    [ -x "$PANDOC" ] || { echo "❌ pandoc bulunamadı (Anaconda ile gelir)."; exit 1; }
    [ -x "$CHROME" ] || { echo "❌ Google Chrome bulunamadı."; exit 1; }
    mkdir -p teslim_taslak
    gecici="$(mktemp -d)"
    (cd docs && "$PANDOC" rapor.md -f gfm -t html5 -s --embed-resources --resource-path=. \
       --css pdf/rapor.css --metadata pagetitle="BSM461_Proje_2_$GRUP" -o "$gecici/rapor.html") || exit 1
    (cd sunum && "$PANDOC" sunum.md -f markdown -t html5 -s --section-divs --embed-resources --resource-path=. \
       --css sunum.css --metadata pagetitle="BSM461_Proje_2_${GRUP}_sunum" -o "$gecici/sunum.html") || exit 1
    for ad in rapor sunum; do
      hedef="teslim_taslak/BSM461_Proje_2_$GRUP.pdf"; [ "$ad" = sunum ] && hedef="teslim_taslak/BSM461_Proje_2_${GRUP}_sunum.pdf"
      "$CHROME" --headless=new --disable-gpu --no-pdf-header-footer --user-data-dir="$gecici/chrome" \
        --print-to-pdf="$hedef" "file://$gecici/$ad.html" > /dev/null 2>&1
      echo "✅ $hedef"
    done
    rm -rf "$gecici"
    ;;

  *)
    cat <<'YARDIM'
Kullanım: ./calistir.sh <komut>

  baslat               Servisleri başlat (Kafka, S3, Spark, araçlar, MongoDB) ve Kafka konusunu hazırla
  dogrula              Servisler çalışıyor mu?
  veri [adet]          Geçmiş veriyi üret (varsayılan 3000000 olay, 14 gün)
  toplu                Spark toplu işi (temizleme, Parquet, Delta, analizler)
  mongo                Toplu sonuçları MongoDB'ye yükle
  sorgu                MongoDB servis sorgularını ve sürelerini göster
  uretici [hız] [sn]   Canlı satış üreticisi (varsayılan 40 olay/sn, Ctrl+C'ye kadar)
  akis [sn]            Spark akış işi (Delta + MongoDB), ayrı bir terminalde
  akis-dogrula         Akış sonuçlarını Kafka'daki veriyle karşılaştır
  pano                 Elasticsearch + Kibana'yı aç, verileri aktar, panoyu yükle
  pano-canli           Akış çalışırken panoyu 30 sn'de bir güncelle
  kontrol              Rapordaki sayıları kanıtlarla karşılaştır
  pdf                  Rapor ve sunum PDF'lerini teslim_taslak/ klasörüne üret (Mac)
  durum                Kapsayıcılar ve bellek kullanımı
  durdur               Hepsini durdur (veri silinmez)
YARDIM
    ;;
esac
