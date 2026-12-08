#!/usr/bin/env bash
# Z8 · Kafka konu tasarımı için ölçüm (Adım 11).
# Ne yapar?
#   1) Üreticiyi kartın tepe hızında (320 olay/sn) ve 2 katında (640 olay/sn) 60'ar saniye çalıştırır.
#   2) Aynı anda bir tüketici grubu konuyu okur. Üretim bitince grubun gecikmesine (lag) bakılır:
#      lag 0 ise tüketici üreticiye yetişmiştir.
#   3) Her turdan önce ve sonra bölüm başına son offset'i (mesaj sayısını) yazar.
#   4) Sonunda konuyu baştan sona okuyarak tüketicinin en yüksek okuma hızını ölçer (kafka-consumer-perf-test).
# Kullanım:  ./analiz/kafka_konu_olcum.sh <konu> <tur_etiketi>   → çıktı ekrana; kanit/ altına tee ile kaydedin.
set -u
cd "$(dirname "$0")/.."
KONU="${1:-satislar}"
ETIKET="${2:-olcum}"
K="docker compose exec -T kafka /opt/kafka/bin"

ofsetler() {   # bölüm başına son offset (= o bölüme yazılan mesaj sayısı, konu yeni ise)
  $K/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$KONU" --time -1 2>/dev/null
}

for HIZ in 320 640; do
  GRUP="olcum-${ETIKET}-${HIZ}"
  echo "════ hız $HIZ olay/sn · 60 sn · tüketici grubu $GRUP ════"
  echo "-- önce (bölüm:son_offset)"; ofsetler
  # Tüketici: üretim boyunca konuyu okur, 20 sn yeni mesaj gelmezse kapanır. Yalnızca yeni mesajları okur (latest).
  $K/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic "$KONU" --group "$GRUP" \
      --timeout-ms 20000 > /dev/null 2>&1 &
  TUK=$!
  sleep 5                                         # tüketici gruba katılsın
  BAS=$(python3 -c "import time;print(time.time())")
  docker compose exec -T araclar python araclar/uretici.py --grup B231210383 --sablon satis \
      --hiz "$HIZ" --sure 60 2>&1 | tail -2
  BIT=$(python3 -c 'import time;print(time.time())')
  echo "-- üretici duvar saati süresi: $(python3 -c "print(round($BIT-$BAS,1))") sn"
  echo "-- sonra (bölüm:son_offset)"; ofsetler
  sleep 3
  echo "-- tüketici grubu gecikmesi (üretim bittikten ~3 sn sonra)"
  $K/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$GRUP" 2>/dev/null \
      | awk 'NR==1 || /satislar/ {print $2, $3, $4, $5, $6}'
  wait $TUK
done

echo "════ tüketici en yüksek okuma hızı (konunun tamamı, baştan) ════"
TOPLAM=$(ofsetler | awk -F: '{s+=$3} END {print s}')
echo "konudaki toplam mesaj: $TOPLAM"
$K/kafka-consumer-perf-test.sh --bootstrap-server localhost:9092 --topic "$KONU" \
    --messages "$TOPLAM" --group "perf-${ETIKET}-$(date +%s)" --timeout 30000 2>/dev/null
