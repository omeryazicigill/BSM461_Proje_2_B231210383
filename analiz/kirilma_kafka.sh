#!/usr/bin/env bash
# Z11 · Kırılma deneyi A: akış çalışırken Kafka 60 sn DURDURULUR.
# Asıl veriye dokunmaz: ayrı konu (deney-kirilma), ayrı checkpoint/tablolar (--etiket kirilma),
# ayrı MongoDB veritabanı (bsm461_kirilma). Hiçbir şey silinmez; Kafka "stop" ile durur, "start" ile döner
# (KAFKA_LOG_DIRS birimde olduğu için veri korunur, docs/garanti_tablosu.md).
# Akış:
#   1) akış işi başlar (tetik 10 sn, Delta + MongoDB)      2) üretici başlar (40 olay/sn, 240 sn)
#   3) ~60 sn sonra: docker compose stop kafka              4) 60 sn bekle, gözlem (üretici/iş günlükleri)
#   5) docker compose start kafka, sağlıklı olana kadar bekle
#   6) üretici biter; iş ölmüşse AYNI checkpoint'le yeniden başlatılır ve kuyruğu boşaltır
#   7) akis_dogrula.py: Kafka ↔ defter ↔ stok ↔ MongoDB (kayıp / tekrar var mı?)
# Kullanım: ./analiz/kirilma_kafka.sh     (çıktılar: kanit/kirilma-deneyi-kafka.txt, analiz/cikti/kirilma_*)
set -u
cd "$(dirname "$0")/.."
KONU=deney-kirilma; ETIKET=kirilma; MDB=bsm461_kirilma
PAKET=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.1,org.mongodb.spark:mongo-spark-connector_2.12:10.4.1
C=analiz/cikti
GUNLUK=kanit/kirilma-deneyi-kafka.txt
: > "$GUNLUK"
zaman() { date -u +%H:%M:%S; }
not_al() { echo "[$(zaman)] $*" | tee -a "$GUNLUK"; }
is_baslat() {   # $1 = günlük dosyası, $2 = süre (sn)
  docker compose exec -T spark spark-submit --conf spark.jars.packages=$PAKET is/akis_iskelet.py --sablon satis \
      --cikti tam --konu $KONU --etiket $ETIKET --mongo-db $MDB --tetik "10 seconds" --sure "$2" \
      --ilerleme-dosyasi /kit/$C/kirilma_ilerleme.jsonl > "$1" 2>&1 &
}
is_canli() { docker compose exec -T spark bash -c 'for p in /proc/[0-9]*; do tr "\0" " " < $p/cmdline 2>/dev/null | grep -q "SparkSubmit.*akis_iskelet" && echo var && break; done' | grep -q var; }
bellek() { docker stats --no-stream --format '   {{.Name}} {{.MemUsage}}' | grep -E 'spark|kafka|araclar|s3|mongo' | tee -a "$GUNLUK"; }

rm -f $C/kirilma_ilerleme.jsonl
not_al "Z11 deney A — Kafka durdurma · konu $KONU · etiket $ETIKET · mongo $MDB"
not_al "1. akış işi başlıyor (tetik 10 sn, --sure 420)"
is_baslat $C/kirilma_is_1.log 420
until grep -q "başlayan sorgular" $C/kirilma_is_1.log 2>/dev/null; do sleep 2; done
not_al "   iş hazır"

not_al "2. üretici başlıyor (40 olay/sn, 240 sn)"
docker compose exec -T araclar python araclar/uretici.py --grup B231210383 --sablon satis --konu $KONU \
    --hiz 40 --sure 240 > $C/kirilma_uretici.log 2>&1 &
URETICI=$!
sleep 60
not_al "   kesintiden önce bellek:"; bellek

not_al "3. KAFKA DURDURULUYOR: docker compose stop kafka"
docker compose stop kafka 2>&1 | tail -1 | tee -a "$GUNLUK"
DUR=$(date +%s)
not_al "   durdu ($(docker compose ps -a --format '{{.Name}} {{.Status}}' | grep kafka))"
for t in 20 40 60; do
  sleep 20
  not_al "   kesinti +${t} sn · iş canlı mı: $(is_canli && echo evet || echo HAYIR) · üretici son satır: $(grep -v GETPID $C/kirilma_uretici.log | tail -1)"
done
not_al "   kesinti sırasında iş günlüğündeki hata/uyarı satırları (ilk 8):"
grep -n -i -E "error|exception|timeout|fail|disconnect|❌" $C/kirilma_is_1.log | grep -v -i "CaseInsensitive" | head -8 | cut -c1-260 | tee -a "$GUNLUK"
not_al "   kesinti sırasında üretici hataları (ilk 5):"
grep -i -E "fail|error|down|timed out" $C/kirilma_uretici.log | head -5 | cut -c1-220 | tee -a "$GUNLUK"

not_al "4. KAFKA BAŞLATILIYOR: docker compose start kafka"
docker compose start kafka 2>&1 | tail -1 | tee -a "$GUNLUK"
until docker compose ps --format '{{.Name}} {{.Status}}' | grep kafka | grep -q healthy; do sleep 2; done
not_al "   Kafka sağlıklı · kesinti süresi $(( $(date +%s) - DUR )) sn"

wait $URETICI
not_al "5. üretici bitti: $(grep -v GETPID $C/kirilma_uretici.log | tail -1)"
if is_canli; then
  not_al "   akış işi kesintiden SAĞ ÇIKTI, --sure dolana kadar bekleniyor"
  until grep -q -E "süre doldu|❌" $C/kirilma_is_1.log; do sleep 5; done
  sleep 5
else
  not_al "   akış işi kesintide DURMUŞ. Son satırlar:"
  grep -v -E "WARN CaseInsensitive|Scaling row" $C/kirilma_is_1.log | tail -6 | cut -c1-300 | tee -a "$GUNLUK"
  not_al "6. akış işi AYNI checkpoint'le yeniden başlatılıyor (--sure 120, kuyruğu boşaltır)"
  is_baslat $C/kirilma_is_2.log 120
  until grep -q -E "süre doldu|❌" $C/kirilma_is_2.log 2>/dev/null; do sleep 5; done
  sleep 5
fi
not_al "   iş 1 sonu: $(grep -E 'süre doldu|❌' $C/kirilma_is_1.log | tr '\n' ' ' | cut -c1-300)"
[ -f $C/kirilma_is_2.log ] && not_al "   iş 2 sonu: $(grep -E 'süre doldu|❌' $C/kirilma_is_2.log | tr '\n' ' ' | cut -c1-300)"

not_al "7. doğrulama: akis_dogrula.py --konu $KONU --etiket $ETIKET --mongo-db $MDB"
docker compose exec -T spark spark-submit --conf spark.jars.packages=$PAKET is/akis_dogrula.py --konu $KONU --etiket $ETIKET --mongo-db $MDB \
    --tekrar-etkisi 2>&1 | grep -v -E "WARN|Scaling row|^\s*$" | tail -25 | tee -a "$GUNLUK"
not_al "bitti"
