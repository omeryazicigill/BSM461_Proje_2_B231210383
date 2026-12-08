#!/usr/bin/env bash
# Z8 · Yeniden başlatma deneyi (Adım 11, 5b).
# 1) Akış işi başlar (Delta çıktıları, ayrı konu deney-yb, etiket yb).  2) Üretici 6 dk boyunca saniyede 50 olay basar.
# 3) ~150 sn sonra akış işi kill -9 ile ÖLDÜRÜLÜR (zarif kapanış yok). O anki checkpoint durumu kaydedilir:
#    offsets/ altında olup commits/ altında olmayan yığın = yarıda kalan yığın.
# 4) 30 sn sonra iş AYNI checkpoint'le yeniden başlar; üretici bu arada çalışmaya devam eder.
# 5) Üretici bitince iş ~2 dk daha çalışıp kuyruğu boşaltır ve durur.
# Sonra: spark-submit is/akis_dogrula.py --konu deney-yb --etiket yb  (Kafka ↔ defter ↔ stok karşılaştırması)
# Kullanım: ./analiz/yeniden_baslatma_deneyi.sh [ek spark-submit seçenekleri, ör. --cikti tam ...]
set -u
cd "$(dirname "$0")/.."
KONU=deney-yb; ETIKET=yb
GUNLUK=analiz/cikti/yb_deney.log
: > "$GUNLUK"
zaman() { date -u +%H:%M:%S; }
not_al() { echo "[$(zaman)] $*" | tee -a "$GUNLUK"; }
CIKTI="${CIKTI:---cikti delta}"
EK=("$@")

checkpoint_durumu() {   # her sorgu için son offsets ve son commits yığın numarası
  docker compose exec -T araclar python - "$ETIKET" <<'PY'
import sys
sys.path.insert(0, "/kit/araclar")
from ortak import s3
c, et = s3(), sys.argv[1]
for sorgu in ["karantina", "defter", "stok", "ciro_gecici", "ciro_kesin"]:
    def son(alt):
        r = c.list_objects_v2(Bucket="islenmis", Prefix=f"_checkpoint/{et}/{sorgu}/{alt}/")
        n = [int(o["Key"].rsplit("/", 1)[1]) for o in r.get("Contents", []) if o["Key"].rsplit("/", 1)[1].isdigit()]
        return max(n) if n else None
    o, k = son("offsets"), son("commits")
    print(f"   {sorgu:<12} son offsets yığını {o} · son commits yığını {k}" + ("  ← YARIDA KALAN YIĞIN" if o != k else ""))
PY
}

not_al "1. akış işi başlıyor ($CIKTI ${EK[*]+${EK[*]}})"
docker compose exec -T spark spark-submit is/akis_iskelet.py --sablon satis $CIKTI ${EK[@]+"${EK[@]}"} --konu $KONU --etiket $ETIKET \
    --tetik "10 seconds" --ilerleme-dosyasi /kit/analiz/cikti/yb_ilerleme_1.jsonl > analiz/cikti/yb_is_1.log 2>&1 &
until grep -q "başlayan sorgular" analiz/cikti/yb_is_1.log 2>/dev/null; do sleep 2; done
not_al "   iş 1 hazır"

not_al "2. üretici başlıyor (50 olay/sn, 360 sn)"
docker compose exec -T araclar python araclar/uretici.py --grup B231210383 --sablon satis --konu $KONU \
    --hiz 50 --sure 360 > analiz/cikti/yb_uretici.log 2>&1 &
URETICI=$!

sleep 150
not_al "3. akış işi kill -9 ile öldürülüyor"
# spark kapsayıcısında pkill yok: /proc altından SparkSubmit (JVM) ve akis_iskelet (Python) süreçlerini bulup kill -9
docker compose exec -T spark bash -c 'for p in /proc/[0-9]*; do c=$(tr "\0" " " < $p/cmdline 2>/dev/null); case "$c" in *SparkSubmit*akis_iskelet*|*python*akis_iskelet*) [ ${p#/proc/} != $$ ] && kill -9 ${p#/proc/} && echo "   kill -9 ${p#/proc/}";; esac; done' | tee -a "$GUNLUK"
not_al "   kill gönderildi"
sleep 3
not_al "   checkpoint durumu (öldürüldükten hemen sonra):"
checkpoint_durumu | tee -a "$GUNLUK"

sleep 30
not_al "4. akış işi AYNI checkpoint'le yeniden başlıyor (üretici çalışmaya devam ediyor)"
docker compose exec -T spark spark-submit is/akis_iskelet.py --sablon satis $CIKTI ${EK[@]+"${EK[@]}"} --konu $KONU --etiket $ETIKET \
    --tetik "10 seconds" --sure 330 --ilerleme-dosyasi /kit/analiz/cikti/yb_ilerleme_2.jsonl > analiz/cikti/yb_is_2.log 2>&1 &
IS2=$!
wait $URETICI
not_al "5. üretici bitti: $(tail -1 analiz/cikti/yb_uretici.log)"
wait $IS2
not_al "   iş 2 durdu: $(grep -E 'süre doldu|❌' analiz/cikti/yb_is_2.log | tr '\n' ' ')"
not_al "   checkpoint durumu (son):"
checkpoint_durumu | tee -a "$GUNLUK"
