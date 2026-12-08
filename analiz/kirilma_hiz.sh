#!/usr/bin/env bash
# Z11 · Kırılma deneyi C: olay hızı artarsa. Senaryo kartı: ortalama 40, tepe 320 olay/sn (Z8'de 320 ve 640 denendi, sorunsuz).
# Burada 120 sn boyunca 3000 olay/sn (ortalamanın 75 katı) istenir; akış işi her mikro-yığına yetişebiliyor mu?
# Asıl veriye dokunmaz: ayrı konu deney-hiz, ayrı checkpoint/tablolar (--etiket hiz), yalnızca Delta (MongoDB yok).
# Ölçülenler: üreticinin gerçekte basabildiği hız, yığın süresi (tetik 30 sn'yi aşıyor mu), yığın başına girdi,
#             işleme hızı, üretim bitince kuyruğun kaç sn'de eridiği, spark kapsayıcısının belleği.
# Kullanım: ./analiz/kirilma_hiz.sh  (varsayılan konu deney-hiz2, etiket hiz2; ilk deneme deney-hiz/hiz)
#   (çıktı: kanit/kirilma-deneyi-hiz.txt, kanit/kirilma-deneyi-hiz.csv)
set -u
cd "$(dirname "$0")/.."
KONU=${KONU:-deney-hiz2}; ETIKET=${ETIKET:-hiz2}; HIZ=${HIZ:-3000}; SURE=${SURE:-120}
C=analiz/cikti
GUNLUK=kanit/kirilma-deneyi-hiz.txt
: > "$GUNLUK"
zaman() { date -u +%H:%M:%S; }
not_al() { echo "[$(zaman)] $*" | tee -a "$GUNLUK"; }

rm -f $C/hiz_ilerleme.jsonl
# İlk denemede (kanit/kirilma-deneyi-hiz-deneme1.txt) konu yokken başlayan iş UnknownTopicOrPartition ile öldü.
# Bu yüzden konu, akış işinden ÖNCE 6 bölümle oluşturulur (satislar ile aynı).
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
    --topic $KONU --partitions 6 --replication-factor 1 2>&1 | grep -v WARN
not_al "Z11 deney C — olay hızı $HIZ olay/sn × $SURE sn · konu $KONU · etiket $ETIKET"
docker compose exec -T spark spark-submit is/akis_iskelet.py --sablon satis --cikti delta --konu $KONU --etiket $ETIKET \
    --tetik "30 seconds" --sure 420 --ilerleme-dosyasi /kit/$C/hiz_ilerleme.jsonl > $C/hiz_is.log 2>&1 &
IS=$!
until grep -q "başlayan sorgular" $C/hiz_is.log 2>/dev/null; do sleep 2; done
not_al "1. akış işi hazır (tetik 30 sn) · üretici başlıyor"
BAS=$(date +%s)
docker compose exec -T araclar python araclar/uretici.py --grup B231210383 --sablon satis --konu $KONU \
    --hiz $HIZ --sure $SURE > $C/hiz_uretici.log 2>&1 &
URETICI=$!
# üretim sürerken her 20 sn'de bellek örneği
while kill -0 $URETICI 2>/dev/null; do
  not_al "   bellek: $(docker stats --no-stream --format '{{.Name}}={{.MemUsage}} {{.CPUPerc}}' | grep -E 'spark|kafka|araclar' | tr '\n' ' ')"
  sleep 20
done
BITIS=$(date +%s)
not_al "2. üretici bitti ($(( BITIS - BAS )) sn): $(grep -v GETPID $C/hiz_uretici.log | tail -1)"
wait $IS
not_al "3. akış işi durdu: $(grep -E 'süre doldu|❌' $C/hiz_is.log | tr '\n' ' ')"
not_al "4. yığın tablosu (defter sorgusu) → kanit/kirilma-deneyi-hiz.csv"
python3 - "$C/hiz_ilerleme.jsonl" "$BAS" "$BITIS" <<'PY' | tee -a "$GUNLUK"
import csv, json, sys
from datetime import datetime, timezone
yol, bas, bitis = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
satir = []
for l in open(yol):
    d = json.loads(l)
    if d["name"] != "defter":
        continue
    t = datetime.fromisoformat(d["timestamp"].replace("Z", "+00:00")).timestamp()
    satir.append({"yigin": d["batchId"], "baslangic_utc": d["timestamp"][11:19], "uretim_basindan_sn": round(t - bas),
                  "girdi_satir": d["numInputRows"], "sure_ms": d["durationMs"].get("triggerExecution", 0),
                  "girdi_hizi": round(d.get("inputRowsPerSecond") or 0), "isleme_hizi": round(d.get("processedRowsPerSecond") or 0)})
with open("kanit/kirilma-deneyi-hiz.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(satir[0]))
    w.writeheader(); w.writerows(satir)
print(f"{'yığın':>5} {'başlangıç':>9} {'+sn':>5} {'girdi':>7} {'süre_ms':>8} {'işleme/sn':>9}")
for s in satir:
    print(f"{s['yigin']:>5} {s['baslangic_utc']:>9} {s['uretim_basindan_sn']:>5} {s['girdi_satir']:>7} {s['sure_ms']:>8} {s['isleme_hizi']:>9}"
          + ("  ← tetiği (30 sn) aştı" if s["sure_ms"] > 30000 else ""))
dolu = [s for s in satir if s["girdi_satir"] > 0]
son = max(dolu, key=lambda s: s["yigin"])
print(f"toplam girdi {sum(s['girdi_satir'] for s in satir):,} · en uzun yığın {max(s['sure_ms'] for s in satir)/1000:.1f} sn · "
      f"en yüksek işleme hızı {max(s['isleme_hizi'] for s in satir):,}/sn · son dolu yığın üretim bitiminden "
      f"{son['uretim_basindan_sn'] + son['sure_ms']/1000 - (bitis - bas):.0f} sn sonra bitti")
PY
not_al "5. doğrulama: akis_dogrula.py --konu $KONU --etiket $ETIKET"
docker compose exec -T spark spark-submit is/akis_dogrula.py --konu $KONU --etiket $ETIKET 2>&1 \
  | grep -E "^KAFKA|^DEFTER s3a|^STOK|^KARANTİNA" | tee -a "$GUNLUK"
not_al "bitti"
