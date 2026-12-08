#!/usr/bin/env bash
# Z11 · Kırılma deneyi B: toplu OKUMA sırasında S3 (SeaweedFS) 90 sn DURDURULUR.
# Hiçbir şey silinmez ve yazılmaz: is/kirilma_s3_okuma.py yalnızca s3a://ham/satis/ okur.
# S3 "stop" ile durur, "start" ile döner (veri s3 biriminde kalır).
# Ek gözlem: S3 dururken DuckDB (araclar) okuması ne kadar sürede hata veriyor?
# Kullanım: ./analiz/kirilma_s3.sh   (çıktı: kanit/kirilma-deneyi-s3.txt)
set -u
cd "$(dirname "$0")/.."
C=analiz/cikti
GUNLUK=kanit/kirilma-deneyi-s3.txt
: > "$GUNLUK"
zaman() { date -u +%H:%M:%S; }
not_al() { echo "[$(zaman)] $*" | tee -a "$GUNLUK"; }

not_al "Z11 deney B — toplu okuma sırasında S3 durdurma"
not_al "1. salt-okur Spark işi başlıyor (12 tur, her tur 3M satır okur)"
docker compose exec -T spark spark-submit is/kirilma_s3_okuma.py --tur 12 > $C/kirilma_s3_is.log 2>&1 &
IS=$!
until grep -q "tur 2 BAŞARILI" $C/kirilma_s3_is.log 2>/dev/null; do sleep 2; done
not_al "   iki tur başarılı, S3 durdurulacak"

not_al "2. S3 DURDURULUYOR: docker compose stop s3"
docker compose stop s3 2>&1 | tail -1 | tee -a "$GUNLUK"
DUR=$(date +%s)
not_al "   durdu ($(docker compose ps -a --format '{{.Name}} {{.Status}}' | grep 'bsm461-s3 '))"

not_al "3. S3 yokken DuckDB okuması (araclar, s3://ham/satis):"
docker compose exec -T araclar python - <<'PY' 2>&1 | tee -a "$GUNLUK"
import sys, time
sys.path.insert(0, "/kit/araclar")
from ortak import S3_ANAHTAR, S3_GIZLI
import duckdb
d = duckdb.connect()
d.execute(f"""LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';
  SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}'; SET s3_region='us-east-1';""")
t = time.time()
try:
    print("   sonuç:", d.execute("SELECT count(*) FROM read_parquet('s3://islenmis/satis/tarih=*/*.parquet')").fetchone())
except Exception as e:
    print(f"   DuckDB HATA {time.time() - t:.1f} sn sonra · {type(e).__name__}: {str(e).splitlines()[0][:250]}")
PY

sleep 75
not_al "4. S3 BAŞLATILIYOR: docker compose start s3 (kesinti $(( $(date +%s) - DUR )) sn)"
docker compose start s3 2>&1 | tail -1 | tee -a "$GUNLUK"
until docker compose ps --format '{{.Name}} {{.Status}}' | grep 'bsm461-s3 ' | grep -q healthy; do sleep 2; done
not_al "   S3 sağlıklı · toplam kesinti $(( $(date +%s) - DUR )) sn"

wait $IS
not_al "5. Spark işinin tur günlüğü:"
grep -E "^\[|^    " $C/kirilma_s3_is.log | tee -a "$GUNLUK"
not_al "bitti"
