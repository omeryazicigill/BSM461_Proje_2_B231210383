#!/usr/bin/env bash
# YARIDA KESİLEN YAZMA DENEYİ (Z7) — Delta tablosu ile düz Parquet klasörünü karşılaştırır.
#
# Ne yapar?
#   1) hazirla : iki hedefe aynı temiz veriyi tam olarak yazar (Delta: s3a://tablolar/satis_kesme,
#                Parquet: s3a://islenmis/satis_kesme_pq/) ve sayar.
#   2) Her hedef için: büyük bir ÜZERİNE YAZMA (temiz veri × KAT) başlatır; hedef klasörde yeni veri
#      dosyaları görünmeye başlayınca (yazma sürerken) Spark sürecini "kill -9" ile öldürür.
#      kill -9 = sürece temizlik şansı vermeden kesmek: elektrik kesintisi / makine çökmesi gibi.
#   3) kontrol : YENİ bir Spark oturumunda iki hedefi okur (satır sayısı, sürüm, dosyalar).
#
# Çalıştırma (proje klasöründen):  bash analiz/kesme_deneyi.sh [KAT]
# Çıktı: kanit/kesme_deneyi_delta.txt, kanit/kesme_deneyi_parquet.txt
set -u
cd "$(dirname "$0")/.."
KAT="${1:-6}"
ESIK=20          # hedefte bu kadar YENİ veri dosyası görününce kes

say() {          # hedef önekindeki .parquet dosyası sayısı (S3'ten, araclar kapsayıcısıyla)
  docker compose exec -T araclar python -c "
import sys; sys.path.insert(0,'/kit/araclar'); from ortak import s3
c=s3(); n=0
for p in c.get_paginator('list_objects_v2').paginate(Bucket='$1', Prefix='$2'):
    n+=sum(1 for o in p.get('Contents',[]) if o['Key'].endswith('.parquet'))
print(n)"
}

kes() {          # $1 = adım (buyuk-delta|buyuk-parquet), $2 = kova, $3 = önek, $4 = çıktı dosyası
  local adim=$1 kova=$2 onek=$3 cikti=$4
  local once; once=$(say "$kova" "$onek")
  echo "## $adim · KAT=$KAT · kesmeden önce hedefte $once .parquet dosyası" | tee -a "$cikti"
  echo "$(date -u +%T) spark-submit başlatıldı" | tee -a "$cikti"
  docker compose exec -T spark spark-submit is/delta_tablo.py --adim "$adim" --kat "$KAT" >> "$cikti" 2>&1 &
  local pid=$! simdi=0
  for i in $(seq 1 300); do
    sleep 1
    simdi=$(say "$kova" "$onek")
    if ! kill -0 $pid 2>/dev/null; then echo "$(date -u +%T) iş kendiliğinden BİTTİ, kesilemedi (dosya: $simdi)" | tee -a "$cikti"; return 1; fi
    if [ "$simdi" -ge $((once + ESIK)) ]; then break; fi
  done
  echo "$(date -u +%T) hedefte $simdi .parquet dosyası (yeni: $((simdi - once))) → kill -9" | tee -a "$cikti"
  docker compose exec -T spark pkill -9 -f "delta_tablo.py --adim $adim"
  wait $pid 2>/dev/null
  echo "$(date -u +%T) süreç sonlandı (spark-submit çıkış kodu: $?) · son durum dosya sayısı: $(say "$kova" "$onek")" | tee -a "$cikti"
  grep -q "BİTTİ (kesilmedi" "$cikti" && { echo "UYARI: yazma kesilmeden bitmiş" | tee -a "$cikti"; return 1; }
  return 0
}

D=kanit/kesme_deneyi_delta.txt; P=kanit/kesme_deneyi_parquet.txt
echo "# Kesme deneyi · Delta · $(date -u +%FT%TZ)" > $D
echo "# Kesme deneyi · düz Parquet · $(date -u +%FT%TZ)" > $P

echo "== 1) hazırlık: iki hedefe tam yazma" | tee -a $D $P
docker compose exec -T spark spark-submit is/delta_tablo.py --adim hazirla 2>&1 | grep -v "WARN\|Scaling row" | tee -a $D $P

echo "== 2a) Delta: büyük üzerine yazma + kill -9" | tee -a $D
kes buyuk-delta tablolar satis_kesme/ $D
echo "== 2b) Parquet: büyük üzerine yazma + kill -9" | tee -a $P
kes buyuk-parquet islenmis satis_kesme_pq/ $P

echo "== 3) kontrol (yeni Spark oturumu)" | tee -a $D $P
docker compose exec -T spark spark-submit is/delta_tablo.py --adim kontrol 2>&1 | grep -v "WARN\|Scaling row" > /tmp/kontrol.$$
sed -n '/── Delta/,/── Düz Parquet/p' /tmp/kontrol.$$ | sed '$d' | tee -a $D
sed -n '/── Düz Parquet/,$p' /tmp/kontrol.$$ | tee -a $P
rm -f /tmp/kontrol.$$
