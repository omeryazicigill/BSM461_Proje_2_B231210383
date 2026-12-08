#!/usr/bin/env bash
# Canlı demo sırasında kapsayıcıların bellek kullanımını örnekler (Z9 tepe bellek; 2026-12-08).
# Kullanım: analiz/bellek_izle.sh <çıktı.csv>   (Ctrl+C ya da kill ile durur)
# Her ~2 sn'de bir "docker stats --no-stream" çalışır; her satır: zaman (UTC), kapsayıcı, bellek (MiB).
# Özet: python3 analiz/bellek_ozet.py <çıktı.csv>
cikti="${1:-kanit/canli_demo_bellek_ham.csv}"
echo "zaman,kapsayici,bellek_mib" > "$cikti"
while true; do
  t=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  docker stats --no-stream --format '{{.Name}},{{.MemUsage}}' | while IFS=, read -r ad kul; do
    deg="${kul%% /*}"                      # "1.2GiB / 7.75GiB" → "1.2GiB"
    case "$deg" in
      *GiB) mib=$(awk -v x="${deg%GiB}" 'BEGIN{printf "%.1f", x*1024}') ;;
      *MiB) mib=$(awk -v x="${deg%MiB}" 'BEGIN{printf "%.1f", x}') ;;
      *KiB) mib=$(awk -v x="${deg%KiB}" 'BEGIN{printf "%.1f", x/1024}') ;;
      *B)   mib=$(awk -v x="${deg%B}"   'BEGIN{printf "%.1f", x/1048576}') ;;
      *)    mib="" ;;
    esac
    echo "$t,$ad,$mib" >> "$cikti"
  done
  sleep 1
done
