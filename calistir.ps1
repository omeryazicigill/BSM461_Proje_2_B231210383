# ─────────────────────────────────────────────────────────────────────────────
# calistir.ps1 — Windows PowerShell için kısa yollar (calistir.sh ile aynı komutlar)
#
# Kullanım:   .\calistir.ps1 <komut> [seçenek]
# İlk kez "betik çalıştırma kapalı" hatası alırsanız, aynı PowerShell penceresinde bir kez:
#   Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
# ─────────────────────────────────────────────────────────────────────────────
param(
    [string]$Komut = "yardim",
    [string]$Secenek1 = "",
    [string]$Secenek2 = ""
)

Set-Location $PSScriptRoot      # betiğin bulunduğu proje klasöründe çalış

$GRUP = "B231210383"            # grubumuzun kodu
$SABLON = "satis"
$KONU = "satislar"
$PAKETLER = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.1,org.mongodb.spark:mongo-spark-connector_2.12:10.4.1"
$PROFILLER = @("--profile", "servis", "--profile", "arama", "--profile", "pano")

function Spark-Submit {
    param([string[]]$SparkArgumanlari)

    docker compose exec -T spark spark-submit @SparkArgumanlari 2>&1 | ForEach-Object {
        $satir = $_.ToString()
        if ($satir -notmatch '^Picked up JAVA_TOOL_OPTIONS:') {
            Write-Host $satir
        }
    }
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

function Konu-Olustur {
    # Konu yoksa 6 bölümle oluştur (konu yokken başlayan akış işi çöker)
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 `
        --create --if-not-exists --topic $KONU --partitions 6 --replication-factor 1
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

switch ($Komut) {
    "baslat" {
        docker compose version --short | Out-Null
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        docker info --format "{{.ServerVersion}}" | Out-Null
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        docker compose --profile servis up -d
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        Konu-Olustur
        Write-Host "Servisler basladi. Simdi: .\calistir.ps1 dogrula"
    }
    "dogrula" { docker compose exec -T araclar python araclar/dogrula.py }
    "veri" {
        $adet = if ($Secenek1) { $Secenek1 } else { "3000000" }
        docker compose exec -T araclar python araclar/uretici.py --grup $GRUP --sablon $SABLON --toplu $adet --gun 14
    }
    "toplu" { Spark-Submit @("is/toplu_is.py", "--sablon", $SABLON) }
    "mongo" { docker compose exec -T araclar python is/mongodb_yukle.py }
    "sorgu" { docker compose exec -T araclar python is/mongodb_sorgular.py }
    "uretici" {
        $hiz = if ($Secenek1) { $Secenek1 } else { "40" }
        $sure = if ($Secenek2) { $Secenek2 } else { "0" }
        Konu-Olustur
        docker compose exec araclar python araclar/uretici.py --grup $GRUP --sablon $SABLON --hiz $hiz --sure $sure
    }
    "akis" {
        $sure = if ($Secenek1) { $Secenek1 } else { "0" }
        Konu-Olustur
        Spark-Submit @("--conf", "spark.jars.packages=$PAKETLER", "is/akis_iskelet.py", "--sablon", $SABLON, "--cikti", "tam", "--sure", $sure)
    }
    "akis-dogrula" { Spark-Submit @("is/akis_dogrula.py", "--konu", $KONU) }
    "pano" {
        docker compose @PROFILLER up -d
        Write-Host "Kibana'nin acilmasi bekleniyor (1-3 dk)..."
        for ($i = 0; $i -lt 60; $i++) {
            try {
                $durum = Invoke-RestMethod -Uri "http://localhost:5601/api/status" -TimeoutSec 5
                if ($durum.status.overall.level -eq "available") { break }
            } catch { }
            Start-Sleep -Seconds 5
        }
        docker compose exec -T araclar python analiz/es_aktar.py --akis-db bsm461
        curl.exe -s -X POST "http://localhost:5601/api/saved_objects/_import?overwrite=true" `
            -H "kbn-xsrf: true" --form "file=@pano/kibana_pano.ndjson" | Out-Null
        Write-Host "Pano: http://localhost:5601/app/dashboards#/view/satis-ve-stok-takibi"
    }
    "pano-canli" { docker compose exec araclar python analiz/es_aktar.py --yalniz-akis --akis-db bsm461 --dongu 30 }
    "kontrol" { docker compose exec -T araclar python analiz/rapor_sayi_kontrol.py }
    "durdur" { docker compose @PROFILLER stop }
    "durum" { docker compose @PROFILLER ps; docker stats --no-stream }
    default {
        Write-Host @"
Kullanim: .\calistir.ps1 <komut>
  baslat | dogrula | veri [adet] | toplu | mongo | sorgu | uretici [hiz] [sn]
  akis [sn] | akis-dogrula | pano | pano-canli | kontrol | durum | durdur
Ayrintilar: README.md
"@
    }
}
