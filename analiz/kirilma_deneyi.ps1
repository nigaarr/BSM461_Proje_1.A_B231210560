<#
Adım 14 (Z11) — Kırılma deneyi. Depo kökünde, PowerShell'de çalıştırın:

  .\analiz\kirilma_deneyi.ps1                 # akış çalışırken Kafka 60 sn durdurulur
  .\analiz\kirilma_deneyi.ps1 -Deney tepe     # 120 sn boyunca tepe yük: 3.600 olay/sn (kart: 900 x 4)

"running scripts is disabled" hatası alırsanız önce:  Set-ExecutionPolicy -Scope Process Bypass

Deney asıl veriye dokunmaz: ayrı bir Kafka konusu (satislar-kirilma-<zaman>) ve ayrı bir S3 kökü
(s3a://tablolar/kirilma/<zaman>) kullanır. Kanıtlar kanit/ altına yazılır:
  kirilma-deneyi-<deney>-zaman.txt     zaman çizelgesi ve özet (rapora giren)
  kirilma-deneyi-<deney>-ilerleme.jsonl mikro-yığın başına girdi, hız, süre, geride kalan ofset
  kirilma-deneyi-<deney>-akis-*.log     akış işinin çıktısı (hata iletileri burada)
  kirilma-deneyi-<deney>-uretici.log    üreticinin çıktısı
Ön koşul: docker compose up -d ve toplu veri (s3://ham/satis_baslangic_stok.csv, boyut tabloları) yüklü.
#>
param(
    [ValidateSet("kafka", "tepe")][string]$Deney = "kafka",
    [int]$KesintiSn = 60
)

$ErrorActionPreference = "Continue"
$kok = (Get-Location).Path
if (-not (Test-Path "$kok\akis_sorular.py")) { throw "Bu betiği depo kökünde çalıştırın." }
$id = Get-Date -Format "yyyyMMdd-HHmmss"
$konu = "satislar-kirilma-$id"
$s3kok = "s3a://tablolar/kirilma/$id"
$ad = "kirilma-deneyi-$Deney"
$zaman = "$kok\kanit\$ad-zaman.txt"
Remove-Item "$kok\kanit\$ad-*" -ErrorAction SilentlyContinue

function Write-Zaman([string]$m) {
    $s = "{0}  {1}" -f (Get-Date -Format "HH:mm:ss"), $m
    Write-Host $s
    Add-Content -Path $zaman -Value $s -Encoding UTF8
}

function Start-Komut([string]$isim, [string]$komut, [string]$log) {
    # cmd /c: çıktı ve hata akışı olduğu gibi dosyaya gider (PowerShell 5.1 sarmalamaz)
    Start-Job -Name $isim -ScriptBlock {
        param($d, $c) Set-Location $d; cmd /c $c
    } -ArgumentList $kok, "$komut > `"$log`" 2>&1" | Out-Null
}

function Wait-Metin([string]$dosya, [string]$metin, [int]$enFazlaSn) {
    for ($i = 0; $i -lt $enFazlaSn; $i += 5) {
        if ((Test-Path $dosya) -and (Select-String -Path $dosya -SimpleMatch $metin -Quiet)) { return $true }
        Start-Sleep -Seconds 5
    }
    return $false
}

Write-Zaman "DENEY: $Deney · konu $konu · S3 kökü $s3kok"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 `
    --create --topic $konu --partitions 4 --replication-factor 1 | Out-Null
Write-Zaman "Konu oluşturuldu (4 bölüm)"

if ($Deney -eq "kafka") { $akisSure = 480; $hiz = 50; $ureticiSure = 300 }
else                    { $akisSure = 360; $hiz = 3600; $ureticiSure = 120 }

$akisKomut = "docker compose exec -T spark spark-submit akis_sorular.py --cikti s3 --konu $konu " +
             "--kok $s3kok --ilerleme kanit/$ad-ilerleme.jsonl"
Start-Komut "akis1" "$akisKomut --sure $akisSure" "kanit\$ad-akis-1.log"
Write-Zaman "Akış işi başlatıldı (en fazla $akisSure sn)"
if (-not (Wait-Metin "$kok\kanit\$ad-akis-1.log" "watermark=" 300)) {
    Write-Zaman "UYARI: akış işi 300 sn içinde başlamadı; kanit\$ad-akis-1.log dosyasına bakın"
}
Write-Zaman "Akış sorguları çalışıyor"

Start-Komut "uretici" ("docker compose exec -T araclar python araclar/uretici.py --grup B231210560 " +
                       "--sablon satis --konu $konu --hiz $hiz --sure $ureticiSure") "kanit\$ad-uretici.log"
Write-Zaman "Üretici başlatıldı ($hiz olay/sn, $ureticiSure sn)"

if ($Deney -eq "kafka") {
    Start-Sleep -Seconds 60
    Write-Zaman "KIRILMA: docker compose stop kafka"
    docker compose stop kafka 2>&1 | Out-Null
    Start-Sleep -Seconds $KesintiSn
    $durum = (Get-Job -Name akis1).State
    Write-Zaman "Kafka $KesintiSn sn kapalı kaldı; akış işinin durumu: $durum"
    Write-Zaman "KURTARMA: docker compose start kafka"
    docker compose start kafka 2>&1 | Out-Null
    Start-Sleep -Seconds 30
    $durum = (Get-Job -Name akis1).State
    Write-Zaman "Kafka başladıktan 30 sn sonra akış işinin durumu: $durum"
    if ($durum -ne "Running") {
        Write-Zaman "Akış işi kendiliğinden toparlanamadı; aynı checkpoint ile yeniden başlatılıyor"
        Start-Komut "akis2" "$akisKomut --sure 240" "kanit\$ad-akis-2.log"
    }
}

Wait-Job -Name uretici | Out-Null
Write-Zaman "Üretici bitti"
Get-Job | Wait-Job | Out-Null
Write-Zaman "Akış işi bitti"
Get-Job | Remove-Job

# ── Özet: Kafka'ya giren mesaj · Spark'ın okuduğu satır · gecikme ve geride kalma
$ofset = docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $konu
$kafkaToplam = ($ofset | ForEach-Object { [long](($_ -split ":")[-1]) } | Measure-Object -Sum).Sum
$uretici = Get-Content "$kok\kanit\$ad-uretici.log" -Encoding UTF8 | Select-String "toplam" | Select-Object -Last 1
$il = @(Get-Content "$kok\kanit\$ad-ilerleme.jsonl" -Encoding UTF8 -ErrorAction SilentlyContinue |
        ForEach-Object { $_ | ConvertFrom-Json } | Where-Object { $_.sorgu -eq "q1" })
$sparkToplam = ($il | Measure-Object -Property girdi_satir -Sum).Sum
$enUzun = ($il | Measure-Object -Property sure_ms -Maximum).Maximum
$enGeride = ($il | Where-Object { $_.geride_kalan_max } | ForEach-Object { [long]$_.geride_kalan_max } |
             Measure-Object -Maximum).Maximum
$hatalar = Select-String -Path "$kok\kanit\$ad-akis-*.log" -Pattern "HATA q|Exception|ERROR" |
           Select-Object -First 5

Write-Zaman "─── ÖZET ───"
Write-Zaman "Üretici: $uretici"
Write-Zaman "Kafka konusundaki mesaj (tekrarlar dahil): $kafkaToplam"
Write-Zaman "Spark Q1'in okuduğu satır (yığınların toplamı; yeniden işlenen yığın iki kez sayılır): $sparkToplam"
Write-Zaman "Q1 yığın sayısı: $($il.Count) · en uzun yığın: $enUzun ms · en çok geride kalan ofset (bölüm başına): $enGeride"
if ($hatalar) { $hatalar | ForEach-Object { Write-Zaman ("Akış günlüğü: " + $_.Line.Trim()) } }
else          { Write-Zaman "Akış günlüğünde hata satırı yok" }
Write-Zaman "Kanıt dosyaları: kanit\$ad-*"
