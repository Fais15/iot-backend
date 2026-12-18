# Uji penerimaan data (T-ING-01..05 + duplikat) lewat mosquitto_pub.
# Jalankan:  powershell -ExecutionPolicy Bypass -File .\jalankan_uji.ps1
param(
    [string]$Broker = "127.0.0.1",
    [string]$Api    = "http://127.0.0.1:8080",
    [string]$Tenant = "kelas-c",   # harus sama dengan MQTT_TENANT di .env backend
    [string]$Device = ("uji-" + (Get-Random -Maximum 99999))   # unik, supaya tidak tercampur lalu lintas orang lain
)
$pub = (Get-Command mosquitto_pub -ErrorAction SilentlyContinue).Source
if (-not $pub) { $pub = "C:\Program Files\mosquitto\mosquitto_pub.exe" }
if (-not (Test-Path $pub)) { Write-Host "mosquitto_pub tidak ditemukan. Pasang Mosquitto dulu." -ForegroundColor Red; exit 1 }

$topic = "iot5/$Tenant/$Device/telemetry/inference"
$run   = Get-Date -Format "yyyyMMddHHmmss"
$utf8  = New-Object System.Text.UTF8Encoding $false   # tanpa BOM

function Dasar($n) {
    [ordered]@{
        schema_version = "1.0"; device_id = $Device; msg_id = "uji-$run-$n"
        ts = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ", [Globalization.CultureInfo]::InvariantCulture); ts_sync = $true
        uptime_ms = 1000; fw_version = "0.0.1"; mode = "replay"; synthetic = $true
        model_id = "ei-1143861-v1"; tugas = "klasifikasi"; label = "kopi"; label_idx = 1
        skor = @(0.1, 0.8, 0.1); latensi_inferensi_us = 120; label_benar = "kopi"; rekaman_id = "uji-$n"
    }
}
function Kirim($nama, [string]$isi) {
    $f = Join-Path ([IO.Path]::GetTempPath()) "uji_mqtt_$run.json"
    [System.IO.File]::WriteAllText($f, $isi, $utf8)
    & $pub -h $Broker -t $topic -f $f
    Write-Host ("Terkirim: {0}" -f $nama)
}
function Js($o) { $o | ConvertTo-Json -Compress -Depth 5 }

$sah = Js (Dasar 1)
Kirim "1. pesan sah (harus diterima)" $sah
Kirim "2. pesan sama persis (harus duplikat)" $sah
Kirim "3. bukan JSON (json_tidak_sah)" "{rusak"
$m = Dasar 3; $m["schema_version"] = "9.9"
Kirim "4. versi 9.9 (versi_tidak_dikenal)" (Js $m)
$m = Dasar 4; $m.Remove("latensi_inferensi_us")
Kirim "5. medan hilang (medan_hilang)" (Js $m)
$m = Dasar 5; $m["device_id"] = "g99-b99"
Kirim "6. device_id beda (id_tidak_cocok)" (Js $m)
$m = Dasar 6; $m["catatan"] = ("x" * 5000)
Kirim "7. terlalu besar (terlalu_besar)" (Js $m)

function Daftar($url) { Invoke-RestMethod $url | ForEach-Object { $_ } }   # PowerShell 5.1: paksa array terurai

Start-Sleep -Seconds 3
Write-Host "`n=== Perangkat uji: $Device ===" -ForegroundColor Cyan
Write-Host "=== Penghitung (harapan: tiba 7, diterima 1, duplikat 1, ditolak 5) ===" -ForegroundColor Cyan
(Invoke-RestMethod "$Api/ingest/penghitung?device_id=$Device").total | Format-List
Write-Host "=== Alasan penolakan (harapan: 5 baris) ===" -ForegroundColor Cyan
Daftar "$Api/ingest/surat-mati?device_id=$Device&limit=10" | Select-Object alasan, detail | Format-Table -AutoSize
$tersimpan = @(Daftar "$Api/telemetry/inference?device_id=$Device&synthetic=true").Count
Write-Host "=== Baris inferensi tersimpan (harapan: 1) : $tersimpan ===" -ForegroundColor Cyan
