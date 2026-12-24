# Uji alur OTA end-to-end dengan ALAT TIRUAN (script ini berpura-pura jadi perangkat).
# Syarat: backend jalan, OTA_ADMIN_TOKEN terisi, Mosquitto terpasang (mosquitto_pub/sub), curl.exe.
# Jalankan:
#   powershell -ExecutionPolicy Bypass -File .\uji_ota.ps1 -Token TOKENMU -Broker 127.0.0.1
# Pilihan: -Skenario sukses (baku) atau rollback ; -Tenant harus sama dengan MQTT_TENANT di backend.
param(
    [Parameter(Mandatory = $true)][string]$Token,
    [string]$Broker = "127.0.0.1",
    [string]$Api = "http://127.0.0.1:8080",
    [string]$Tenant = "kelas-c",
    [string]$Device = ("uji-ota-" + (Get-Random -Maximum 99999)),
    [ValidateSet("sukses", "rollback")][string]$Skenario = "sukses"
)
$ErrorActionPreference = "Stop"

function Cari($nama) {
    $c = (Get-Command $nama -ErrorAction SilentlyContinue).Source
    if (-not $c) { $c = "C:\Program Files\mosquitto\$nama.exe" }
    if (-not (Test-Path $c)) { throw "$nama tidak ditemukan. Pasang Mosquitto dulu." }
    return $c
}
$pub = Cari "mosquitto_pub"
$sub = Cari "mosquitto_sub"
$curl = (Get-Command curl.exe -ErrorAction SilentlyContinue).Source
if (-not $curl) { $curl = (Get-Command curl).Source }

$run  = Get-Date -Format "yyyyMMddHHmmss"
$tmp  = [IO.Path]::GetTempPath()
$utf8 = New-Object System.Text.UTF8Encoding $false
$base = "iot5/$Tenant/$Device/ota"
$kode = [int64]([DateTimeOffset]::UtcNow.ToUnixTimeSeconds())   # kode versi unik dan naik
$log  = Join-Path $tmp "ota_sub_$run.txt"
$err  = Join-Path $tmp "ota_sub_err_$run.txt"
$script:seq = 0
$proc = $null

function Tunggu($pola, $detik) {
    $batas = [DateTime]::Now.AddSeconds($detik)
    while ([DateTime]::Now -lt $batas) {
        if (Test-Path $log) {
            $s = Get-Content $log -Raw -ErrorAction SilentlyContinue
            if ($s -and ($s -match $pola)) { return $s }
        }
        Start-Sleep -Milliseconds 400
    }
    return $null
}
function Kirim($topik, $obj) {
    $f = Join-Path $tmp "ota_msg_$run.json"
    [IO.File]::WriteAllText($f, ($obj | ConvertTo-Json -Compress -Depth 5), $utf8)
    & $pub -h $Broker -t $topik -q 1 -f $f
}
function Status($state, $alasan, $extra) {
    $script:seq++
    $m = [ordered]@{
        schema_version = "1.0"; device_id = $Device; msg_id = "$Device-st-$run-$($script:seq)"
        ts = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ", [Globalization.CultureInfo]::InvariantCulture)
        ts_sync = $true; campaign_id = $script:cid; state = $state; synthetic = $true
    }
    if ($alasan) { $m["alasan"] = $alasan }
    if ($extra) { foreach ($k in $extra.Keys) { $m[$k] = $extra[$k] } }
    Kirim "$base/status" $m
    Write-Host ("  alat tiruan -> {0}" -f $state)
}

try {
    # 1. Buat berkas firmware uji dan unggah
    $bin = Join-Path $tmp "uji_$run.bin"
    $bytes = New-Object byte[] 5000
    (New-Object Random).NextBytes($bytes)
    [IO.File]::WriteAllBytes($bin, $bytes)
    Write-Host "1. Upload firmware uji (5000 byte)..."
    $out = & $curl -s -X POST "$Api/ota/upload" -H "x-admin-token: $Token" -F "file=@$bin" -F "version=v0.0.$kode" -F "version_code=$kode" -F "description=uji OTA $run"
    $fw = $out | ConvertFrom-Json
    if (-not $fw.firmware) { throw "Upload gagal: $out" }
    Write-Host ("   OK, id {0}, sha256 {1}..." -f $fw.firmware.id, $fw.firmware.sha256.Substring(0, 16))

    # 2. Pasang pendengar topik OTA perangkat ini, lalu mulai kampanye
    $proc = Start-Process -FilePath $sub -ArgumentList @("-h", $Broker, "-t", "$base/#", "-v", "-q", "1") `
        -RedirectStandardOutput $log -RedirectStandardError $err -NoNewWindow -PassThru
    Start-Sleep -Seconds 2
    Write-Host "2. Mulai kampanye untuk perangkat $Device (tenant $Tenant)..."
    $body = @{ firmware_id = $fw.firmware.id; tenant = $Tenant; device_ids = @($Device) } | ConvertTo-Json -Compress
    $bf = Join-Path $tmp "ota_kamp_$run.json"
    [IO.File]::WriteAllText($bf, $body, $utf8)
    $res = & $curl -s -X POST "$Api/ota/campaigns" -H "x-admin-token: $Token" -H "Content-Type: application/json" --data-binary "@$bf"
    $k = $res | ConvertFrom-Json
    if (-not $k.campaign_id) { throw "Kampanye gagal: $res" }
    Write-Host ("   campaign_id {0}, {1} potongan" -f $k.campaign_id, $k.jumlah_potongan)

    # 3. Alat tiruan menerima manifes
    $s = Tunggu "/ota/offer" 20
    if (-not $s) { throw "Manifes (ota/offer) tidak sampai. Cek MQTT_TENANT backend = $Tenant dan broker sama." }
    $script:cid = [regex]::Match($s, '"campaign_id":"([^"]+)"').Groups[1].Value
    $n = [int][regex]::Match($s, '"chunk_count":(\d+)').Groups[1].Value
    Write-Host "3. Manifes diterima. Alat tiruan memberi jawaban:"
    Status "OFFERED" $null $null
    Start-Sleep -Milliseconds 500
    Status "DOWNLOADING" $null @{ chunk_diterima = 0; chunk_total = $n }

    # 4. Tunggu semua potongan, kirim ack
    $pola = [regex]::Escape("$base/chunk ")
    $jml = 0
    $batas = [DateTime]::Now.AddSeconds(60)
    while ([DateTime]::Now -lt $batas) {
        $s = Get-Content $log -Raw -ErrorAction SilentlyContinue
        if ($s) { $jml = ([regex]::Matches($s, $pola)).Count }
        if ($jml -ge $n) { break }
        Start-Sleep -Milliseconds 500
    }
    Write-Host "4. Potongan diterima alat tiruan: $jml dari $n"
    if ($jml -lt $n) { throw "Potongan tidak lengkap." }
    for ($i = 0; $i -lt $n; $i++) {
        Kirim "$base/ack" ([ordered]@{ schema_version = "1.0"; device_id = $Device; campaign_id = $script:cid; seq = $i; diterima = $true; chunk_hash_cocok = $true })
    }
    Write-Host "   (ack dikirim tanpa memverifikasi hash; ini alat tiruan)"

    # 5. Sisa keadaan sampai hasil akhir
    foreach ($st in @("VERIFYING", "READY_TO_BOOT", "REBOOTING", "SELF_TEST")) {
        Start-Sleep -Seconds 1
        Status $st $null @{ chunk_diterima = $n; chunk_total = $n }
    }
    Start-Sleep -Seconds 1
    if ($Skenario -eq "sukses") {
        Status "CONFIRMED" $null @{ fw_version_berjalan = "v0.0.$kode" }
    } else {
        Status "ROLLED_BACK" "self_test_gagal" $null
        Start-Sleep -Seconds 1
        Status "CONFIRMED" "rollback_selesai" @{ fw_version_berjalan = "v-lama" }
    }

    # 6. Hasil menurut server
    Start-Sleep -Seconds 2
    Write-Host "`n=== Hasil di server (skenario: $Skenario) ===" -ForegroundColor Cyan
    $r = Invoke-RestMethod "$Api/ota/campaigns?campaign_id=$($script:cid)" | ForEach-Object { $_ }
    $r | Select-Object device_id, state, alasan, terminal, chunk_terkirim, chunk_ack, chunk_total, rollback_dikonfirmasi, mandek | Format-List
    if ($Skenario -eq "sukses") { Write-Host "Harapan: state CONFIRMED, chunk_ack = chunk_total." }
    else { Write-Host "Harapan: state ROLLED_BACK (bukan CONFIRMED), rollback_dikonfirmasi True." }
}
finally {
    if ($proc -and -not $proc.HasExited) { Stop-Process -Id $proc.Id -Force }
}
