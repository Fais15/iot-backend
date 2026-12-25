# Dashboard IoT Kelas C (Kelompok 5)

Backend Rust (Actix Web) yang menerima data perangkat lewat MQTT, menyimpannya di Azure Cosmos DB for MongoDB, dan menyajikannya ke dashboard web.

- Dashboard: https://visionary-taffy-36077a.netlify.app/
- API: https://iot-backend-app.bluemushroom-5d2d7e62.japaneast.azurecontainerapps.io

## Arsitektur

Perangkat → broker MQTT → backend (Azure Container Apps) → Cosmos DB
Dashboard (Netlify) → REST API backend

## Fitur

- Data suhu dan kelembapan
- Status perangkat, hasil inferensi machine learning, dan alarm
- Validasi pesan MQTT (diterima, ditolak, duplikat)
- Update firmware OTA

## Struktur

- `Project IoT Kelas C Kelompok 5/` : kode backend, dashboard (`index.html`), Dockerfile, skrip uji
- `Report/` : laporan dan gambar pengujian

## Konfigurasi

Buat file `.env` (jangan di-commit):

    MONGODB_URI=
    MONGODB_DB=iotdb
    MONGODB_COLLECTION=sensordata
    MQTT_HOST=
    MQTT_PORT=1883
    MQTT_CLIENT_ID=
    MQTT_TENANT=
    OTA_ADMIN_TOKEN=
    ALLOWED_ORIGIN=
    INGEST_LABELS=

## Menjalankan di lokal

    cd "Project IoT Kelas C Kelompok 5"
    cargo run --release

Server berjalan di http://localhost:8080. Untuk memakainya, ubah `API_BASE` di `index.html`.

## Deploy

    docker build -t <user>/iot-backend:<tag> .
    docker push <user>/iot-backend:<tag>
    az containerapp update -n iot-backend-app -g rg-iot-kelasc --image docker.io/<user>/iot-backend:<tag>

## API

| Endpoint | Isi |
|---|---|
| `GET /data` | 50 data sensor terbaru |
| `GET /devices` | status perangkat |
| `GET /telemetry/inference` | hasil inferensi |
| `GET /telemetry/alarm` | alarm |
| `GET /ingest/penghitung` | statistik penerimaan |
| `GET /ota/list` | daftar firmware |
