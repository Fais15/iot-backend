use actix_web::{get, post, web, App, HttpResponse, HttpServer, Responder};
use actix_cors::Cors;
use actix_multipart::Multipart;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::sync::Mutex;
use std::fs;
use std::io::Write;
use chrono::Utc;
use rumqttc::{AsyncClient, MqttOptions, QoS, Event, Incoming};
use std::time::Duration;

use mongodb::{bson::doc, options::ClientOptions, options::FindOptions, Client, Collection};

// ============================================================
// 1. STRUKTUR DATA SENSOR
// ============================================================
#[derive(Debug, Deserialize, Serialize, Clone)]
struct SensorData {
    #[serde(rename = "_id", skip_serializing_if = "Option::is_none")]
    id: Option<mongodb::bson::oid::ObjectId>,
    device_id: String,
    suhu: f32,
    #[serde(default)]
    kelembaban: f32,
    timestamp: String,
}

#[derive(Debug, Deserialize)]
struct SensorDataInput {
    device_id: String,
    suhu: f32,
    #[serde(default)]
    kelembaban: f32,
}

#[derive(Debug, Deserialize)]
struct SensorDataKelasA {
    #[serde(default)]
    temperature: f32,
    #[serde(default)]
    humidity: f32,
    #[serde(default)]
    moisture: f32,
}

// ============================================================
// 2. STRUKTUR DATA FIRMWARE
// ============================================================
#[derive(Debug, Serialize, Deserialize, Clone)]
struct FirmwareInfo {
    id: String,
    filename: String,
    version: String,
    size: u64,
    uploaded_at: String,
    description: String,
}

// ============================================================
// 3. STATE GLOBAL
// ============================================================
struct AppState {
    firmwares: Mutex<Vec<FirmwareInfo>>,
    sensor_collection: Collection<SensorData>,
}

// ============================================================
// 4. FUNGSI SIMPAN DATA
// ============================================================
async fn simpan_data_mongo(
    state: &web::Data<AppState>,
    device_id: String,
    suhu: f32,
    kelembaban: f32,
) -> Result<(), String> {
    let data = SensorData {
        id: None,
        device_id: device_id.clone(),
        suhu,
        kelembaban,
        timestamp: Utc::now().to_rfc3339(),
    };

    match state.sensor_collection.insert_one(&data, None).await {
        Ok(_) => {
            println!("💾 [MongoDB] Tersimpan: {} - {}°C / {}%", device_id, suhu, kelembaban);
            Ok(())
        }
        Err(e) => {
            let err = format!("{:?}", e);
            println!("❌ [MongoDB] Gagal simpan: {}", err);
            Err(err)
        }
    }
}

// ============================================================
// 5. ENDPOINT HTTP: POST /data
// ============================================================
#[post("/data")]
async fn terima_data(
    data: web::Json<SensorDataInput>,
    state: web::Data<AppState>,
) -> impl Responder {
    let input = data.into_inner();

    match simpan_data_mongo(
        &state,
        input.device_id.clone(),
        input.suhu,
        input.kelembaban,
    )
    .await
    {
        Ok(_) => HttpResponse::Ok().json(serde_json::json!({
            "pesan": "Data berhasil disimpan!",
            "device_id": input.device_id,
            "suhu": input.suhu,
            "kelembaban": input.kelembaban
        })),
        Err(e) => HttpResponse::InternalServerError().json(serde_json::json!({
            "error": format!("Gagal simpan: {}", e)
        })),
    }
}

// ============================================================
// 6. ENDPOINT HTTP: GET /data (50 terakhir, multi-format)
// ============================================================
#[get("/data")]
async fn ambil_data(state: web::Data<AppState>) -> impl Responder {
    use futures_util::TryStreamExt;
    use mongodb::bson::Document;

    let collection: Collection<Document> = state.sensor_collection.clone_with_type();

    let find_options = FindOptions::builder()
        .sort(doc! { "_id": -1 })
        .limit(50)
        .build();

    let cursor_result = collection
        .find(doc! { "device_id": { "$type": "string" } }, find_options)
        .await;

    match cursor_result {
        Ok(cursor) => match cursor.try_collect::<Vec<Document>>().await {
            Ok(docs) => {
                let mut results = Vec::new();

                for d in docs {
                    let device_id = match d.get_str("device_id") {
                        Ok(v) => v.to_string(),
                        Err(_) => continue,
                    };

                    // --- Cari suhu (multi-format) ---
                    let mut suhu: Option<f64> = None;
                    if let Ok(v) = d.get_f64("suhu") {
                        suhu = Some(v);
                    } else if let Ok(v) = d.get_i32("suhu") {
                        suhu = Some(v as f64);
                    }
                    if suhu.is_none() {
                        if let Ok(sensors) = d.get_document("sensors") {
                            if let Ok(v) = sensors.get_f64("dht1_temp") {
                                suhu = Some(v);
                            } else if let Ok(v) = sensors.get_i32("dht1_temp") {
                                suhu = Some(v as f64);
                            }
                        }
                    }
                    if suhu.is_none() {
                        if let Ok(v) = d.get_f64("temperature") {
                            suhu = Some(v);
                        } else if let Ok(v) = d.get_i32("temperature") {
                            suhu = Some(v as f64);
                        }
                    }
                    let suhu = suhu.unwrap_or(0.0);

                    // --- Cari kelembaban (multi-format) ---
                    let mut kelembaban: Option<f64> = None;
                    if let Ok(v) = d.get_f64("kelembaban") {
                        kelembaban = Some(v);
                    } else if let Ok(v) = d.get_i32("kelembaban") {
                        kelembaban = Some(v as f64);
                    }
                    if kelembaban.is_none() {
                        if let Ok(v) = d.get_f64("humidity") {
                            kelembaban = Some(v);
                        } else if let Ok(v) = d.get_i32("humidity") {
                            kelembaban = Some(v as f64);
                        }
                    }
                    if kelembaban.is_none() {
                        if let Ok(sensors) = d.get_document("sensors") {
                            if let Ok(v) = sensors.get_f64("dht1_hum") {
                                kelembaban = Some(v);
                            } else if let Ok(v) = sensors.get_i32("dht1_hum") {
                                kelembaban = Some(v as f64);
                            }
                        }
                    }
                    let kelembaban = kelembaban.unwrap_or(0.0);

                    // --- Timestamp ---
                    let timestamp = if let Ok(ts) = d.get_str("received_at") {
                        ts.to_string()
                    } else if let Ok(ts) = d.get_str("timestamp") {
                        ts.to_string()
                    } else if let Ok(ts) = d.get_i64("timestamp") {
                        ts.to_string()
                    } else if let Ok(ts) = d.get_i32("timestamp") {
                        ts.to_string()
                    } else {
                        "-".to_string()
                    };

                    let id = d
                        .get_object_id("_id")
                        .map(|o| o.to_hex())
                        .unwrap_or_default();

                    results.push(serde_json::json!({
                        "_id": id,
                        "device_id": device_id,
                        "suhu": suhu,
                        "kelembaban": kelembaban,
                        "timestamp": timestamp
                    }));
                }

                HttpResponse::Ok().json(results)
            }
            Err(e) => HttpResponse::InternalServerError().json(serde_json::json!({
                "error": format!("Gagal baca: {:?}", e)
            })),
        },
        Err(e) => HttpResponse::InternalServerError().json(serde_json::json!({
            "error": format!("Gagal query: {:?}", e)
        })),
    }
}

// ============================================================
// 7. ENDPOINT HTTP: GET /
// ============================================================
#[get("/")]
async fn halo_dunia() -> impl Responder {
    HttpResponse::Ok().body("Halo! Server Rust IoT + MongoDB berhasil jalan! ✅")
}

// ============================================================
// 8. ENDPOINT OTA: POST /ota/upload
// ============================================================
#[post("/ota/upload")]
async fn upload_firmware(
    mut payload: Multipart,
    state: web::Data<AppState>,
) -> impl Responder {
    fs::create_dir_all("firmware").ok();

    let mut filename = String::new();
    let mut file_data: Vec<u8> = Vec::new();
    let mut version = String::from("v1.0.0");
    let mut description = String::from("No description");

    while let Some(item) = payload.next().await {
        let mut field = match item {
            Ok(f) => f,
            Err(_) => continue,
        };
        let field_name = field.name().unwrap_or("").to_string();
        let mut content: Vec<u8> = Vec::new();
        while let Some(chunk) = field.next().await {
            match chunk {
                Ok(bytes) => content.extend_from_slice(&bytes),
                Err(_) => continue,
            }
        }

        match field_name.as_str() {
            "file" => {
                let cd = field.content_disposition();
                filename = cd
                    .and_then(|c| c.get_filename().map(String::from))
                    .unwrap_or_else(|| "firmware.bin".to_string());
                file_data = content;
            }
            "version" => version = String::from_utf8_lossy(&content).to_string(),
            "description" => description = String::from_utf8_lossy(&content).to_string(),
            _ => {}
        }
    }

    if file_data.is_empty() {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": "File firmware kosong"
        }));
    }

    let id = uuid::Uuid::new_v4().to_string();
    let unique_filename = format!("{}_{}", &id[..8], filename);
    let file_path = format!("firmware/{}", unique_filename);

    let mut file = match fs::File::create(&file_path) {
        Ok(f) => f,
        Err(e) => {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "error": format!("Gagal simpan file: {}", e)
            }));
        }
    };
    if let Err(e) = file.write_all(&file_data) {
        return HttpResponse::InternalServerError().json(serde_json::json!({
            "error": format!("Gagal nulis: {}", e)
        }));
    }

    let info = FirmwareInfo {
        id: id.clone(),
        filename: unique_filename.clone(),
        version: version.clone(),
        size: file_data.len() as u64,
        uploaded_at: Utc::now().to_rfc3339(),
        description: description.clone(),
    };

    state.firmwares.lock().unwrap().push(info.clone());

    println!("📦 [OTA] Firmware baru: {} versi {}", unique_filename, version);

    HttpResponse::Ok().json(serde_json::json!({
        "pesan": "Firmware berhasil diupload!",
        "firmware": info
    }))
}

// ============================================================
// 9. ENDPOINT OTA
// ============================================================
#[get("/ota/list")]
async fn list_firmware(state: web::Data<AppState>) -> impl Responder {
    let firmwares = state.firmwares.lock().unwrap();
    HttpResponse::Ok().json(&*firmwares)
}

#[get("/ota/download/{id}")]
async fn download_firmware(
    path: web::Path<String>,
    state: web::Data<AppState>,
) -> impl Responder {
    let id = path.into_inner();
    let firmwares = state.firmwares.lock().unwrap();

    let fw = match firmwares.iter().find(|f| f.id == id) {
        Some(f) => f.clone(),
        None => {
            return HttpResponse::NotFound().json(serde_json::json!({
                "error": "Firmware gak ditemukan"
            }));
        }
    };

    let file_path = format!("firmware/{}", fw.filename);
    match fs::read(&file_path) {
        Ok(content) => {
            println!("📤 [OTA] Download: {}", fw.filename);
            HttpResponse::Ok()
                .content_type("application/octet-stream")
                .insert_header((
                    "Content-Disposition",
                    format!("attachment; filename=\"{}\"", fw.filename),
                ))
                .body(content)
        }
        Err(e) => HttpResponse::InternalServerError().json(serde_json::json!({
            "error": format!("Gagal baca: {}", e)
        })),
    }
}

#[get("/ota/latest")]
async fn latest_firmware(state: web::Data<AppState>) -> impl Responder {
    let firmwares = state.firmwares.lock().unwrap();
    match firmwares.last() {
        Some(fw) => HttpResponse::Ok().json(fw),
        None => HttpResponse::NotFound().json(serde_json::json!({
            "error": "Belum ada firmware"
        })),
    }
}

// ============================================================
// 10. MQTT SUBSCRIBER
// ============================================================
async fn start_mqtt_subscriber(state: web::Data<AppState>) {
    let mut mqttoptions = MqttOptions::new("rust_backend_client", "broker.hivemq.com", 1883);
    mqttoptions.set_keep_alive(Duration::from_secs(5));

    let (client, mut eventloop) = AsyncClient::new(mqttoptions, 10);

    match client
        .subscribe("kelas_c_unik_123/data", QoS::AtMostOnce)
        .await
    {
        Ok(_) => println!("📡 [MQTT] Subscribed ke 'kelas_c_unik_123/data'"),
        Err(e) => println!("❌ [MQTT] Gagal subscribe: {}", e),
    }

    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Incoming::Publish(publish))) => {
                let payload = String::from_utf8_lossy(&publish.payload);
                println!("📨 [MQTT] Data: {}", payload);

                if let Ok(data) = serde_json::from_str::<SensorDataKelasA>(&payload) {
                    let _ = simpan_data_mongo(
                        &state,
                        "KelasA".to_string(),
                        data.temperature,
                        data.humidity,
                    )
                    .await;
                    continue;
                }

                if let Ok(data) = serde_json::from_str::<SensorDataInput>(&payload) {
                    let _ = simpan_data_mongo(
                        &state,
                        data.device_id,
                        data.suhu,
                        data.kelembaban,
                    )
                    .await;
                    continue;
                }
            }
            Ok(_) => {}
            Err(e) => eprintln!("⚠️ [MQTT] Error: {:?}", e),
        }
    }
}

// ============================================================
// 11. MAIN
// ============================================================
#[actix_web::main]
async fn main() -> std::io::Result<()> {
    fs::create_dir_all("firmware").ok();

    dotenvy::dotenv().ok();

    let mongo_uri = std::env::var("MONGODB_URI")
        .expect("❌ MONGODB_URI gak ada di file .env");
    let mongo_db = std::env::var("MONGODB_DB").unwrap_or_else(|_| "iotdb".to_string());
    let mongo_col =
        std::env::var("MONGODB_COLLECTION").unwrap_or_else(|_| "sensordata".to_string());

    println!("🔌 Menghubungkan ke MongoDB Atlas...");

    let mut client_options = ClientOptions::parse(&mongo_uri)
        .await
        .expect("❌ Gagal parse connection string");
    client_options.retry_writes = Some(false);

    let client =
        Client::with_options(client_options).expect("❌ Gagal bikin MongoDB client");

    client
        .database("admin")
        .run_command(doc! { "ping": 1 }, None)
        .await
        .expect("❌ Gagal ping MongoDB");

    println!("✅ MongoDB connected!");

    let sensor_collection: Collection<SensorData> =
        client.database(&mongo_db).collection(&mongo_col);

    let app_state = web::Data::new(AppState {
        firmwares: Mutex::new(Vec::new()),
        sensor_collection,
    });

    let mqtt_state = app_state.clone();
    tokio::spawn(async move {
        start_mqtt_subscriber(mqtt_state).await;
    });

    println!("\n🚀 SERVER NYALA di http://127.0.0.1:8080\n");

    HttpServer::new(move || {
        App::new()
            .wrap(Cors::permissive())
            .app_data(app_state.clone())
            .service(terima_data)
            .service(ambil_data)
            .service(halo_dunia)
            .service(upload_firmware)
            .service(list_firmware)
            .service(download_firmware)
            .service(latest_firmware)
    })
    .bind(("0.0.0.0", 8080))?
    .run()
    .await
}