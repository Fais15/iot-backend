use actix_web::{get, post, web, App, HttpResponse, HttpServer, Responder};
use actix_cors::Cors;
use serde::{Deserialize, Serialize};
use chrono::Utc;
use rumqttc::{AsyncClient, Event, EventLoop, Incoming, MqttOptions, QoS};
use std::time::Duration;

use mongodb::{bson::doc, options::{ClientOptions, FindOptions}, Client, Collection, Database};

mod ingest;
mod ota;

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
// 3. STATE GLOBAL
// ============================================================
// Daftar firmware tidak lagi disimpan di memori: registri ada di MongoDB
// (lihat ota.rs), sehingga tidak hilang saat server restart.
struct AppState {
    sensor_collection: Collection<SensorData>,
    db: Database,
    mqtt: AsyncClient,
    /// Bila diisi (MQTT_TENANT), hanya topik iot5/{tenant}/... yang berlangganan dan diproses.
    tenant: Option<String>,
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
// 10. MQTT SUBSCRIBER
// ============================================================
async fn start_mqtt_subscriber(
    state: web::Data<AppState>,
    client: AsyncClient,
    mut eventloop: EventLoop,
) {
    loop {
        match eventloop.poll().await {
            // Langganan dipasang ulang setiap kali koneksi (kembali) tersambung.
            Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                println!("📡 [MQTT] Tersambung, memasang langganan...");
                let t = state.tenant.as_deref().unwrap_or("+");
                let langganan = [
                    ("kelas_c_unik_123/data".to_string(), QoS::AtMostOnce),
                    (format!("iot5/{}/+/ota/status", t), QoS::AtLeastOnce),
                    (format!("iot5/{}/+/ota/ack", t), QoS::AtLeastOnce),
                    (format!("iot5/{}/+/telemetry/#", t), QoS::AtLeastOnce),
                    (format!("iot5/{}/+/event/#", t), QoS::AtLeastOnce),
                    (format!("iot5/{}/+/state/#", t), QoS::AtLeastOnce),
                ];
                for (topik, qos) in langganan {
                    match client.subscribe(topik.clone(), qos).await {
                        Ok(_) => println!("📡 [MQTT] Subscribed ke '{}'", topik),
                        Err(e) => println!("❌ [MQTT] Gagal subscribe {}: {}", topik, e),
                    }
                }
            }
            Ok(Event::Incoming(Incoming::Publish(publish))) => {
                // Kontrak iot5/...: OTA ke modul ota, sisanya (telemetry/event/state) ke modul ingest.
                if publish.topic.starts_with("iot5/") {
                    // Pengaman tambahan: abaikan tenant lain bila filter aktif.
                    if let Some(t) = &state.tenant {
                        if publish.topic.split('/').nth(1) != Some(t.as_str()) {
                            continue;
                        }
                    }
                    if publish.topic.split('/').nth(3) == Some("ota") {
                        ota::handle_mqtt(&state, &publish.topic, &publish.payload).await;
                    } else {
                        ingest::handle_mqtt(&state, &publish.topic, &publish.payload).await;
                    }
                    continue;
                }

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
            Err(e) => {
                eprintln!("⚠️ [MQTT] Error: {:?}", e);
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    }
}

// ============================================================
// 11. MAIN
// ============================================================
#[actix_web::main]
async fn main() -> std::io::Result<()> {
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

    let db = client.database(&mongo_db);
    let sensor_collection: Collection<SensorData> = db.collection(&mongo_col);
    ota::ensure_indexes(&db).await;
    ingest::ensure_indexes(&db).await;

    // --- MQTT: alamat broker dan kredensial dibaca dari .env ---
    let mqtt_host = std::env::var("MQTT_HOST")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "broker.hivemq.com".to_string());
    let mqtt_port: u16 = std::env::var("MQTT_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(1883);
    let mqtt_id = std::env::var("MQTT_CLIENT_ID")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "rust_backend_client".to_string());
    // MQTT_PREFER_IPV4=true: pakai alamat IPv4 broker (berguna bila jaringan/VPN/WARP tidak mendukung IPv6).
    let mqtt_host = if std::env::var("MQTT_PREFER_IPV4").map(|v| v == "true" || v == "1").unwrap_or(false) {
        let ipv4 = match tokio::net::lookup_host((mqtt_host.as_str(), mqtt_port)).await {
            Ok(mut it) => it.find(|a| a.is_ipv4()).map(|a| a.ip().to_string()),
            Err(_) => None,
        };
        ipv4.unwrap_or(mqtt_host)
    } else {
        mqtt_host
    };
    let mut mqttoptions = MqttOptions::new(mqtt_id, mqtt_host, mqtt_port);
    mqttoptions.set_keep_alive(Duration::from_secs(5));
    mqttoptions.set_max_packet_size(20 * 1024, 20 * 1024);
    // Baris kosong di .env (MQTT_USER=) dianggap tidak diisi.
    let ada = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    if let (Some(u), Some(p)) = (ada("MQTT_USER"), ada("MQTT_PASSWORD")) {
        mqttoptions.set_credentials(u, p);
    }
    let (mqtt_client, eventloop) = AsyncClient::new(mqttoptions, 256);

    let tenant = std::env::var("MQTT_TENANT").ok().filter(|v| !v.is_empty());
    match &tenant {
        Some(t) => {
            let ok = t.len() <= 40
                && t.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
            assert!(ok, "❌ MQTT_TENANT hanya boleh huruf kecil, angka, tanda hubung");
            println!("🔒 Filter tenant aktif: hanya iot5/{}/...", t);
        }
        None => println!("⚠️ MQTT_TENANT belum diisi: backend menerima SEMUA tenant di broker"),
    }

    let app_state = web::Data::new(AppState {
        sensor_collection,
        db,
        mqtt: mqtt_client.clone(),
        tenant,
    });

    let mqtt_state = app_state.clone();
    tokio::spawn(async move {
        start_mqtt_subscriber(mqtt_state, mqtt_client, eventloop).await;
    });

    println!("\n🚀 SERVER NYALA di http://127.0.0.1:8080\n");

    HttpServer::new(move || {
        // Bila ALLOWED_ORIGIN diisi (mis. alamat Netlify), hanya asal itu yang diizinkan.
        let cors = match std::env::var("ALLOWED_ORIGIN") {
            Ok(o) if !o.is_empty() => Cors::default()
                .allowed_origin(&o)
                .allow_any_method()
                .allow_any_header(),
            _ => Cors::permissive(),
        };
        App::new()
            .wrap(cors)
            .app_data(app_state.clone())
            .service(terima_data)
            .service(ambil_data)
            .service(halo_dunia)
            .configure(ota::configure)
            .configure(ingest::configure)
    })
    .bind(("0.0.0.0", 8080))?
    .run()
    .await
}
