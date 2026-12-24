//! Modul OTA (Kelas 5C): registri firmware, pembuat manifes, pengirim potongan,
//! pemantau status/ack perangkat, dan riwayat kampanye.
//! Mengacu pada Lampiran B panduan penugasan (kontrak OTA v1.0).

use crate::ingest::surat_mati;
use crate::AppState;
use actix_multipart::Multipart;
use actix_web::http::StatusCode;
use actix_web::{get, post, web, HttpRequest, HttpResponse};
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use chrono::{SecondsFormat, Utc};
use futures_util::{StreamExt, TryStreamExt};
use mongodb::bson::{doc, spec::BinarySubtype, Binary, Bson, Document};
use mongodb::options::{FindOptions, IndexOptions};
use mongodb::{Database, IndexModel};
use rumqttc::QoS;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::Duration;

const MAX_FW_BYTES: usize = 8 * 1024 * 1024; // batas dokumen MongoDB 16 MB
const MAX_PAYLOAD_BYTES: usize = 4096;
// Berkas firmware disimpan per potongan agar tiap dokumen jauh di bawah batas 2 MB (Azure Cosmos DB untuk MongoDB).
const BLOB_CHUNK: usize = 512 * 1024;
// Sepuluh nama keadaan wajib (Gambar 10.1 / Tabel B.2).
const STATES: [&str; 10] = [
    "IDLE", "OFFERED", "DOWNLOADING", "VERIFYING", "READY_TO_BOOT",
    "REBOOTING", "SELF_TEST", "CONFIRMED", "FAILED", "ROLLED_BACK",
];

// ---------------------------------------------------------------- util
fn terminal(s: &str) -> bool {
    matches!(s, "CONFIRMED" | "FAILED" | "ROLLED_BACK")
}
fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
}
fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}
fn err(code: StatusCode, msg: &str) -> HttpResponse {
    HttpResponse::build(code).json(json!({ "error": msg }))
}
fn id_ok(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 40
        && s.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}
fn ver_ok(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 32
        && s.chars().all(|c| c.is_ascii_alphanumeric() || "._-+".contains(c))
}
fn gi(d: &Document, k: &str) -> i64 {
    match d.get(k) {
        Some(Bson::Int64(v)) => *v,
        Some(Bson::Int32(v)) => *v as i64,
        Some(Bson::Double(v)) => *v as i64,
        _ => 0,
    }
}
fn gs<'a>(d: &'a Document, k: &str) -> &'a str {
    d.get_str(k).unwrap_or("")
}
fn to_json(d: &Document) -> Value {
    serde_json::to_value(d).unwrap_or(Value::Null)
}
fn env_i64(k: &str, default: i64) -> i64 {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}
fn opt_s(v: &Value, k: &str) -> Option<String> {
    v.get(k).and_then(Value::as_str).map(String::from)
}
fn opt_n(v: &Value, k: &str) -> Option<i64> {
    v.get(k).and_then(Value::as_i64)
}

/// Operasi tulis (upload, buat kampanye, unduh) hanya untuk pemegang token admin.
/// Bila OTA_ADMIN_TOKEN belum diatur di server, operasi ditolak (aman secara baku).
fn cek_token(req: &HttpRequest) -> Result<(), HttpResponse> {
    let expected = std::env::var("OTA_ADMIN_TOKEN").unwrap_or_default();
    if expected.len() < 12 {
        return Err(err(
            StatusCode::SERVICE_UNAVAILABLE,
            "OTA_ADMIN_TOKEN belum diatur di server (minimal 12 karakter)",
        ));
    }
    let given = req
        .headers()
        .get("x-admin-token")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let (a, b) = (given.as_bytes(), expected.as_bytes());
    let mut diff = (a.len() != b.len()) as u8;
    for i in 0..a.len().min(b.len()) {
        diff |= a[i] ^ b[i];
    }
    if diff == 0 {
        Ok(())
    } else {
        Err(err(StatusCode::UNAUTHORIZED, "Token admin salah"))
    }
}

async fn fetch_all(
    db: &Database,
    coll: &str,
    filter: Document,
    opts: FindOptions,
) -> Result<Vec<Document>, String> {
    let cur = db
        .collection::<Document>(coll)
        .find(filter, opts)
        .await
        .map_err(|e| e.to_string())?;
    cur.try_collect().await.map_err(|e| e.to_string())
}

/// Rakit berkas firmware dari potongan (atau dokumen tunggal format lama di `firmware_blobs`).
async fn baca_blob(db: &Database, id: &str) -> Result<Option<Vec<u8>>, String> {
    let cur = db
        .collection::<Document>("firmware_chunks")
        .find(doc! {"id": id}, None)
        .await
        .map_err(|e| e.to_string())?;
    let mut docs: Vec<Document> = cur.try_collect().await.map_err(|e| e.to_string())?;
    if docs.is_empty() {
        let lama = db
            .collection::<Document>("firmware_blobs")
            .find_one(doc! {"id": id}, None)
            .await
            .map_err(|e| e.to_string())?;
        return Ok(lama.and_then(|d| d.get_binary_generic("data").ok().cloned()));
    }
    docs.sort_by_key(|d| gi(d, "idx"));
    let mut out: Vec<u8> = Vec::new();
    for d in &docs {
        out.extend_from_slice(d.get_binary_generic("data").map_err(|_| "Data firmware rusak".to_string())?);
    }
    Ok(Some(out))
}

pub async fn ensure_indexes(db: &Database) {
    // (koleksi, kunci, unik)
    let daftar: Vec<(&str, Document, bool)> = vec![
        ("firmware", doc! {"id": 1}, true),
        ("firmware", doc! {"version_code": 1}, true),
        ("firmware_chunks", doc! {"id": 1, "idx": 1}, true),
        ("ota_campaigns", doc! {"campaign_id": 1, "device_id": 1}, true),
        ("ota_events", doc! {"device_id": 1, "msg_id": 1}, true), // deduplikasi QoS 1
        ("ota_events", doc! {"campaign_id": 1, "received_ms": 1}, false),
    ];
    for (koleksi, kunci, unik) in daftar {
        let model = IndexModel::builder()
            .keys(kunci)
            .options(IndexOptions::builder().unique(unik).build())
            .build();
        if let Err(e) = db.collection::<Document>(koleksi).create_index(model, None).await {
            eprintln!("⚠️ [OTA] Gagal bikin indeks di {}: {}", koleksi, e);
        }
    }
}

pub fn configure(cfg: &mut web::ServiceConfig) {
    cfg.service(upload_firmware)
        .service(list_firmware)
        .service(latest_firmware)
        .service(download_firmware)
        .service(buat_kampanye)
        .service(daftar_kampanye)
        .service(registri_csv);
}

// ------------------------------------------------------------ registri
#[post("/ota/upload")]
async fn upload_firmware(
    req: HttpRequest,
    mut payload: Multipart,
    state: web::Data<AppState>,
) -> HttpResponse {
    if let Err(r) = cek_token(&req) {
        return r;
    }
    let mut filename = String::from("firmware.bin");
    let mut data: Vec<u8> = Vec::new();
    let mut version = String::new();
    let mut version_code: Option<i64> = None;
    let mut description = String::new();

    while let Some(item) = payload.next().await {
        let mut field = match item {
            Ok(f) => f,
            Err(e) => return err(StatusCode::BAD_REQUEST, &format!("Form rusak: {}", e)),
        };
        let name = field.name().unwrap_or("").to_string();
        let fname = field
            .content_disposition()
            .and_then(|c| c.get_filename().map(String::from));
        let mut content: Vec<u8> = Vec::new();
        while let Some(chunk) = field.next().await {
            match chunk {
                Ok(b) => content.extend_from_slice(&b),
                Err(e) => return err(StatusCode::BAD_REQUEST, &format!("Upload terputus: {}", e)),
            }
            if content.len() > MAX_FW_BYTES {
                return err(StatusCode::PAYLOAD_TOO_LARGE, "File firmware melebihi 8 MB");
            }
        }
        let text = String::from_utf8_lossy(&content).trim().to_string();
        match name.as_str() {
            "file" => {
                if let Some(f) = fname {
                    filename = f
                        .chars()
                        .filter(|c| c.is_ascii_alphanumeric() || "._-".contains(*c))
                        .take(80)
                        .collect();
                }
                data = content;
            }
            "version" => version = text,
            "version_code" => version_code = text.parse::<i64>().ok(),
            "description" => description = text.chars().take(500).collect(),
            _ => {}
        }
    }

    if data.is_empty() {
        return err(StatusCode::BAD_REQUEST, "File firmware kosong");
    }
    if !ver_ok(&version) {
        return err(StatusCode::BAD_REQUEST, "Versi tidak valid (huruf, angka, . _ - + ; maks 32 karakter)");
    }
    let code = match version_code {
        Some(c) if c > 0 => c,
        _ => return err(StatusCode::BAD_REQUEST, "Kode versi harus angka bulat > 0 (dipakai perangkat untuk cek versi naik)"),
    };

    let fw = state.db.collection::<Document>("firmware");
    if let Ok(Some(_)) = fw.find_one(doc! {"version_code": code}, None).await {
        return err(StatusCode::CONFLICT, "Kode versi itu sudah dipakai firmware lain");
    }

    let id = uuid::Uuid::new_v4().to_string();
    let sha = hex::encode(Sha256::digest(&data));
    let size = data.len() as i64;
    let blobs = state.db.collection::<Document>("firmware_chunks");
    for (i, part) in data.chunks(BLOB_CHUNK).enumerate() {
        let d = doc! {
            "id": &id, "idx": i as i64,
            "data": Bson::Binary(Binary { subtype: BinarySubtype::Generic, bytes: part.to_vec() }),
        };
        if let Err(e) = blobs.insert_one(d, None).await {
            let _ = blobs.delete_many(doc! {"id": &id}, None).await;
            return err(StatusCode::INTERNAL_SERVER_ERROR, &format!("Gagal simpan file: {}", e));
        }
    }
    let meta = doc! {
        "id": &id,
        "filename": &filename,
        "version": &version,
        "version_code": code,
        "size": size,
        "sha256": &sha,
        "description": &description,
        "uploaded_at": now_iso(),
        // Firmware uji-gagal (T-OTA-05) ditandai dan tidak bisa dikirim tanpa persetujuan eksplisit.
        "failtest": version.contains("-failtest"),
    };
    if let Err(e) = fw.insert_one(meta.clone(), None).await {
        let _ = blobs.delete_many(doc! {"id": &id}, None).await;
        return err(StatusCode::INTERNAL_SERVER_ERROR, &format!("Gagal simpan registri: {}", e));
    }
    println!("📦 [OTA] Firmware baru: {} versi {} sha256 {}", filename, version, sha);
    HttpResponse::Ok().json(json!({ "pesan": "Firmware berhasil diupload!", "firmware": to_json(&meta) }))
}

#[get("/ota/list")]
async fn list_firmware(state: web::Data<AppState>) -> HttpResponse {
    let opts = FindOptions::builder()
        .sort(doc! {"version_code": 1})
        .projection(doc! {"_id": 0})
        .build();
    match fetch_all(&state.db, "firmware", doc! {}, opts).await {
        Ok(v) => HttpResponse::Ok().json(v.iter().map(to_json).collect::<Vec<_>>()),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

#[get("/ota/latest")]
async fn latest_firmware(state: web::Data<AppState>) -> HttpResponse {
    let opts = FindOptions::builder()
        .sort(doc! {"version_code": -1})
        .limit(1)
        .projection(doc! {"_id": 0})
        .build();
    match fetch_all(&state.db, "firmware", doc! {}, opts).await {
        Ok(v) if !v.is_empty() => HttpResponse::Ok().json(to_json(&v[0])),
        Ok(_) => err(StatusCode::NOT_FOUND, "Belum ada firmware"),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

#[get("/ota/download/{id}")]
async fn download_firmware(
    req: HttpRequest,
    path: web::Path<String>,
    state: web::Data<AppState>,
) -> HttpResponse {
    if let Err(r) = cek_token(&req) {
        return r;
    }
    let id = path.into_inner();
    match baca_blob(&state.db, &id).await {
        Ok(Some(bytes)) => HttpResponse::Ok()
            .content_type("application/octet-stream")
            .insert_header(("Content-Disposition", format!("attachment; filename=\"{}.bin\"", id)))
            .body(bytes),
        Ok(None) => err(StatusCode::NOT_FOUND, "Firmware tidak ditemukan"),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

// ----------------------------------------------------------- kampanye
#[derive(Deserialize)]
struct BuatKampanye {
    firmware_id: String,
    tenant: String,
    device_ids: Vec<String>,
    chunk_size_byte: Option<usize>,
    timeout_unduh_s: Option<i64>,
    timeout_self_test_s: Option<i64>,
    allow_downgrade: Option<bool>,
    min_fw_version_code: Option<i64>,
    izinkan_failtest: Option<bool>,
}

#[post("/ota/campaigns")]
async fn buat_kampanye(
    req: HttpRequest,
    body: web::Json<BuatKampanye>,
    state: web::Data<AppState>,
) -> HttpResponse {
    if let Err(r) = cek_token(&req) {
        return r;
    }
    let b = body.into_inner();
    if !id_ok(&b.tenant) {
        return err(StatusCode::BAD_REQUEST, "tenant: hanya huruf kecil, angka, tanda hubung");
    }
    if b.device_ids.is_empty() || b.device_ids.len() > 10 || !b.device_ids.iter().all(|d| id_ok(d)) {
        return err(StatusCode::BAD_REQUEST, "device_ids: 1-10 ID (huruf kecil, angka, tanda hubung)");
    }
    let chunk = b.chunk_size_byte.unwrap_or(1024);
    if !(256..=4096).contains(&chunk) {
        return err(StatusCode::BAD_REQUEST, "chunk_size_byte harus 256-4096");
    }
    let t_unduh = b.timeout_unduh_s.unwrap_or(300).clamp(30, 3600);
    let t_self = b.timeout_self_test_s.unwrap_or(60).clamp(10, 600);
    let allow_down = b.allow_downgrade.unwrap_or(false);
    let min_code = b.min_fw_version_code.unwrap_or(0).max(0);

    let fw = match state
        .db
        .collection::<Document>("firmware")
        .find_one(doc! {"id": &b.firmware_id}, None)
        .await
    {
        Ok(Some(d)) => d,
        Ok(None) => return err(StatusCode::NOT_FOUND, "Firmware tidak ada di registri"),
        Err(e) => return err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    };
    if fw.get_bool("failtest").unwrap_or(false) && !b.izinkan_failtest.unwrap_or(false) {
        return err(StatusCode::BAD_REQUEST, "Firmware bertanda -failtest: set izinkan_failtest=true bila memang untuk uji rollback");
    }
    let data: Vec<u8> = match baca_blob(&state.db, &b.firmware_id).await {
        Ok(Some(v)) => v,
        Ok(None) => return err(StatusCode::INTERNAL_SERVER_ERROR, "Berkas firmware tidak ditemukan"),
        Err(e) => return err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    };
    let sha = hex::encode(Sha256::digest(&data));
    if sha != gs(&fw, "sha256") {
        return err(StatusCode::INTERNAL_SERVER_ERROR, "Hash berkas tidak cocok dengan registri; kampanye dibatalkan");
    }

    let count = (data.len() + chunk - 1) / chunk;
    let version = gs(&fw, "version").to_string();
    let code = gi(&fw, "version_code");
    let cid = format!("ota-{}-{}", Utc::now().format("%Y%m%d"), &uuid::Uuid::new_v4().to_string()[..6]);

    let mut docs: Vec<Document> = Vec::new();
    for d in &b.device_ids {
        docs.push(doc! {
            "campaign_id": &cid, "device_id": d.as_str(), "tenant": &b.tenant,
            "firmware_id": &b.firmware_id, "fw_version": &version, "fw_version_code": code,
            "fw_sha256": &sha, "fw_size_byte": data.len() as i64,
            "chunk_size_byte": chunk as i64, "chunk_count": count as i64, "chunk_total": count as i64,
            "state": "BELUM_DIKIRIM", "alasan": Bson::Null, "dari_perangkat": false, "terminal": false,
            "chunk_terkirim": 0_i64, "chunk_diterima": 0_i64, "acked_seq": Vec::<i64>::new(), "ack_gagal": 0_i64,
            "allow_downgrade": allow_down, "min_fw_version_code": min_code,
            "timeout_unduh_s": t_unduh, "timeout_self_test_s": t_self,
            "created_at": now_iso(), "created_ms": now_ms(),
            "updated_at": now_iso(), "updated_ms": now_ms(), "state_since_ms": now_ms(),
        });
    }
    if let Err(e) = state.db.collection::<Document>("ota_campaigns").insert_many(docs, None).await {
        return err(StatusCode::INTERNAL_SERVER_ERROR, &format!("Gagal catat kampanye: {}", e));
    }

    let data = Arc::new(data);
    for d in &b.device_ids {
        let manifest = json!({
            "schema_version": "1.0", "campaign_id": cid, "device_id": d, "ts": now_iso(),
            "fw_version": version, "fw_version_code": code, "fw_sha256": sha,
            "fw_size_byte": data.len(), "chunk_size_byte": chunk, "chunk_count": count,
            "chunk_encoding": "base64", "min_fw_version_code": min_code,
            "allow_downgrade": allow_down, "timeout_unduh_s": t_unduh, "timeout_self_test_s": t_self,
        });
        tokio::spawn(kirim_ke_perangkat(
            state.clone(), b.tenant.clone(), d.clone(), cid.clone(),
            manifest, data.clone(), chunk, count,
        ));
    }
    println!("🚀 [OTA] Kampanye {} → {} perangkat, {} potongan", cid, b.device_ids.len(), count);
    HttpResponse::Ok().json(json!({
        "pesan": "Kampanye dimulai",
        "campaign_id": cid, "fw_version": version,
        "jumlah_potongan": count, "perangkat": b.device_ids,
    }))
}

async fn set_state(state: &AppState, cid: &str, device: &str, st: &str, alasan: Option<&str>, term: bool) {
    let upd = doc! {"$set": {
        "state": st, "alasan": alasan, "terminal": term,
        "updated_at": now_iso(), "updated_ms": now_ms(), "state_since_ms": now_ms(),
    }};
    let _ = state
        .db
        .collection::<Document>("ota_campaigns")
        .update_one(doc! {"campaign_id": cid, "device_id": device}, upd, None)
        .await;
}

/// Kirim manifes, tunggu perangkat siap (DOWNLOADING), lalu kirim potongan dengan laju terbatas.
#[allow(clippy::too_many_arguments)]
async fn kirim_ke_perangkat(
    state: web::Data<AppState>,
    tenant: String,
    device: String,
    cid: String,
    manifest: Value,
    data: Arc<Vec<u8>>,
    chunk: usize,
    count: usize,
) {
    let col = state.db.collection::<Document>("ota_campaigns");
    let filter = doc! {"campaign_id": &cid, "device_id": &device};
    let base = format!("iot5/{}/{}/ota", tenant, device);

    if let Err(e) = state
        .mqtt
        .publish(format!("{}/offer", base), QoS::AtLeastOnce, false, manifest.to_string())
        .await
    {
        eprintln!("❌ [OTA] Gagal publish offer {}: {}", device, e);
        set_state(&state, &cid, &device, "GAGAL_KIRIM", Some("mqtt_publish_gagal"), true).await;
        return;
    }
    set_state(&state, &cid, &device, "OFFER_DIKIRIM", None, false).await;

    // Tunggu perangkat menerima manifes dan menyiapkan slot (baku 60 detik; OTA_OFFER_WAIT_S).
    let tunggu = env_i64("OTA_OFFER_WAIT_S", 60).clamp(2, 600);
    let mut siap = false;
    for _ in 0..(tunggu * 2) {
        tokio::time::sleep(Duration::from_millis(500)).await;
        if let Ok(Some(d)) = col.find_one(filter.clone(), None).await {
            let s = gs(&d, "state");
            if s == "DOWNLOADING" {
                siap = true;
                break;
            }
            if d.get_bool("terminal").unwrap_or(false) || !matches!(s, "OFFER_DIKIRIM" | "OFFERED") {
                return; // ditolak (FAILED) atau keadaan lain: jangan kirim potongan
            }
        }
    }
    if !siap {
        set_state(&state, &cid, &device, "OFFER_TIMEOUT", Some("perangkat_tidak_menjawab_offer"), true).await;
        return;
    }

    let interval = env_i64("OTA_CHUNK_INTERVAL_MS", 50).clamp(5, 2000) as u64;
    for seq in 0..count {
        let start = seq * chunk;
        let part = &data[start..(start + chunk).min(data.len())];
        let msg = json!({
            "schema_version": "1.0", "campaign_id": cid, "device_id": device,
            "seq": seq, "total": count, "data": B64.encode(part),
            "chunk_sha256": hex::encode(Sha256::digest(part)),
        });
        if let Err(e) = state
            .mqtt
            .publish(format!("{}/chunk", base), QoS::AtLeastOnce, false, msg.to_string())
            .await
        {
            eprintln!("❌ [OTA] Gagal publish potongan {}: {}", seq, e);
            set_state(&state, &cid, &device, "GAGAL_KIRIM", Some("mqtt_publish_gagal"), true).await;
            return;
        }
        if seq % 20 == 19 || seq + 1 == count {
            let _ = col
                .update_one(filter.clone(), doc! {"$set": {"chunk_terkirim": (seq + 1) as i64}}, None)
                .await;
            if let Ok(Some(d)) = col.find_one(filter.clone(), None).await {
                if d.get_bool("terminal").unwrap_or(false) {
                    return; // perangkat sudah FAILED (mis. tenggat unduh habis): berhenti kirim
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(interval)).await;
    }
    println!("✅ [OTA] Semua {} potongan terkirim ke {}", count, device);
}

// ------------------------------------------------ status / ack perangkat
/// Dipanggil subscriber MQTT untuk topik iot5/{tenant}/{device_id}/ota/{status|ack}.
pub async fn handle_mqtt(state: &AppState, topic: &str, payload: &[u8]) {
    let parts: Vec<&str> = topic.split('/').collect();
    if parts.len() != 5 || parts[0] != "iot5" || parts[3] != "ota" {
        return;
    }
    let (device, kind) = (parts[2], parts[4]);
    if kind != "status" && kind != "ack" {
        return;
    }
    if payload.len() > MAX_PAYLOAD_BYTES {
        return surat_mati(state, topic, payload, "terlalu_besar", "").await;
    }
    let v: Value = match serde_json::from_slice(payload) {
        Ok(v) => v,
        Err(_) => return surat_mati(state, topic, payload, "json_tidak_sah", "").await,
    };
    if v.get("schema_version").and_then(Value::as_str) != Some("1.0") {
        return surat_mati(state, topic, payload, "versi_tidak_dikenal", "").await;
    }
    if v.get("device_id").and_then(Value::as_str) != Some(device) {
        return surat_mati(state, topic, payload, "id_tidak_cocok", "").await;
    }
    if kind == "status" {
        proses_status(state, topic, payload, &v, device).await;
    } else {
        proses_ack(state, topic, payload, &v, device).await;
    }
}

async fn proses_status(state: &AppState, topic: &str, payload: &[u8], v: &Value, device: &str) {
    let st = v.get("state").and_then(Value::as_str).unwrap_or("");
    if !STATES.contains(&st) {
        return surat_mati(state, topic, payload, "tipe_salah", "state tidak dikenal").await;
    }
    let msg_id = match v.get("msg_id").and_then(Value::as_str) {
        Some(m) if !m.is_empty() => m,
        _ => return surat_mati(state, topic, payload, "medan_hilang", "msg_id").await,
    };
    let cid = opt_s(v, "campaign_id");

    // Rekam setiap transisi (riwayat lengkap, termasuk kegagalan). Duplikat QoS 1 dibuang.
    let ev = doc! {
        "device_id": device, "msg_id": msg_id, "campaign_id": cid.clone(),
        "ts": opt_s(v, "ts"), "state": st, "state_sebelumnya": opt_s(v, "state_sebelumnya"),
        "alasan": opt_s(v, "alasan"), "chunk_diterima": opt_n(v, "chunk_diterima"),
        "chunk_total": opt_n(v, "chunk_total"),
        "fw_version_berjalan": opt_s(v, "fw_version_berjalan"),
        "fw_version_sasaran": opt_s(v, "fw_version_sasaran"),
        "slot_aktif": opt_s(v, "slot_aktif"), "slot_sasaran": opt_s(v, "slot_sasaran"),
        "synthetic": v.get("synthetic").and_then(Value::as_bool),
        "received_at": now_iso(), "received_ms": now_ms(),
    };
    if let Err(e) = state.db.collection::<Document>("ota_events").insert_one(ev, None).await {
        if !e.to_string().contains("E11000") {
            eprintln!("⚠️ [OTA] Gagal simpan event: {}", e);
        }
        return; // duplikat (atau gagal simpan): jangan proses ulang
    }

    let Some(cid) = cid else { return };
    let col = state.db.collection::<Document>("ota_campaigns");
    let filter = doc! {"campaign_id": &cid, "device_id": device};
    let Ok(Some(cur)) = col.find_one(filter.clone(), None).await else { return };

    let mut set = doc! {"updated_at": now_iso(), "updated_ms": now_ms(), "dari_perangkat": true};
    if let Some(x) = opt_s(v, "fw_version_berjalan") { set.insert("fw_version_berjalan", x); }
    if let Some(n) = opt_n(v, "chunk_diterima") { set.insert("chunk_diterima", n); }
    if let Some(n) = opt_n(v, "chunk_total") { set.insert("chunk_total", n); }
    if let Some(b) = v.get("synthetic").and_then(Value::as_bool) { set.insert("synthetic", b); }

    let cur_state = gs(&cur, "state").to_string();
    if cur.get_bool("terminal").unwrap_or(false) {
        // Hasil akhir tidak boleh ditimpa. Contoh: setelah ROLLED_BACK, perangkat mengirim
        // CONFIRMED (rollback_selesai); itu bukan keberhasilan update.
        if cur_state == "ROLLED_BACK" && st == "CONFIRMED" {
            set.insert("rollback_dikonfirmasi", true);
        }
    } else {
        if cur_state != st {
            set.insert("state_since_ms", now_ms());
        }
        set.insert("state", st);
        set.insert("alasan", opt_s(v, "alasan"));
        set.insert("terminal", terminal(st));
    }
    let _ = col.update_one(filter, doc! {"$set": set}, None).await;
}

async fn proses_ack(state: &AppState, topic: &str, payload: &[u8], v: &Value, device: &str) {
    let Some(cid) = opt_s(v, "campaign_id") else {
        return surat_mati(state, topic, payload, "medan_hilang", "campaign_id").await;
    };
    let Some(seq) = opt_n(v, "seq") else {
        return surat_mati(state, topic, payload, "medan_hilang", "seq").await;
    };
    let ok = v.get("diterima").and_then(Value::as_bool).unwrap_or(false)
        && v.get("chunk_hash_cocok").and_then(Value::as_bool).unwrap_or(false);
    let upd = if ok {
        doc! {"$addToSet": {"acked_seq": seq}, "$set": {"updated_ms": now_ms()}}
    } else {
        doc! {"$inc": {"ack_gagal": 1_i64}, "$set": {"updated_ms": now_ms()}}
    };
    let _ = state
        .db
        .collection::<Document>("ota_campaigns")
        .update_one(doc! {"campaign_id": cid, "device_id": device}, upd, None)
        .await;
}

// ------------------------------------------------------ pemantauan
fn kampanye_json(d: &Document) -> Value {
    let now = now_ms();
    let stall = env_i64("OTA_STALL_SECONDS", 120);
    let term = d.get_bool("terminal").unwrap_or(false);
    let acked = d.get_array("acked_seq").map(|a| a.len()).unwrap_or(0);
    let mut v = to_json(d);
    if let Value::Object(m) = &mut v {
        m.remove("acked_seq");
        m.insert("chunk_ack".into(), json!(acked));
        m.insert("lama_di_state_s".into(), json!((now - gi(d, "state_since_ms")) / 1000));
        // Perangkat "mandek": belum selesai, tetapi tidak ada kabar melebihi batas.
        m.insert("mandek".into(), json!(!term && (now - gi(d, "updated_ms")) / 1000 > stall));
    }
    v
}

#[derive(Deserialize)]
struct QKampanye {
    campaign_id: Option<String>,
    limit: Option<i64>,
}

#[get("/ota/campaigns")]
async fn daftar_kampanye(q: web::Query<QKampanye>, state: web::Data<AppState>) -> HttpResponse {
    let mut filter = doc! {};
    if let Some(c) = &q.campaign_id {
        filter.insert("campaign_id", c.as_str());
    }
    // Pengurutan dilakukan di sini (bukan di basis data): Azure Cosmos DB menolak ORDER BY pada kolom tanpa indeks.
    let opts = FindOptions::builder().projection(doc! {"_id": 0}).build();
    match fetch_all(&state.db, "ota_campaigns", filter, opts).await {
        Ok(mut v) => {
            v.sort_by_key(|d| std::cmp::Reverse(gi(d, "created_ms")));
            v.truncate(q.limit.unwrap_or(100).clamp(1, 500) as usize);
            HttpResponse::Ok().json(v.iter().map(kampanye_json).collect::<Vec<_>>())
        }
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

fn csv_cell(d: &Document, k: &str) -> String {
    let s = match d.get(k) {
        Some(Bson::String(s)) => s.clone(),
        Some(Bson::Int64(n)) => n.to_string(),
        Some(Bson::Int32(n)) => n.to_string(),
        Some(Bson::Boolean(b)) => b.to_string(),
        _ => String::new(),
    };
    // Cegah injeksi rumus spreadsheet dari teks yang berasal dari perangkat.
    let aman = if s.starts_with(['=', '+', '-', '@']) { format!("'{}", s) } else { s };
    format!("\"{}\"", aman.replace('"', "\"\""))
}

/// Bukti T-OTS-01/03: riwayat seluruh kampanye (berhasil, gagal, rollback).
#[get("/ota/registri.csv")]
async fn registri_csv(state: web::Data<AppState>) -> HttpResponse {
    let mut rows = match fetch_all(&state.db, "ota_campaigns", doc! {}, FindOptions::default()).await {
        Ok(r) => r,
        Err(e) => return err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    };
    rows.sort_by_key(|d| gi(d, "created_ms"));
    let cols = [
        "campaign_id", "device_id", "fw_version", "fw_version_code", "fw_sha256", "fw_size_byte",
        "state", "alasan", "chunk_diterima", "chunk_total", "rollback_dikonfirmasi", "synthetic",
        "created_at", "updated_at",
    ];
    let mut out = cols.join(",") + "\n";
    for d in &rows {
        out += &cols.iter().map(|c| csv_cell(d, c)).collect::<Vec<_>>().join(",");
        out.push('\n');
    }
    HttpResponse::Ok()
        .content_type("text/csv; charset=utf-8")
        .insert_header(("Content-Disposition", "attachment; filename=\"registri_firmware.csv\""))
        .body(out)
}
