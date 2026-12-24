//! Penerimaan data telemetri (Kelas 5C), mengacu Lampiran A panduan (kontrak v1.0).
//! - Skema dideklarasikan sebagai tabel (satu sumber kebenaran) dan dapat diunduh di /ingest/skema.
//! - Validasi V1-V8; muatan yang ditolak disimpan utuh di koleksi `surat_mati` beserta alasannya.
//! - Duplikat (V7) dibuang oleh indeks unik (device_id, msg_id) di MongoDB, bukan oleh kode.
//! - Penghitung per perangkat per jam: tiba, diterima, ditolak, duplikat, di_luar_rentang.

use crate::AppState;
use actix_web::http::StatusCode;
use actix_web::{get, web, HttpResponse};
use chrono::{DateTime, SecondsFormat, Utc};
use futures_util::TryStreamExt;
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::{FindOptions, IndexOptions, UpdateOptions};
use mongodb::{Database, IndexModel};
use serde::Deserialize;
use serde_json::{json, Map, Value};

const SKEMA_VERSI: &str = "1.0";

// ------------------------------------------------------------ skema
#[derive(Clone, Copy)]
enum T {
    Str,
    Int,
    Num,
    Bool,
    Ts,
    Obj,
    ArrStr,
    ArrNum,
    ArrInt,
    Enum(&'static [&'static str]),
}

/// (nama, tipe, wajib). Medan opsional boleh null atau tidak ada.
type F = (&'static str, T, bool);

const UMUM: &[F] = &[
    ("schema_version", T::Str, true),
    ("device_id", T::Str, true),
    ("msg_id", T::Str, true),
    ("ts", T::Ts, true),
    ("ts_sync", T::Bool, true),
    ("uptime_ms", T::Int, true),
    ("fw_version", T::Str, true),
    ("mode", T::Enum(&["replay", "live"]), true),
    ("synthetic", T::Bool, true),
];
const INFERENCE: &[F] = &[
    ("model_id", T::Str, true),
    ("model_sha256", T::Str, false),
    ("tugas", T::Enum(&["klasifikasi", "regresi"]), true),
    ("label", T::Str, false),
    ("label_idx", T::Int, false),
    ("skor", T::ArrNum, false),
    ("nilai", T::Obj, false),
    ("nilai_satuan", T::Str, false),
    ("latensi_inferensi_us", T::Num, true),
    ("sumber_cuplikan", T::Str, false),
    // Usulan 5C (belum ada di kontrak v1.0): bila 5A mengirimnya, akan disimpan untuk akurasi/matriks konfusi.
    ("label_benar", T::Str, false),
    ("rekaman_id", T::Str, false),
];
const RAW: &[F] = &[
    ("kanal", T::ArrStr, true),
    ("nilai_adc", T::ArrInt, true),
    ("nilai_satuan", T::Str, false),
    ("resistansi_kohm", T::ArrNum, false),
    ("suhu_c", T::Num, false),
    ("kelembapan_rh", T::Num, false),
    ("catatan", T::Str, false),
];
const HEALTH: &[F] = &[
    ("heap_bebas_byte", T::Int, true),
    ("rssi_dbm", T::Int, true),
    ("reconnect_count", T::Int, true),
    ("publish_gagal_count", T::Int, true),
    ("reset_reason", T::Str, true),
    ("slot_aktif", T::Str, true),
];
const ALARM: &[F] = &[
    ("jenis", T::Str, true),
    ("tingkat", T::Enum(&["info", "peringatan", "kritis"]), true),
    ("nilai_pemicu", T::Num, false),
    ("ambang", T::Num, false),
    ("pesan", T::Str, true),
];
const STATE: &[F] = &[
    ("status", T::Enum(&["online", "offline"]), true),
    ("alasan", T::Str, true),
    ("slot_aktif", T::Str, false),
];

/// topik (kategori/subtopik) -> (koleksi, medan tambahan)
fn peta(kat: &str) -> Option<(&'static str, &'static [F])> {
    match kat {
        "telemetry/inference" => Some(("telemetry_inference", INFERENCE)),
        "telemetry/raw" => Some(("telemetry_raw", RAW)),
        "telemetry/health" => Some(("telemetry_health", HEALTH)),
        "event/alarm" => Some(("event_alarm", ALARM)),
        "state/online" => Some(("state_events", STATE)),
        _ => None,
    }
}
const KOLEKSI: [&str; 5] = [
    "telemetry_inference", "telemetry_raw", "telemetry_health", "event_alarm", "state_events",
];

// Rentang (V8). Belum dibekukan di kontrak ([ISI]); nilai di luar rentang tetap disimpan dan ditandai.
const RENTANG: &[(&str, f64, f64)] = &[
    ("uptime_ms", 0.0, 1e13),
    ("latensi_inferensi_us", 0.0, 60_000_000.0),
    ("rssi_dbm", -127.0, 0.0),
    ("heap_bebas_byte", 0.0, 1e9),
    ("skor[]", 0.0, 1.0),
];

fn cocok(v: &Value, t: T) -> bool {
    match t {
        T::Str => v.is_string(),
        T::Int => v.is_i64() || v.is_u64(),
        T::Num => v.is_number(),
        T::Bool => v.is_boolean(),
        T::Ts => v
            .as_str()
            .map(|s| DateTime::parse_from_rfc3339(s).is_ok())
            .unwrap_or(false),
        T::Obj => v.is_object(),
        T::ArrStr => v.as_array().map(|a| a.iter().all(Value::is_string)).unwrap_or(false),
        T::ArrNum => v.as_array().map(|a| a.iter().all(Value::is_number)).unwrap_or(false),
        T::ArrInt => v
            .as_array()
            .map(|a| a.iter().all(|x| x.is_i64() || x.is_u64()))
            .unwrap_or(false),
        T::Enum(ops) => v.as_str().map(|s| ops.contains(&s)).unwrap_or(false),
    }
}

fn nama_tipe(t: T) -> Value {
    match t {
        T::Str => json!({"type": "string"}),
        T::Int => json!({"type": "integer"}),
        T::Num => json!({"type": "number"}),
        T::Bool => json!({"type": "boolean"}),
        T::Ts => json!({"type": "string", "format": "date-time"}),
        T::Obj => json!({"type": "object"}),
        T::ArrStr => json!({"type": "array", "items": {"type": "string"}}),
        T::ArrNum => json!({"type": "array", "items": {"type": "number"}}),
        T::ArrInt => json!({"type": "array", "items": {"type": "integer"}}),
        T::Enum(ops) => json!({"type": "string", "enum": ops}),
    }
}

fn json_schema(kat: &str, extra: &[F]) -> Value {
    let mut props = Map::new();
    let mut wajib: Vec<&str> = Vec::new();
    for (n, t, w) in UMUM.iter().chain(extra.iter()) {
        let mut p = nama_tipe(*t);
        if !*w {
            p["type"] = json!([p["type"].clone(), "null"]);
        } else {
            wajib.push(n);
        }
        props.insert(n.to_string(), p);
    }
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": format!("iot5 {} v{}", kat, SKEMA_VERSI),
        "type": "object", "required": wajib, "properties": props, "additionalProperties": true,
    })
}

#[get("/ingest/skema")]
async fn skema() -> HttpResponse {
    let mut m = Map::new();
    for kat in ["telemetry/inference", "telemetry/raw", "telemetry/health", "event/alarm", "state/online"] {
        let (_, extra) = peta(kat).unwrap();
        m.insert(kat.into(), json_schema(kat, extra));
    }
    HttpResponse::Ok().json(json!({"schema_version": SKEMA_VERSI, "topik": m,
        "catatan": "Tabel di src/ingest.rs adalah sumber kebenaran; berkas ini diturunkan darinya."}))
}

// -------------------------------------------------------- util umum
fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
}
fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}
fn jam_kunci() -> String {
    Utc::now().format("%Y-%m-%dT%H").to_string()
}
fn max_bytes() -> usize {
    std::env::var("INGEST_MAX_BYTES").ok().and_then(|v| v.parse().ok()).unwrap_or(4096)
}
fn id_ok(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 40
        && s.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

pub async fn ensure_indexes(db: &Database) {
    // Batasan keunikan di basis data (T-DB-01 / V7), satu per koleksi telemetri.
    for k in KOLEKSI {
        let unik = IndexModel::builder()
            .keys(doc! {"device_id": 1, "msg_id": 1})
            .options(IndexOptions::builder().unique(true).build())
            .build();
        let waktu = IndexModel::builder()
            .keys(doc! {"device_id": 1, "waktu_efektif_ms": 1})
            .build();
        let filt = IndexModel::builder().keys(doc! {"mode": 1, "synthetic": 1, "waktu_efektif_ms": 1}).build();
        for m in [unik, waktu, filt] {
            if let Err(e) = db.collection::<Document>(k).create_index(m, None).await {
                eprintln!("⚠️ [INGEST] Indeks {} gagal: {}", k, e);
            }
        }
    }
    let dt = IndexModel::builder()
        .keys(doc! {"device_id": 1})
        .options(IndexOptions::builder().unique(true).build())
        .build();
    let _ = db.collection::<Document>("device_terakhir").create_index(dt, None).await;
    let pk = IndexModel::builder()
        .keys(doc! {"device_id": 1, "jam": 1})
        .options(IndexOptions::builder().unique(true).build())
        .build();
    let _ = db.collection::<Document>("penghitung").create_index(pk, None).await;
    let sm = IndexModel::builder().keys(doc! {"received_ms": -1}).build();
    let _ = db.collection::<Document>("surat_mati").create_index(sm, None).await;
}

async fn tambah(state: &AppState, device: &str, medan: &[(&str, i64)]) {
    let mut inc = Document::new();
    for (k, v) in medan {
        inc.insert(*k, *v);
    }
    let opt = UpdateOptions::builder().upsert(true).build();
    let _ = state
        .db
        .collection::<Document>("penghitung")
        .update_one(
            doc! {"device_id": device, "jam": jam_kunci()},
            doc! {"$inc": inc, "$setOnInsert": {"dibuat": now_iso()}},
            opt,
        )
        .await;
}

/// Simpan muatan yang ditolak utuh beserta alasan (surat mati) dan naikkan penghitung.
pub async fn surat_mati(state: &AppState, topic: &str, payload: &[u8], alasan: &str, detail: &str) {
    eprintln!("📭 [INGEST] Ditolak ({}) {} : {}", alasan, topic, detail);
    let d = doc! {
        "topic": topic,
        "payload": String::from_utf8_lossy(payload).chars().take(65536).collect::<String>(),
        "payload_bytes": payload.len() as i64,
        "alasan": alasan, "detail": detail,
        "schema_version_diharapkan": SKEMA_VERSI,
        "received_at": now_iso(), "received_ms": now_ms(),
    };
    let _ = state.db.collection::<Document>("surat_mati").insert_one(d, None).await;
    let device = topic.split('/').nth(2).filter(|d| id_ok(d)).unwrap_or("_tidak_dikenal");
    let kolom = format!("tolak_{}", alasan);
    tambah(state, device, &[("tiba", 1), ("ditolak", 1), (kolom.as_str(), 1)]).await;
}

// ---------------------------------------------------------- proses
/// Dipanggil subscriber MQTT untuk topik iot5/{tenant}/{device_id}/{telemetry|event|state}/...
pub async fn handle_mqtt(state: &AppState, topic: &str, payload: &[u8]) {
    let parts: Vec<&str> = topic.split('/').collect();
    if parts.len() != 5 || parts[0] != "iot5" {
        return surat_mati(state, topic, payload, "topik_tidak_dikenal", "pola iot5/{tenant}/{device_id}/{kategori}/{sub}").await;
    }
    let (tenant, device) = (parts[1], parts[2]);
    let kat = format!("{}/{}", parts[3], parts[4]);
    let Some((koleksi, extra)) = peta(&kat) else {
        return surat_mati(state, topic, payload, "topik_tidak_dikenal", &kat).await;
    };
    if !id_ok(tenant) || !id_ok(device) {
        return surat_mati(state, topic, payload, "topik_tidak_dikenal", "tenant/device_id tidak sesuai pola").await;
    }

    let obj = match validasi(&kat, device, extra, payload) {
        Ok(o) => o,
        Err((alasan, detail)) => return surat_mati(state, topic, payload, alasan, &detail).await,
    };

    // Rakit dokumen: hanya medan deklaratif yang disimpan (medan lain hanya dicatat namanya).
    let mut d = Document::new();
    let mut dikenal: Vec<&str> = Vec::new();
    for (nama, _, _) in UMUM.iter().chain(extra.iter()) {
        dikenal.push(nama);
        if let Some(x) = obj.get(*nama) {
            if let Ok(b) = mongodb::bson::to_bson(x) {
                d.insert(*nama, b);
            }
        }
    }
    let tak_dikenal: Vec<String> = obj.keys().filter(|k| !dikenal.contains(&k.as_str())).take(20).cloned().collect();

    // V8
    let mut luar: Vec<String> = Vec::new();
    for (nama, lo, hi) in RENTANG {
        if let Some(base) = nama.strip_suffix("[]") {
            if let Some(a) = obj.get(base).and_then(Value::as_array) {
                if a.iter().filter_map(Value::as_f64).any(|x| x < *lo || x > *hi) {
                    luar.push(base.to_string());
                }
            }
        } else if let Some(x) = obj.get(*nama).and_then(Value::as_f64) {
            if x < *lo || x > *hi {
                luar.push(nama.to_string());
            }
        }
    }

    // Pemeriksaan semantik label (opsional, lewat INGEST_LABELS): ditandai, tidak ditolak.
    if kat == "telemetry/inference" {
        luar.extend(cek_label(&obj, &labels_sah()));
    }

    // Waktu efektif: bila ts_sync=false, pakai waktu terima (wajib, A.3).
    let terima_ms = now_ms();
    let ts_ms = obj
        .get("ts")
        .and_then(Value::as_str)
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|t| t.timestamp_millis())
        .unwrap_or(terima_ms);
    let sinkron = obj.get("ts_sync").and_then(Value::as_bool).unwrap_or(false);
    let efektif_ms = if sinkron { ts_ms } else { terima_ms };
    let menyimpang = sinkron && (ts_ms - terima_ms).abs() > 24 * 3600 * 1000;

    if kat == "event/alarm" {
        // Teks dari perangkat dibersihkan sebelum disimpan; tampilan tetap wajib meng-escape.
        let bersih: String = obj["pesan"].as_str().unwrap_or("").chars().filter(|c| !c.is_control()).take(200).collect();
        d.insert("pesan", bersih);
    }
    d.insert("tenant", tenant);
    d.insert("kategori", kat.as_str());
    d.insert("received_at", now_iso());
    d.insert("received_ms", terima_ms);
    d.insert("waktu_efektif_ms", efektif_ms);
    d.insert("waktu_efektif", chrono::DateTime::from_timestamp_millis(efektif_ms).map(|t| t.to_rfc3339_opts(SecondsFormat::Millis, true)).unwrap_or_default());
    d.insert("di_luar_rentang", !luar.is_empty());
    d.insert("di_luar_rentang_medan", luar.clone());
    d.insert("ts_menyimpang", menyimpang);
    d.insert("medan_tak_dikenal", tak_dikenal);

    let msg_id = obj["msg_id"].as_str().unwrap_or("").to_string();
    let col = state.db.collection::<Document>(koleksi);
    match col.insert_one(d.clone(), None).await {
        Ok(_) => {
            let mut c = vec![("tiba", 1), ("diterima", 1)];
            if !luar.is_empty() {
                c.push(("di_luar_rentang", 1));
            }
            tambah(state, device, &c).await;
            // Keadaan terakhir per perangkat (dasbor D1/D2): satu dokumen kecil per perangkat.
            let mut set = doc! {
                "device_id": device, "tenant": tenant, "last_ms": terima_ms, "last_at": now_iso(),
                "fw_version": obj.get("fw_version").and_then(Value::as_str).unwrap_or(""),
                "mode": obj.get("mode").and_then(Value::as_str).unwrap_or(""),
                "synthetic": obj.get("synthetic").and_then(Value::as_bool).unwrap_or(false),
                "kategori_terakhir": kat.as_str(),
            };
            if kat == "telemetry/inference" {
                set.insert("inferensi_ms", terima_ms);
            }
            if kat == "state/online" {
                set.insert("state_status", obj.get("status").and_then(Value::as_str).unwrap_or(""));
                set.insert("state_alasan", obj.get("alasan").and_then(Value::as_str).unwrap_or(""));
                set.insert("state_ms", terima_ms);
            }
            if kat == "telemetry/health" || kat == "state/online" {
                if let Some(sl) = obj.get("slot_aktif").and_then(Value::as_str) {
                    set.insert("slot_aktif", sl);
                }
            }
            if kat == "telemetry/health" {
                if let Some(x) = obj.get("rssi_dbm").and_then(Value::as_i64) { set.insert("rssi_dbm", x); }
                if let Some(x) = obj.get("heap_bebas_byte").and_then(Value::as_i64) { set.insert("heap_bebas_byte", x); }
            }
            let _ = state
                .db
                .collection::<Document>("device_terakhir")
                .update_one(
                    doc! {"device_id": device},
                    doc! {"$set": set},
                    UpdateOptions::builder().upsert(true).build(),
                )
                .await;
        }
        Err(e) if e.to_string().contains("E11000") => {
            // V7: duplikat dibuang oleh indeks unik; dihitung sebagai duplikat, bukan penolakan.
            tambah(state, device, &[("tiba", 1), ("duplikat", 1)]).await;
            println!("♻️ [INGEST] Duplikat {} {}", device, msg_id);
        }
        Err(e) => {
            eprintln!("❌ [INGEST] Gagal simpan: {}", e);
            surat_mati(state, topic, payload, "gagal_simpan", &e.to_string()).await;
        }
    }
}

/// Validasi murni (tanpa basis data) atas satu muatan: V6, V1, V2, V3, V4, V5 + aturan lintas medan.
fn validasi(
    kat: &str,
    device: &str,
    extra: &[F],
    payload: &[u8],
) -> Result<Map<String, Value>, (&'static str, String)> {
    // V6: ukuran dicek sebelum parsing, tanpa diproses sebagian.
    if payload.len() > max_bytes() {
        return Err(("terlalu_besar", format!("{} byte", payload.len())));
    }
    // V1
    let v: Value = serde_json::from_slice(payload).map_err(|e| ("json_tidak_sah", e.to_string()))?;
    let Value::Object(obj) = v else {
        return Err(("tipe_salah", "muatan harus berupa objek JSON".into()));
    };
    // schema_version lebih dulu: V3 bila hilang, V2 bila tidak dikenal
    match obj.get("schema_version") {
        None | Some(Value::Null) => return Err(("medan_hilang", "schema_version".into())),
        Some(Value::String(s)) if s == SKEMA_VERSI => {}
        Some(Value::String(s)) => return Err(("versi_tidak_dikenal", s.clone())),
        Some(_) => return Err(("tipe_salah", "schema_version".into())),
    }
    // V3 + V4 atas semua medan yang dideklarasikan
    for (nama, tipe, wajib) in UMUM.iter().chain(extra.iter()) {
        match obj.get(*nama) {
            None | Some(Value::Null) => {
                if *wajib {
                    return Err(("medan_hilang", nama.to_string()));
                }
            }
            Some(x) => {
                if !cocok(x, *tipe) {
                    return Err(("tipe_salah", nama.to_string()));
                }
            }
        }
    }
    // V5
    if obj.get("device_id").and_then(Value::as_str) != Some(device) {
        return Err(("id_tidak_cocok", device.to_string()));
    }
    aturan_khusus(kat, &obj)?;
    Ok(obj)
}

/// Daftar label sah dari INGEST_LABELS (mis. "alkohol,kopi,udara"); kosong = pemeriksaan label nonaktif.
fn labels_sah() -> Vec<String> {
    std::env::var("INGEST_LABELS")
        .unwrap_or_default()
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// Kesesuaian label dengan daftar sah (urutan daftar = urutan skor). Mengembalikan nama pelanggaran.
fn cek_label(o: &Map<String, Value>, labels: &[String]) -> Vec<String> {
    let mut v: Vec<String> = Vec::new();
    if labels.is_empty() || o.get("tugas").and_then(Value::as_str) != Some("klasifikasi") {
        return v;
    }
    let label = o.get("label").and_then(Value::as_str);
    if !label.map(|l| labels.iter().any(|x| x == l)).unwrap_or(false) {
        v.push("label_tak_dikenal".into());
    }
    if let (Some(l), Some(i)) = (label, o.get("label_idx").and_then(Value::as_i64)) {
        let cocok = usize::try_from(i).ok().and_then(|i| labels.get(i)).map(|x| x.as_str()) == Some(l);
        if !cocok {
            v.push("label_idx_tidak_cocok".into());
        }
    }
    if o.get("skor").and_then(Value::as_array).map(|a| a.len()) != Some(labels.len()) {
        v.push("skor_panjang".into());
    }
    if let Some(b) = o.get("label_benar").and_then(Value::as_str) {
        if !labels.iter().any(|x| x == b) {
            v.push("label_benar_tak_dikenal".into());
        }
    }
    v
}

/// Aturan lintas medan yang tidak bisa dinyatakan per medan.
fn aturan_khusus(kat: &str, o: &Map<String, Value>) -> Result<(), (&'static str, String)> {
    let ada = |k: &str| o.get(k).map(|v| !v.is_null()).unwrap_or(false);
    match kat {
        "telemetry/inference" => {
            let tugas = o.get("tugas").and_then(Value::as_str).unwrap_or("");
            let perlu: &[&str] = if tugas == "klasifikasi" { &["label", "label_idx", "skor"] } else { &["nilai"] };
            for k in perlu {
                if !ada(k) {
                    return Err(("medan_hilang", k.to_string()));
                }
            }
        }
        "telemetry/raw" => {
            let n = |k: &str| o.get(k).and_then(Value::as_array).map(|a| a.len()).unwrap_or(0);
            if n("kanal") != n("nilai_adc") {
                return Err(("tipe_salah", "panjang kanal dan nilai_adc harus sama".into()));
            }
        }
        _ => {}
    }
    Ok(())
}

// ------------------------------------------------------ pembacaan
async fn semua(db: &Database, c: &str, f: Document, o: FindOptions) -> Result<Vec<Document>, String> {
    let cur = db.collection::<Document>(c).find(f, o).await.map_err(|e| e.to_string())?;
    cur.try_collect().await.map_err(|e| e.to_string())
}
fn j(d: &Document) -> Value {
    serde_json::to_value(d).unwrap_or(Value::Null)
}
fn gi(d: &Document, k: &str) -> i64 {
    match d.get(k) {
        Some(Bson::Int64(v)) => *v,
        Some(Bson::Int32(v)) => *v as i64,
        _ => 0,
    }
}
fn err500(e: String) -> HttpResponse {
    HttpResponse::build(StatusCode::INTERNAL_SERVER_ERROR).json(json!({"error": e}))
}

#[derive(Deserialize)]
struct QDevice {
    device_id: Option<String>,
}

/// Penghitung total dan per jam. Opsional ?device_id= untuk satu perangkat (memisahkan dari lalu lintas lain di broker bersama).
#[get("/ingest/penghitung")]
async fn penghitung(q: web::Query<QDevice>, state: web::Data<AppState>) -> HttpResponse {
    let mut f = doc! {};
    if let Some(d) = &q.device_id {
        if !id_ok(d) {
            return HttpResponse::BadRequest().json(json!({"error": "device_id: huruf kecil, angka, tanda hubung"}));
        }
        f.insert("device_id", d.as_str());
    }
    let o = FindOptions::builder().projection(doc! {"_id": 0}).build();
    match semua(&state.db, "penghitung", f, o).await {
        Ok(mut rows) => {
            rows.sort_by(|a, b| a.get_str("jam").unwrap_or("").cmp(b.get_str("jam").unwrap_or("")));
            let mut tot = Map::new();
            for k in ["tiba", "diterima", "ditolak", "duplikat", "di_luar_rentang"] {
                tot.insert(k.into(), json!(rows.iter().map(|r| gi(r, k)).sum::<i64>()));
            }
            HttpResponse::Ok().json(json!({"total": tot, "per_jam": rows.iter().map(j).collect::<Vec<_>>()}))
        }
        Err(e) => err500(e),
    }
}

fn csv(s: &str) -> String {
    let a = if s.starts_with(['=', '+', '-', '@']) { format!("'{}", s) } else { s.to_string() };
    format!("\"{}\"", a.replace('"', "\"\""))
}

/// Bukti T-MQTT-01: hasil/penghitung_penerimaan.csv
#[get("/ingest/penghitung.csv")]
async fn penghitung_csv(state: web::Data<AppState>) -> HttpResponse {
    match semua(&state.db, "penghitung", doc! {}, FindOptions::default()).await {
        Ok(mut rows) => {
            rows.sort_by(|a, b| {
                (a.get_str("jam").unwrap_or(""), a.get_str("device_id").unwrap_or(""))
                    .cmp(&(b.get_str("jam").unwrap_or(""), b.get_str("device_id").unwrap_or("")))
            });
            let mut out = String::from("jam,device_id,tiba,diterima,ditolak,duplikat,di_luar_rentang\n");
            for r in &rows {
                out += &format!(
                    "{},{},{},{},{},{},{}\n",
                    csv(r.get_str("jam").unwrap_or("")), csv(r.get_str("device_id").unwrap_or("")),
                    gi(r, "tiba"), gi(r, "diterima"), gi(r, "ditolak"), gi(r, "duplikat"), gi(r, "di_luar_rentang")
                );
            }
            HttpResponse::Ok().content_type("text/csv; charset=utf-8")
                .insert_header(("Content-Disposition", "attachment; filename=\"penghitung_penerimaan.csv\""))
                .body(out)
        }
        Err(e) => err500(e),
    }
}

#[derive(Deserialize)]
struct QSurat {
    limit: Option<i64>,
    device_id: Option<String>,
}

#[get("/ingest/surat-mati")]
async fn surat_mati_list(q: web::Query<QSurat>, state: web::Data<AppState>) -> HttpResponse {
    let mut f = doc! {};
    if let Some(d) = &q.device_id {
        if !id_ok(d) {
            return HttpResponse::BadRequest().json(json!({"error": "device_id: huruf kecil, angka, tanda hubung"}));
        }
        // id_ok hanya mengizinkan huruf kecil, angka, tanda hubung, jadi aman dipakai di regex.
        f.insert("topic", doc! {"$regex": format!("^iot5/[^/]+/{}/", d)});
    }
    let o = FindOptions::builder().sort(doc! {"received_ms": -1}).limit(q.limit.unwrap_or(50).clamp(1, 500))
        .projection(doc! {"_id": 0}).build();
    match semua(&state.db, "surat_mati", f, o).await {
        Ok(rows) => HttpResponse::Ok().json(rows.iter().map(j).collect::<Vec<_>>()),
        Err(e) => err500(e),
    }
}

/// Bukti T-ING-01..05: hasil/surat_mati_contoh.csv
#[get("/ingest/surat_mati.csv")]
async fn surat_mati_csv(state: web::Data<AppState>) -> HttpResponse {
    match semua(&state.db, "surat_mati", doc! {}, FindOptions::default()).await {
        Ok(mut rows) => {
            rows.sort_by_key(|d| gi(d, "received_ms"));
            let mut out = String::from("received_at,topic,alasan,detail,schema_version_diharapkan,payload\n");
            for r in &rows {
                out += &["received_at", "topic", "alasan", "detail", "schema_version_diharapkan", "payload"]
                    .iter().map(|k| csv(r.get_str(k).unwrap_or(""))).collect::<Vec<_>>().join(",");
                out.push('\n');
            }
            HttpResponse::Ok().content_type("text/csv; charset=utf-8")
                .insert_header(("Content-Disposition", "attachment; filename=\"surat_mati_contoh.csv\""))
                .body(out)
        }
        Err(e) => err500(e),
    }
}

#[derive(Deserialize)]
struct QTele {
    device_id: Option<String>,
    mode: Option<String>,
    synthetic: Option<bool>,
    limit: Option<i64>,
    /// Batas waktu efektif (ms sejak epoch), inklusif.
    dari_ms: Option<i64>,
    sampai_ms: Option<i64>,
}

/// Pembacaan telemetri terfilter (T-DB-02): ?device_id=&mode=&synthetic=&limit=
#[get("/telemetry/{jenis}")]
async fn telemetri(path: web::Path<String>, q: web::Query<QTele>, state: web::Data<AppState>) -> HttpResponse {
    let koleksi = match path.as_str() {
        "inference" => "telemetry_inference", "raw" => "telemetry_raw", "health" => "telemetry_health",
        "alarm" => "event_alarm", "state" => "state_events",
        _ => return HttpResponse::NotFound().json(json!({"error": "jenis: inference|raw|health|alarm|state"})),
    };
    let mut f = doc! {};
    if let Some(d) = &q.device_id { f.insert("device_id", d.as_str()); }
    if let Some(m) = &q.mode { f.insert("mode", m.as_str()); }
    if let Some(s) = q.synthetic { f.insert("synthetic", s); }
    if q.dari_ms.is_some() || q.sampai_ms.is_some() {
        let mut r = Document::new();
        if let Some(a) = q.dari_ms { r.insert("$gte", a); }
        if let Some(b) = q.sampai_ms { r.insert("$lte", b); }
        f.insert("waktu_efektif_ms", r);
    }
    let o = FindOptions::builder().sort(doc! {"waktu_efektif_ms": -1}).limit(q.limit.unwrap_or(100).clamp(1, 1000))
        .projection(doc! {"_id": 0}).build();
    match semua(&state.db, koleksi, f, o).await {
        Ok(rows) => HttpResponse::Ok().json(rows.iter().map(j).collect::<Vec<_>>()),
        Err(e) => err500(e),
    }
}

fn env_i64(k: &str, d: i64) -> i64 {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

/// Konfigurasi publik yang dibutuhkan dasbor (tidak memuat rahasia).
#[get("/ingest/konfigurasi")]
async fn konfigurasi(state: web::Data<AppState>) -> HttpResponse {
    HttpResponse::Ok().json(json!({
        "tenant": state.tenant,
        "labels": labels_sah(),
        "device_lost_seconds": env_i64("DEVICE_LOST_SECONDS", 90),
        "alarm_aktif_menit": env_i64("ALARM_AKTIF_MENIT", 10),
    }))
}

/// D1/D2: status tiap perangkat (daring / luring_terberitahu / hilang_kontak) dan versi firmware dari telemetri.
#[get("/devices")]
async fn perangkat(state: web::Data<AppState>) -> HttpResponse {
    let hilang = env_i64("DEVICE_LOST_SECONDS", 90);
    let now = now_ms();
    let rows = match semua(&state.db, "device_terakhir", doc! {}, FindOptions::builder().projection(doc! {"_id": 0}).build()).await {
        Ok(r) => r,
        Err(e) => return err500(e),
    };
    let cnt = match semua(&state.db, "penghitung", doc! {}, FindOptions::default()).await {
        Ok(r) => r,
        Err(e) => return err500(e),
    };
    let mut out: Vec<Value> = Vec::new();
    for d in &rows {
        let id = d.get_str("device_id").unwrap_or("");
        let seen = (now - gi(d, "last_ms")) / 1000;
        let sstat = d.get_str("state_status").unwrap_or("");
        let alasan = d.get_str("state_alasan").unwrap_or("");
        // Telemetri lebih baru dari pesan state offline = perangkat sudah kembali.
        let offline = sstat == "offline" && gi(d, "last_ms") <= gi(d, "state_ms") + 2000;
        let (status, ket) = if offline && alasan == "shutdown" {
            ("luring_terberitahu", "perangkat memberi tahu akan mati".to_string())
        } else if offline {
            ("hilang_kontak", format!("state offline ({})", alasan))
        } else if seen > hilang {
            ("hilang_kontak", format!("tidak ada pesan lebih dari {} detik", hilang))
        } else {
            ("daring", String::new())
        };
        let (mut dit, mut tol, mut dup) = (0, 0, 0);
        for c in cnt.iter().filter(|c| c.get_str("device_id").unwrap_or("") == id) {
            dit += gi(c, "diterima");
            tol += gi(c, "ditolak");
            dup += gi(c, "duplikat");
        }
        let mut v = j(d);
        if let Value::Object(m) = &mut v {
            m.insert("status".into(), json!(status));
            m.insert("keterangan".into(), json!(ket));
            m.insert("detik_sejak_terlihat".into(), json!(seen));
            m.insert("diterima".into(), json!(dit));
            m.insert("ditolak".into(), json!(tol));
            m.insert("duplikat".into(), json!(dup));
        }
        out.push(v);
    }
    out.sort_by(|a, b| a["device_id"].as_str().cmp(&b["device_id"].as_str()));
    HttpResponse::Ok().json(out)
}

pub fn configure(cfg: &mut web::ServiceConfig) {
    cfg.service(konfigurasi)
        .service(perangkat)
        .service(skema)
        .service(penghitung)
        .service(penghitung_csv)
        .service(surat_mati_list)
        .service(surat_mati_csv)
        .service(telemetri);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inf() -> Value {
        json!({
            "schema_version": "1.0", "device_id": "g01-b01", "msg_id": "g01-b01-000000001",
            "ts": "2027-01-15T08:30:00Z", "ts_sync": true, "uptime_ms": 10, "fw_version": "0.0.1",
            "mode": "replay", "synthetic": false, "model_id": "P2-v1", "tugas": "klasifikasi",
            "label": "etanol", "label_idx": 0, "skor": [0.9, 0.1], "latensi_inferensi_us": 37,
            "sumber_cuplikan": "D2:batch08:baris00000"
        })
    }
    fn cek(v: &Value) -> Result<(), (&'static str, String)> {
        let (_, extra) = peta("telemetry/inference").unwrap();
        validasi("telemetry/inference", "g01-b01", extra, v.to_string().as_bytes()).map(|_| ())
    }

    #[test]
    fn muatan_sah_lolos() {
        assert!(cek(&inf()).is_ok());
    }
    #[test]
    fn t_ing_01_bukan_json() {
        let (_, extra) = peta("telemetry/inference").unwrap();
        let e = validasi("telemetry/inference", "g01-b01", extra, b"{bukan json").unwrap_err();
        assert_eq!(e.0, "json_tidak_sah");
    }
    #[test]
    fn t_ing_02_versi_tidak_dikenal() {
        let mut v = inf();
        v["schema_version"] = json!("9.9");
        assert_eq!(cek(&v).unwrap_err().0, "versi_tidak_dikenal");
    }
    #[test]
    fn t_ing_03_medan_hilang_beserta_nama() {
        let mut v = inf();
        v.as_object_mut().unwrap().remove("latensi_inferensi_us");
        assert_eq!(cek(&v).unwrap_err(), ("medan_hilang", "latensi_inferensi_us".to_string()));
    }
    #[test]
    fn t_ing_04_device_id_beda_dari_topik() {
        let mut v = inf();
        v["device_id"] = json!("g99-b99");
        assert_eq!(cek(&v).unwrap_err().0, "id_tidak_cocok");
    }
    #[test]
    fn t_ing_05_terlalu_besar() {
        let mut v = inf();
        v["catatan"] = json!("x".repeat(5000));
        assert_eq!(cek(&v).unwrap_err().0, "terlalu_besar");
    }
    #[test]
    fn tipe_salah_dan_aturan_klasifikasi() {
        let mut v = inf();
        v["ts_sync"] = json!("ya");
        assert_eq!(cek(&v).unwrap_err(), ("tipe_salah", "ts_sync".to_string()));
        let mut w = inf();
        w["skor"] = Value::Null;
        assert_eq!(cek(&w).unwrap_err(), ("medan_hilang", "skor".to_string()));
        let mut m = inf();
        m["mode"] = json!("balapan");
        assert_eq!(cek(&m).unwrap_err().0, "tipe_salah");
    }
    #[test]
    fn raw_panjang_kanal_harus_sama() {
        let (_, extra) = peta("telemetry/raw").unwrap();
        let mut v = inf();
        let o = v.as_object_mut().unwrap();
        for k in ["model_id", "tugas", "label", "label_idx", "skor", "latensi_inferensi_us", "sumber_cuplikan"] {
            o.remove(k);
        }
        o.insert("kanal".into(), json!(["s00", "s01"]));
        o.insert("nilai_adc".into(), json!([1]));
        let e = validasi("telemetry/raw", "g01-b01", extra, v.to_string().as_bytes()).unwrap_err();
        assert_eq!(e.0, "tipe_salah");
    }

    #[test]
    fn cek_label_sesuai_dan_pelanggaran() {
        let labels: Vec<String> = ["alkohol", "kopi", "udara"].iter().map(|s| s.to_string()).collect();
        let mut v = inf();
        v["label"] = json!("kopi");
        v["label_idx"] = json!(1);
        v["skor"] = json!([0.1, 0.8, 0.1]);
        v["label_benar"] = json!("kopi");
        let o = v.as_object().unwrap().clone();
        assert!(cek_label(&o, &labels).is_empty());
        assert!(cek_label(&o, &[]).is_empty()); // nonaktif bila daftar kosong

        let mut b = o.clone();
        b.insert("label".into(), json!("teh"));
        assert!(cek_label(&b, &labels).contains(&"label_tak_dikenal".to_string()));
        let mut c = o.clone();
        c.insert("label_idx".into(), json!(2));
        assert_eq!(cek_label(&c, &labels), vec!["label_idx_tidak_cocok".to_string()]);
        let mut d = o.clone();
        d.insert("skor".into(), json!([0.5, 0.5]));
        assert_eq!(cek_label(&d, &labels), vec!["skor_panjang".to_string()]);
        let mut e = o.clone();
        e.insert("label_benar".into(), json!("HIGH"));
        assert_eq!(cek_label(&e, &labels), vec!["label_benar_tak_dikenal".to_string()]);
    }
}
