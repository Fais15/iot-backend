# Uji menyeluruh (opsional, butuh Python + paho-mqtt==1.6.1 + requests, broker lokal, dan server dengan env:
# MQTT_TENANT=kelas-c OTA_ADMIN_TOKEN=token-uji-123456 INGEST_LABELS=alkohol,kopi,udara OTA_OFFER_WAIT_S=4 OTA_STALL_SECONDS=3 OTA_CHUNK_INTERVAL_MS=5 DEVICE_LOST_SECONDS=8)
# Hasil terakhir di lingkungan pengembang: 51/51 lulus (MongoDB lokal + Mosquitto).
import base64, hashlib, json, os, sys, threading, time, uuid
from datetime import datetime, timezone
import paho.mqtt.client as mqtt
import requests

API, T, TOKEN = "http://127.0.0.1:8080", "kelas-c", "token-uji-123456"
H = {"x-admin-token": TOKEN}
hasil = []


def chk(nama, ok, detail=""):
    hasil.append(bool(ok))
    print(("PASS " if ok else "FAIL ") + nama + (f"  [{detail}]" if detail and not ok else ""), flush=True)


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


pub = mqtt.Client("e2e-pub")
pub.connect("127.0.0.1", 1883)
pub.loop_start()


def send(topic, payload):
    if not isinstance(payload, (str, bytes)):
        payload = json.dumps(payload)
    pub.publish(topic, payload, qos=1).wait_for_publish()


# ------------------------------------------------------------ penerimaan
dev = "uji-e2e"
tinf = f"iot5/{T}/{dev}/telemetry/inference"


def umum(n, **kw):
    m = {"schema_version": "1.0", "device_id": dev, "msg_id": f"{dev}-{n}", "ts": now(), "ts_sync": True,
         "uptime_ms": 1000, "fw_version": "0.0.1", "mode": "replay", "synthetic": True}
    m.update(kw)
    return m


def inf(n, **kw):
    return umum(n, model_id="ei-1143861-v1", tugas="klasifikasi", label="kopi", label_idx=1,
                skor=[0.1, 0.8, 0.1], latensi_inferensi_us=120, label_benar="kopi", rekaman_id="r1", **kw)


send(tinf, inf(1))
send(tinf, inf(1))  # duplikat
send(tinf, "{rusak")
send(tinf, inf(3, schema_version="9.9")) if False else None
m = inf(3); m["schema_version"] = "9.9"; send(tinf, m)
m = inf(4); del m["latensi_inferensi_us"]; send(tinf, m)
m = inf(5); m["device_id"] = "g99-b99"; send(tinf, m)
m = inf(6); m["catatan"] = "x" * 5000; send(tinf, m)
m = inf(7); m["label"] = "teh"; send(tinf, m)                      # tersimpan, ditandai
m = inf(8); m["ts"] = "2020-01-01T00:00:00Z"; m["ts_sync"] = False; send(tinf, m)   # waktu efektif = waktu terima
m = inf(9); m["ts"] = "2020-01-01T00:00:00Z"; send(tinf, m)       # ts_sync benar tapi menyimpang
send(f"iot5/{T}/{dev}/telemetry/raw", umum(10, kanal=[f"s{i:02d}" for i in range(10)], nilai_adc=list(range(10))))
send(f"iot5/{T}/{dev}/state/online", umum(11, status="online", alasan="boot"))
send("iot5/kelas-x/asing/telemetry/inference", {**inf(1), "device_id": "asing"})   # tenant lain: harus diabaikan
time.sleep(3)

p = requests.get(API + "/ingest/penghitung", params={"device_id": dev}).json()["total"]
chk("penghitung: tiba 12 / diterima 6 / duplikat 1 / ditolak 5 / di_luar_rentang 1",
    (p["tiba"], p["diterima"], p["duplikat"], p["ditolak"], p["di_luar_rentang"]) == (12, 6, 1, 5, 1), p)
asing = requests.get(API + "/ingest/penghitung", params={"device_id": "asing"}).json()["total"]
chk("filter tenant: pesan tenant lain tidak diproses", asing["tiba"] == 0, asing)
sm = requests.get(API + "/ingest/surat-mati", params={"device_id": dev, "limit": 20}).json()
chk("surat mati: 5 alasan berbeda sesuai", sorted(x["alasan"] for x in sm) == sorted(
    ["json_tidak_sah", "versi_tidak_dikenal", "medan_hilang", "id_tidak_cocok", "terlalu_besar"]), [x["alasan"] for x in sm])
rows = requests.get(API + "/telemetry/inference", params={"device_id": dev}).json()
by = {r["msg_id"]: r for r in rows}
chk("inferensi tersimpan 4 baris (1,7,8,9)", len(rows) == 4, len(rows))
chk("label asing ditandai label_tak_dikenal", "label_tak_dikenal" in by[f"{dev}-7"]["di_luar_rentang_medan"])
t8 = by[f"{dev}-8"]
chk("ts_sync=false memakai waktu terima", abs(t8["waktu_efektif_ms"] - t8["received_ms"]) < 1000, t8["waktu_efektif"])
chk("ts_sync=true tapi menyimpang ditandai", by[f"{dev}-9"]["ts_menyimpang"] is True)
chk("label_benar dan rekaman_id tersimpan", by[f"{dev}-1"].get("label_benar") == "kopi" and by[f"{dev}-1"].get("rekaman_id") == "r1")
chk("telemetry raw dan state tersimpan",
    len(requests.get(API + "/telemetry/raw", params={"device_id": dev}).json()) == 1
    and len(requests.get(API + "/telemetry/state", params={"device_id": dev}).json()) == 1)
sk = requests.get(API + "/ingest/skema").json()
chk("skema JSON tersedia untuk 5 topik", len(sk["topik"]) == 5)

# ---------------------------------------------------- dasbor D1-D6 (backend)
send(f"iot5/{T}/uji-shut/state/online", umum(1, device_id="uji-shut", status="offline", alasan="shutdown"))
send(f"iot5/{T}/uji-will/state/online", umum(1, device_id="uji-will", status="offline", alasan="will"))
send(f"iot5/{T}/uji-alarm/event/alarm", umum(1, device_id="uji-alarm", jenis="gas_tinggi", tingkat="kritis",
     pesan="<script>alert(1)</script>\n" + "x" * 300))
time.sleep(2)
dv = {x["device_id"]: x for x in requests.get(API + "/devices").json()}
chk("D1/D2: perangkat uji daring, firmware dan state dari telemetri",
    dev in dv and dv[dev]["status"] == "daring" and dv[dev]["fw_version"] == "0.0.1" and dv[dev]["state_status"] == "online", dv.get(dev))
chk("D5: penghitung per perangkat ikut di /devices",
    dv[dev]["diterima"] == 6 and dv[dev]["ditolak"] == 5 and dv[dev]["duplikat"] == 1, dv.get(dev))
chk("D1: offline+shutdown = luring_terberitahu", dv["uji-shut"]["status"] == "luring_terberitahu", dv.get("uji-shut"))
chk("D1: offline+will = hilang_kontak", dv["uji-will"]["status"] == "hilang_kontak", dv.get("uji-will"))
al = requests.get(API + "/telemetry/alarm", params={"device_id": "uji-alarm"}).json()
chk("D6: alarm tersimpan, dibersihkan (tanpa karakter kontrol, maks 200)",
    len(al) == 1 and "\n" not in al[0]["pesan"] and len(al[0]["pesan"]) <= 200 and al[0]["tingkat"] == "kritis", al and al[0]["pesan"][:40])
t_now = int(time.time() * 1000)
n_all = len(requests.get(API + "/telemetry/inference", params={"device_id": dev, "dari_ms": 0}).json())
n_fut = len(requests.get(API + "/telemetry/inference", params={"device_id": dev, "dari_ms": t_now + 60000}).json())
n_old = len(requests.get(API + "/telemetry/inference", params={"device_id": dev, "sampai_ms": 0}).json())
chk("D3: filter waktu (dari_ms/sampai_ms) bekerja", (n_all, n_fut, n_old) == (4, 0, 0), (n_all, n_fut, n_old))
kf = requests.get(API + "/ingest/konfigurasi").json()
chk("konfigurasi publik: tenant dan label", kf["tenant"] == "kelas-c" and kf["labels"] == ["alkohol", "kopi", "udara"], kf)

# ------------------------------------------------------------------ OTA
fw1 = os.urandom(5000)
r = requests.post(API + "/ota/upload", files={"file": ("a.bin", fw1)}, data={"version": "v1", "version_code": "1"})
chk("upload tanpa token ditolak 401", r.status_code == 401, r.status_code)
r = requests.post(API + "/ota/upload", headers={"x-admin-token": "salah-salah-salah"}, files={"file": ("a.bin", fw1)},
                  data={"version": "v1", "version_code": "1"})
chk("upload token salah ditolak 401", r.status_code == 401, r.status_code)
r = requests.post(API + "/ota/upload", headers=H, files={"file": ("a.bin", fw1)}, data={"version": "v1.0.0", "version_code": "1", "description": "<b>x</b>"})
chk("upload sah diterima", r.status_code == 200, r.text[:200])
f1 = r.json()["firmware"]
chk("SHA-256 server = SHA-256 berkas", f1["sha256"] == hashlib.sha256(fw1).hexdigest())
r = requests.post(API + "/ota/upload", headers=H, files={"file": ("b.bin", os.urandom(100))}, data={"version": "v1.0.1", "version_code": "1"})
chk("kode versi ganda ditolak 409", r.status_code == 409, r.status_code)
r = requests.post(API + "/ota/upload", headers=H, files={"file": ("b.bin", os.urandom(100))}, data={"version": "v1.0.1", "version_code": "abc"})
chk("kode versi bukan angka ditolak 400", r.status_code == 400, r.status_code)
fw2 = os.urandom(3000)
f2 = requests.post(API + "/ota/upload", headers=H, files={"file": ("c.bin", fw2)}, data={"version": "v1.1.0", "version_code": "2"}).json()["firmware"]
ft = requests.post(API + "/ota/upload", headers=H, files={"file": ("d.bin", os.urandom(300))}, data={"version": "v9-failtest", "version_code": "9"}).json()["firmware"]
chk("daftar firmware memuat 3", len(requests.get(API + "/ota/list").json()) == 3)
chk("unduh tanpa token 401", requests.get(API + f"/ota/download/{f1['id']}").status_code == 401)
d = requests.get(API + f"/ota/download/{f1['id']}", headers=H)
chk("unduh dengan token = berkas asli", d.status_code == 200 and d.content == fw1)

r = requests.post(API + "/ota/campaigns", json={"firmware_id": f1["id"], "tenant": T, "device_ids": ["a"]})
chk("kampanye tanpa token 401", r.status_code == 401)
r = requests.post(API + "/ota/campaigns", headers=H, json={"firmware_id": ft["id"], "tenant": T, "device_ids": ["a"]})
chk("firmware failtest tanpa izin ditolak 400", r.status_code == 400, r.text[:120])
r = requests.post(API + "/ota/campaigns", headers=H, json={"firmware_id": f1["id"], "tenant": "Salah Besar", "device_ids": ["a"]})
chk("tenant tidak sah ditolak 400", r.status_code == 400)


class Sim:
    def __init__(self, dev, mode):
        self.dev, self.mode, self.man, self.chunks, self.n, self.done = dev, mode, None, {}, 0, False
        self.chunk_ok, self.sha_ok = True, None
        self.c = mqtt.Client("sim-" + dev)
        self.c.on_message = self.on_msg
        self.c.connect("127.0.0.1", 1883)
        self.c.subscribe(f"iot5/{T}/{dev}/ota/#", 1)
        self.c.loop_start()

    def st(self, state, **kw):
        self.n += 1
        m = {"schema_version": "1.0", "device_id": self.dev, "msg_id": f"{self.dev}-st-{self.n}-{uuid.uuid4().hex[:4]}",
             "ts": now(), "ts_sync": True, "campaign_id": self.man["campaign_id"], "state": state, "synthetic": True}
        m.update(kw)
        self.c.publish(f"iot5/{T}/{self.dev}/ota/status", json.dumps(m), qos=1)

    def on_msg(self, c, u, msg):
        p = json.loads(msg.payload)
        if msg.topic.endswith("/ota/offer"):
            if self.man:
                return
            self.man = p
            self.st("OFFERED")
            time.sleep(0.2)
            self.st("DOWNLOADING", chunk_diterima=0, chunk_total=p["chunk_count"])
        elif msg.topic.endswith("/ota/chunk"):
            raw = base64.b64decode(p["data"])
            ok = hashlib.sha256(raw).hexdigest() == p["chunk_sha256"]
            self.chunk_ok &= ok
            self.chunks[p["seq"]] = raw
            if self.mode != "mandek":
                c.publish(f"iot5/{T}/{self.dev}/ota/ack", json.dumps({
                    "schema_version": "1.0", "device_id": self.dev, "campaign_id": p["campaign_id"], "seq": p["seq"],
                    "diterima": True, "chunk_hash_cocok": ok}), qos=1)
            if len(self.chunks) == p["total"] and not self.done and self.mode != "mandek":
                self.done = True
                threading.Thread(target=self.selesai).start()

    def selesai(self):
        total = self.man["chunk_count"]
        data = b"".join(self.chunks[i] for i in range(total))
        self.sha_ok = hashlib.sha256(data).hexdigest() == self.man["fw_sha256"]
        for s in ["VERIFYING", "READY_TO_BOOT", "REBOOTING", "SELF_TEST"]:
            time.sleep(0.3)
            self.st(s, chunk_diterima=total, chunk_total=total)
        time.sleep(0.3)
        if self.mode == "sukses":
            self.st("CONFIRMED", fw_version_berjalan=self.man["fw_version"])
            time.sleep(0.5)
            self.st("DOWNLOADING")  # pesan terlambat setelah hasil akhir: tidak boleh menimpa
        else:
            self.st("ROLLED_BACK", alasan="self_test_gagal")
            time.sleep(0.3)
            self.st("CONFIRMED", alasan="rollback_selesai", fw_version_berjalan="v0")


def kampanye(fw, devs, **kw):
    r = requests.post(API + "/ota/campaigns", headers=H, json={"firmware_id": fw["id"], "tenant": T, "device_ids": devs, **kw})
    return r


def ambil(cid, d):
    rows = requests.get(API + "/ota/campaigns", params={"campaign_id": cid}).json()
    return next((x for x in rows if x["device_id"] == d), None)


def tunggu(cid, d, cond, detik):
    t0 = time.time()
    while time.time() - t0 < detik:
        x = ambil(cid, d)
        if x and cond(x):
            return x
        time.sleep(0.4)
    return ambil(cid, d)


sim_ok, sim_rb, sim_md = Sim("ota-sukses", "sukses"), Sim("ota-rollback", "rollback"), Sim("ota-mandek", "mandek")
time.sleep(1.5)
r = kampanye(f1, ["ota-sukses", "ota-mandek", "ota-sunyi"])
chk("kampanye sah dibuat", r.status_code == 200, r.text[:200])
c1 = r.json()["campaign_id"]
chk("jumlah potongan = ceil(5000/1024) = 5", r.json()["jumlah_potongan"] == 5)
r = kampanye(f2, ["ota-rollback"])
c2 = r.json()["campaign_id"]

x = tunggu(c1, "ota-sukses", lambda x: x["terminal"] and x["state"] == "CONFIRMED", 25)
chk("sukses: CONFIRMED dan terminal", x and x["state"] == "CONFIRMED" and x["terminal"], x and x["state"])
chk("sukses: semua 5 potongan terkirim dan di-ack", x and x["chunk_terkirim"] == 5 and x["chunk_ack"] == 5, x and (x["chunk_terkirim"], x["chunk_ack"]))
chk("sukses: perangkat merakit berkas dengan SHA-256 benar", sim_ok.sha_ok is True and sim_ok.chunk_ok)
time.sleep(1.5)
x = ambil(c1, "ota-sukses")
chk("hasil akhir tidak ditimpa pesan terlambat", x["state"] == "CONFIRMED", x["state"])
chk("sukses: versi berjalan tercatat", x.get("fw_version_berjalan") == "v1.0.0")

x = tunggu(c2, "ota-rollback", lambda x: x.get("rollback_dikonfirmasi") is True, 25)
chk("rollback: hasil tetap ROLLED_BACK (bukan CONFIRMED)", x and x["state"] == "ROLLED_BACK", x and x["state"])
chk("rollback: rollback_dikonfirmasi = true, alasan tercatat", x and x.get("rollback_dikonfirmasi") is True and x["alasan"] == "self_test_gagal", x)

time.sleep(5)
x = ambil(c1, "ota-mandek")
chk("alat diam di DOWNLOADING ditandai mandek", x and x["state"] == "DOWNLOADING" and x["mandek"] is True, x and (x["state"], x["mandek"]))
x = tunggu(c1, "ota-sunyi", lambda x: x["state"] == "OFFER_TIMEOUT", 15)
chk("alat tidak menjawab -> OFFER_TIMEOUT", x and x["state"] == "OFFER_TIMEOUT", x and x["state"])

big = os.urandom(1_300_000)
fb = requests.post(API + "/ota/upload", headers=H, files={"file": ("e.bin", big)}, data={"version": "v2.0.0", "version_code": "3"})
chk("upload 1,3 MB (disimpan per potongan 512 KB)", fb.status_code == 200, fb.text[:150])
fb = fb.json()["firmware"]
chk("unduh 1,3 MB sama dengan berkas asli", requests.get(API + f"/ota/download/{fb['id']}", headers=H).content == big)
sim_big = Sim("ota-besar", "sukses")
time.sleep(1)
rb = kampanye(fb, ["ota-besar"], chunk_size_byte=4096)
cb = rb.json()["campaign_id"]
chk("kampanye 1,3 MB = 318 potongan", rb.json()["jumlah_potongan"] == 318, rb.text[:100])
x = tunggu(cb, "ota-besar", lambda x: x["terminal"], 60)
chk("firmware besar: CONFIRMED, 318 terkirim dan di-ack", x and x["state"] == "CONFIRMED" and x["chunk_terkirim"] == 318 and x["chunk_ack"] == 318, x and (x["state"], x["chunk_terkirim"], x["chunk_ack"]))
chk("firmware besar: SHA-256 rakitan perangkat benar", sim_big.sha_ok is True and sim_big.chunk_ok)
lst = requests.get(API + "/ota/campaigns", params={"limit": 3}).json()
chk("daftar kampanye terurut terbaru dulu dan dibatasi limit", len(lst) == 3 and lst[0]["created_ms"] >= lst[1]["created_ms"] >= lst[2]["created_ms"])

csvt = requests.get(API + "/ota/registri.csv").text.strip().splitlines()
chk("registri CSV: header + 5 baris kampanye", len(csvt) == 6 and csvt[0].startswith("campaign_id"), len(csvt))
chk("registri CSV memuat ROLLED_BACK dan OFFER_TIMEOUT", any("ROLLED_BACK" in l for l in csvt) and any("OFFER_TIMEOUT" in l for l in csvt))
sm_csv = requests.get(API + "/ingest/surat_mati.csv").text.strip().splitlines()
chk("surat_mati CSV tersedia", len(sm_csv) >= 6, len(sm_csv))
pc = requests.get(API + "/ingest/penghitung.csv").text.strip().splitlines()
chk("penghitung CSV tersedia", len(pc) >= 2)

dv = {x["device_id"]: x for x in requests.get(API + "/devices").json()}
chk("D1: perangkat diam melewati batas menjadi hilang_kontak",
    dv[dev]["status"] == "hilang_kontak" and "tidak ada pesan" in dv[dev]["keterangan"], dv.get(dev))

print(f"\nRINGKASAN: {sum(hasil)}/{len(hasil)} lulus", flush=True)
sys.exit(0 if all(hasil) else 1)
