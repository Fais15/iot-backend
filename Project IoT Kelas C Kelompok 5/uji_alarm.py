# Kirim satu alarm uji lewat MQTT. Jalankan di folder yang berisi .env
import json, time
from datetime import datetime, timezone
import paho.mqtt.publish as publish

env = {}
for baris in open(".env", encoding="utf-8-sig"):
    if "=" in baris and not baris.lstrip().startswith("#"):
        k, v = baris.split("=", 1)
        env[k.strip()] = v.strip().strip('"')

tenant = env.get("MQTT_TENANT") or "kelas-c"
alat = "uji-alarm"
pesan = {
    "schema_version": "1.0", "device_id": alat, "msg_id": f"alarm-{int(time.time())}",
    "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "ts_sync": True,
    "uptime_ms": 1000, "fw_version": "0.0.1", "mode": "replay", "synthetic": True,
    "jenis": "gas_tinggi", "tingkat": "kritis", "nilai_pemicu": 95, "ambang": 80,
    "pesan": "UJI ALARM: kadar gas melewati ambang",
}
topik = f"iot5/{tenant}/{alat}/event/alarm"
auth = {"username": env["MQTT_USER"], "password": env.get("MQTT_PASSWORD", "")} if env.get("MQTT_USER") else None
publish.single(topik, json.dumps(pesan), qos=1, auth=auth,
               hostname=env.get("MQTT_HOST") or "broker.hivemq.com", port=int(env.get("MQTT_PORT") or 1883))
print("Terkirim ke", topik)
