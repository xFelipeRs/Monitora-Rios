import json
import os
import random
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
TOPIC = os.getenv("TOPIC", "manaus.enchentes.leitura")
INTERVAL = int(os.getenv("INTERVAL", "5"))

SENSORS = [
    {
        "sensor_id": "SNS-001",
        "name": "Centro - Rua dos Barés",
        "lat": -3.1313,
        "lon": -60.0236,
        "threshold_m": 0.55,
    },
    {
        "sensor_id": "SNS-002",
        "name": "Educandos - Orla do Beira Rio",
        "lat": -3.1470,
        "lon": -60.0150,
        "threshold_m": 0.50,
    },
    {
        "sensor_id": "SNS-003",
        "name": "São Raimundo - Igarapé",
        "lat": -3.1330,
        "lon": -60.0440,
        "threshold_m": 0.60,
    },
    {
        "sensor_id": "SNS-004",
        "name": "Cachoeirinha - Área baixa",
        "lat": -3.1170,
        "lon": -60.0130,
        "threshold_m": 0.50,
    },
    {
        "sensor_id": "SNS-005",
        "name": "Petrópolis - Drenagem urbana",
        "lat": -3.1100,
        "lon": -60.0100,
        "threshold_m": 0.65,
    },
    {
        "sensor_id": "SNS-006",
        "name": "Tarumã - Igarapé do Tarumã",
        "lat": -3.0300,
        "lon": -60.0600,
        "threshold_m": 0.70,
    },
]

state = {}

for sensor in SENSORS:
    state[sensor["sensor_id"]] = {
        "level": random.uniform(0.25, 0.60),
        "rain": random.uniform(0, 12),
        "battery": random.uniform(80, 100),
    }


def main():
    client_id = f"simulator-{os.getenv('HOSTNAME', 'local')}-{os.getpid()}"
    client = mqtt.Client(client_id=client_id)

    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            client.loop_start()
            break
        except Exception as exc:
            print(f"MQTT indisponível: {exc}; tentando em 3s")
            time.sleep(3)

    while True:
        for sensor in SENSORS:
            sid = sensor["sensor_id"]
            st = state[sid]

            # Chuva forte ocasional
            if random.random() < 0.04:
                st["rain"] += random.uniform(8, 25)

            st["rain"] = max(0.0, min(90.0, st["rain"] + random.uniform(-4, 4)))

            # Nível de água sobe com chuva, mas tem variação aleatória
            delta = (st["rain"] / 1200.0) + random.uniform(-0.008, 0.02)
            st["level"] = max(0.0, min(2.5, st["level"] + delta))

            st["battery"] = max(5.0, st["battery"] - random.uniform(0, 0.02))

            payload = {
                "sensor_id": sid,
                "water_level_m": round(st["level"], 3),
                "rain_mm_h": round(st["rain"], 2),
                "battery_pct": round(st["battery"], 1),
                "ts": datetime.now(timezone.utc).isoformat(),
            }

            client.publish(TOPIC, json.dumps(payload), qos=1)
            print("Publicado:", sid, payload["water_level_m"])

        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()