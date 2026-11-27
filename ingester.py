import json
import os
import time
from datetime import datetime, timezone

import psycopg2
import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
TOPIC = os.getenv("TOPIC", "manaus.enchentes.leitura")
ALERT_COOLDOWN_SECONDS = int(os.getenv("ALERT_COOLDOWN_SECONDS", "300"))

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "db"),
    "dbname": os.getenv("DB_NAME", "flood"),
    "user": os.getenv("DB_USER", "flood"),
    "password": os.getenv("DB_PASSWORD", "floodpass"),
}

SENSORS = [
    {
        "sensor_id": "SNS-001",
        "name": "Centro - Rua dos Barés",
        "neighborhood": "Centro",
        "lat": -3.1313,
        "lon": -60.0236,
        "threshold_m": 0.55,
    },
    {
        "sensor_id": "SNS-002",
        "name": "Educandos - Orla do Beira Rio",
        "neighborhood": "Educandos",
        "lat": -3.1470,
        "lon": -60.0150,
        "threshold_m": 0.50,
    },
    {
        "sensor_id": "SNS-003",
        "name": "São Raimundo - Igarapé",
        "neighborhood": "São Raimundo",
        "lat": -3.1330,
        "lon": -60.0440,
        "threshold_m": 0.60,
    },
    {
        "sensor_id": "SNS-004",
        "name": "Cachoeirinha - Área baixa",
        "neighborhood": "Cachoeirinha",
        "lat": -3.1170,
        "lon": -60.0130,
        "threshold_m": 0.50,
    },
    {
        "sensor_id": "SNS-005",
        "name": "Petrópolis - Drenagem urbana",
        "neighborhood": "Petrópolis",
        "lat": -3.1100,
        "lon": -60.0100,
        "threshold_m": 0.65,
    },
    {
        "sensor_id": "SNS-006",
        "name": "Tarumã - Igarapé do Tarumã",
        "neighborhood": "Tarumã",
        "lat": -3.0300,
        "lon": -60.0600,
        "threshold_m": 0.70,
    },
]

THRESHOLDS = {sensor["sensor_id"]: sensor["threshold_m"] for sensor in SENSORS}

conn = None
last_alert = {}


def get_conn(retries=60):
    last_error = None

    for attempt in range(retries):
        try:
            connection = psycopg2.connect(**DB_CONFIG)
            connection.autocommit = True
            return connection
        except Exception as exc:
            last_error = exc
            print(f"DB indisponível: {exc}; tentativa {attempt + 1}")
            time.sleep(2)

    raise last_error


def ensure_schema(connection):
    with connection.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS sensors (
                sensor_id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                neighborhood TEXT,
                lat DOUBLE PRECISION,
                lon DOUBLE PRECISION,
                threshold_m DOUBLE PRECISION NOT NULL
            );
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS readings (
                id BIGSERIAL PRIMARY KEY,
                sensor_id TEXT NOT NULL REFERENCES sensors(sensor_id),
                water_level_m DOUBLE PRECISION NOT NULL,
                rain_mm_h DOUBLE PRECISION,
                battery_pct DOUBLE PRECISION,
                ts TIMESTAMPTZ NOT NULL,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );
        """)

        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_readings_sensor_ts
            ON readings(sensor_id, ts DESC);
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS alerts (
                id BIGSERIAL PRIMARY KEY,
                sensor_id TEXT NOT NULL REFERENCES sensors(sensor_id),
                level_m DOUBLE PRECISION NOT NULL,
                threshold_m DOUBLE PRECISION NOT NULL,
                status TEXT NOT NULL,
                ts TIMESTAMPTZ NOT NULL,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );
        """)

        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_alerts_ts
            ON alerts(ts DESC);
        """)

        for sensor in SENSORS:
            cur.execute(
                """
                INSERT INTO sensors (
                    sensor_id,
                    name,
                    neighborhood,
                    lat,
                    lon,
                    threshold_m
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (sensor_id) DO UPDATE SET
                    name = EXCLUDED.name,
                    neighborhood = EXCLUDED.neighborhood,
                    lat = EXCLUDED.lat,
                    lon = EXCLUDED.lon,
                    threshold_m = EXCLUDED.threshold_m
                """,
                (
                    sensor["sensor_id"],
                    sensor["name"],
                    sensor["neighborhood"],
                    sensor["lat"],
                    sensor["lon"],
                    sensor["threshold_m"],
                ),
            )


def db_execute(sql, params=None):
    global conn
    params = params or ()

    for attempt in range(2):
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
            return
        except Exception as exc:
            print(f"Erro no banco: {exc}. Reconectando...")
            time.sleep(1)

            try:
                if conn:
                    conn.close()
            except Exception:
                pass

            conn = get_conn()
            ensure_schema(conn)

    raise RuntimeError("Falha persistente ao executar SQL")


def on_connect(client, userdata, flags, rc):
    print("MQTT conectado:", rc)
    client.subscribe(TOPIC, qos=1)


def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode())

        ts = payload.get("ts") or datetime.now(timezone.utc).isoformat()

        db_execute(
            """
            INSERT INTO readings (
                sensor_id,
                water_level_m,
                rain_mm_h,
                battery_pct,
                ts
            )
            VALUES (%s, %s, %s, %s, %s)
            """,
            (
                payload["sensor_id"],
                payload["water_level_m"],
                payload.get("rain_mm_h"),
                payload.get("battery_pct"),
                ts,
            ),
        )

        level = float(payload["water_level_m"])
        threshold = float(THRESHOLDS.get(payload["sensor_id"], 0.5))

        status = None

        if level >= threshold:
            status = "CRITICAL"
        elif level >= threshold * 0.85:
            status = "WARNING"

        if status:
            key = (payload["sensor_id"], status)
            now = time.time()

            if now - last_alert.get(key, 0) > ALERT_COOLDOWN_SECONDS:
                db_execute(
                    """
                    INSERT INTO alerts (
                        sensor_id,
                        level_m,
                        threshold_m,
                        status,
                        ts
                    )
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (
                        payload["sensor_id"],
                        level,
                        threshold,
                        status,
                        ts,
                    ),
                )

                last_alert[key] = now

                print(
                    f"ALERTA {status}: sensor={payload['sensor_id']} "
                    f"level={level} threshold={threshold}"
                )

    except Exception as exc:
        print("Erro ao processar mensagem:", exc)


def main():
    global conn

    conn = get_conn()
    ensure_schema(conn)

    client_id = f"ingester-{os.getenv('HOSTNAME', 'local')}-{os.getpid()}"
    client = mqtt.Client(client_id=client_id)

    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            break
        except Exception as exc:
            print(f"MQTT indisponível: {exc}; tentando em 3s")
            time.sleep(3)

    client.loop_start()

    while True:
        time.sleep(5)


if __name__ == "__main__":
    main()