import os
from typing import Optional

import psycopg2
import psycopg2.extras
from fastapi import FastAPI, HTTPException, Query

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "db"),
    "dbname": os.getenv("DB_NAME", "flood"),
    "user": os.getenv("DB_USER", "flood"),
    "password": os.getenv("DB_PASSWORD", "floodpass"),
}

app = FastAPI(
    title="Monitoramento de Enchentes - Manaus",
    version="0.1.0",
    description="Sistema distribuído simulado para monitoramento de enchentes.",
)


def fetch_all(sql, params=None):
    conn = None
    params = params or ()

    try:
        conn = psycopg2.connect(**DB_CONFIG)

        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
            return [dict(row) for row in rows]

    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Database error: {exc}")

    finally:
        if conn:
            conn.close()


@app.get("/")
def root():
    return {
        "message": "API de monitoramento de enchentes em Manaus",
        "endpoints": {
            "health": "/health",
            "sensors": "/sensors",
            "status": "/status",
            "readings": "/readings",
            "alerts": "/alerts",
            "docs": "/docs",
        },
    }


@app.get("/health")
def health():
    rows = fetch_all("SELECT 1 AS ok")
    return {
        "status": "ok",
        "database": rows[0]["ok"] == 1,
    }


@app.get("/sensors")
def sensors():
    return fetch_all(
        """
        SELECT *
        FROM sensors
        ORDER BY sensor_id
        """
    )


@app.get("/status")
def status():
    return fetch_all(
        """
        SELECT
            s.sensor_id,
            s.name,
            s.neighborhood,
            s.lat,
            s.lon,
            s.threshold_m,
            r.water_level_m,
            r.rain_mm_h,
            r.battery_pct,
            r.ts,
            CASE
                WHEN r.water_level_m IS NULL THEN 'UNKNOWN'
                WHEN r.water_level_m >= s.threshold_m THEN 'CRITICAL'
                WHEN r.water_level_m >= s.threshold_m * 0.85 THEN 'WARNING'
                ELSE 'OK'
            END AS status
        FROM sensors s
        LEFT JOIN LATERAL (
            SELECT water_level_m, rain_mm_h, battery_pct, ts
            FROM readings
            WHERE sensor_id = s.sensor_id
            ORDER BY ts DESC
            LIMIT 1
        ) r ON TRUE
        ORDER BY s.sensor_id
        """
    )


@app.get("/readings")
def readings(
    sensor_id: Optional[str] = None,
    limit: int = Query(100, le=1000),
):
    sql = "SELECT * FROM readings"
    params = []

    if sensor_id:
        sql += " WHERE sensor_id = %s"
        params.append(sensor_id)

    sql += " ORDER BY ts DESC LIMIT %s"
    params.append(limit)

    return fetch_all(sql, tuple(params))


@app.get("/alerts")
def alerts(
    sensor_id: Optional[str] = None,
    limit: int = Query(100, le=1000),
):
    sql = "SELECT * FROM alerts"
    params = []

    if sensor_id:
        sql += " WHERE sensor_id = %s"
        params.append(sensor_id)

    sql += " ORDER BY ts DESC LIMIT %s"
    params.append(limit)

    return fetch_all(sql, tuple(params))