import os
import time
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import pandas as pd

app = FastAPI(title="SmartBuild HQ API")

ALLOWED_ORIGINS = [
    "https://alhussein-alyan.github.io",
    "*",
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET"],
    allow_headers=["*"],
)

STORAGE_ACCOUNT = os.getenv("AZURE_STORAGE_ACCOUNT", "stsmartbuildalhussein")
CONTAINER_NAME = os.getenv("AZURE_CONTAINER_NAME", "bronze")
CONNECTION_STRING = os.getenv("AZURE_STORAGE_CONNECTION_STRING", "")
ACCOUNT_KEY = os.getenv("AZURE_STORAGE_ACCOUNT_KEY", "")
SAS_TOKEN = os.getenv("AZURE_STORAGE_SAS_TOKEN", "")

CACHE_TTL_SECONDS = 60
_cache: dict[str, tuple[float, object]] = {}


def _parse_connection_string(conn_str: str) -> dict[str, str]:
    parts: dict[str, str] = {}
    for item in conn_str.split(";"):
        if "=" in item:
            k, v = item.split("=", 1)
            parts[k.strip()] = v.strip()
    return parts


def get_storage_options() -> dict:
    options: dict = {}
    parsed = _parse_connection_string(CONNECTION_STRING) if CONNECTION_STRING else {}

    account_name = parsed.get("AccountName") or STORAGE_ACCOUNT
    account_key = ACCOUNT_KEY or parsed.get("AccountKey")

    if account_name:
        options["account_name"] = account_name
    if account_key:
        options["account_key"] = account_key
    elif SAS_TOKEN:
        options["sas_token"] = SAS_TOKEN

    return options


def read_parquet_cached(key: str, path: str) -> pd.DataFrame:
    now = time.time()
    if key in _cache and (now - _cache[key][0]) < CACHE_TTL_SECONDS:
        return _cache[key][1].copy()

    df = pd.read_parquet(path, storage_options=get_storage_options())
    _cache[key] = (now, df)
    return df.copy()


@app.get("/health")
def health_check():
    opts = get_storage_options()
    auth_mode = (
        "account_key"
        if "account_key" in opts
        else "sas_token"
        if "sas_token" in opts
        else "default_credential"
    )
    return {
        "status": "ok",
        "storage_account": opts.get("account_name", STORAGE_ACCOUNT),
        "container": CONTAINER_NAME,
        "auth_mode": auth_mode,
    }


@app.get("/api/dashboard")
def get_dashboard_data(zone_id: str | None = None):
    try:
        opts = get_storage_options()
        active_account = opts.get("account_name", STORAGE_ACCOUNT)
        base_uri = f"abfs://{CONTAINER_NAME}@{active_account}.dfs.core.windows.net"
        kpis_path = f"{base_uri}/gold/zone_hourly_kpis.parquet"
        readings_path = f"{base_uri}/silver/iot_readings_clean.parquet"

        df_kpis = read_parquet_cached("kpis", kpis_path)
        df_readings = read_parquet_cached("readings", readings_path)

        if zone_id and "zone_id" in df_kpis.columns:
            df_kpis = df_kpis[df_kpis["zone_id"] == zone_id]
        if zone_id and "zone_id" in df_readings.columns:
            df_readings = df_readings[df_readings["zone_id"] == zone_id]

        summary = {
            "total_events": int(len(df_readings)),
            "avg_temp_c": round(float(df_kpis["avg_temp_c"].mean()), 2) if "avg_temp_c" in df_kpis and not df_kpis.empty else 0,
            "max_temp_c": round(float(df_kpis["max_temp_c"].max()), 2) if "max_temp_c" in df_kpis and not df_kpis.empty else 0,
            "avg_humidity_pct": round(float(df_kpis["avg_humidity_pct"].mean()), 2) if "avg_humidity_pct" in df_kpis and not df_kpis.empty else 0,
            "avg_co2_ppm": round(float(df_kpis["avg_co2_ppm"].mean()), 2) if "avg_co2_ppm" in df_kpis and not df_kpis.empty else 0,
            "avg_occupancy": round(float(df_kpis["avg_occupancy"].mean()), 2) if "avg_occupancy" in df_kpis and not df_kpis.empty else 0,
            "total_power_kw": round(float(df_kpis["total_power_kw"].sum()), 2) if "total_power_kw" in df_kpis and not df_kpis.empty else 0,
            "total_anomalies": int(df_kpis["anomaly_count"].sum()) if "anomaly_count" in df_kpis and not df_kpis.empty else 0,
        }

        return {
            "summary": summary,
            "zone_hourly_kpis": df_kpis.head(500).to_dict(orient="records"),
            "recent_readings": df_readings.tail(200).to_dict(orient="records"),
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))