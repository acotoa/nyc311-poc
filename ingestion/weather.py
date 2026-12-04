"""Fuente 2: clima diario por borough (Open-Meteo, sin API key).

- backfill:    Archive API (histórico ERA5; tiene ~5 días de rezago).
- incremental: Forecast API con past_days=7 (cubre el rezago del archivo).
Silver se queda con el último valor por (borough, fecha).
"""
from datetime import date, datetime, timezone

from .config import BOROUGH_CENTROIDS
from .http import get_json

ARCHIVE = "https://archive-api.open-meteo.com/v1/archive"
FORECAST = "https://api.open-meteo.com/v1/forecast"
SOURCE = "weather"
DAILY_VARS = "temperature_2m_max,temperature_2m_min,precipitation_sum,snowfall_sum"


def _to_records(borough: str, payload: dict, origin: str) -> list[dict]:
    daily = payload.get("daily", {})
    dates = daily.get("time", [])
    recs = []
    for i, d in enumerate(dates):
        rec = {"borough": borough, "date": d, "origin": origin}
        for var in DAILY_VARS.split(","):
            vals = daily.get(var) or []
            rec[var] = vals[i] if i < len(vals) else None
        recs.append(rec)
    return recs


def run(sink, settings, run_id: str, mode: str, start: date | None = None,
        end: date | None = None) -> dict:
    ingest_date = datetime.now(timezone.utc).date().isoformat()
    records = []
    for borough, (lat, lon) in BOROUGH_CENTROIDS.items():
        base = {"latitude": lat, "longitude": lon, "daily": DAILY_VARS,
                "timezone": "America/New_York"}
        if mode == "backfill":
            if not (start and end):
                raise ValueError("backfill requiere --start y --end")
            payload = get_json(ARCHIVE, {**base, "start_date": start.isoformat(),
                                         "end_date": end.isoformat()})
            records += _to_records(borough, payload, "archive")
        else:
            payload = get_json(FORECAST, {**base, "past_days": 7, "forecast_days": 1})
            records += _to_records(borough, payload, "forecast")

    rel = f"{SOURCE}/ingest_date={ingest_date}/{run_id}_0001.json.gz"
    sink.write_records(rel, records)
    return {"rows": len(records), "files": 1, "watermark": max((r["date"] for r in records), default=None)}
