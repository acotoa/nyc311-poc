"""Pruebas sin red: se simulan las respuestas de las APIs."""
import gzip
import json
from datetime import date
from pathlib import Path

import pytest

from ingestion import census, nyc311, weather
from ingestion.config import Settings
from ingestion.run import run_source
from ingestion.sinks import LocalSink


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("LOCAL_ROOT", str(tmp_path))
    monkeypatch.setenv("PAGE_SIZE", "2")
    s = Settings()
    return s, LocalSink(s.local_root), tmp_path


def _read_all(root: Path, source: str) -> list[dict]:
    out = []
    for f in sorted(root.glob(f"{source}/ingest_date=*/*.json.gz")):
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            out += [json.loads(line) for line in fh]
    return out


def test_month_ranges():
    r = list(nyc311._month_ranges(date(2025, 11, 15), date(2026, 2, 1)))
    assert r == [(date(2025, 11, 15), date(2025, 12, 1)),
                 (date(2025, 12, 1), date(2026, 1, 1)),
                 (date(2026, 1, 1), date(2026, 2, 1))]


def test_nyc311_backfill_pagina_y_watermark(env, monkeypatch):
    settings, sink, root = env
    data = [{"unique_key": str(i), ":id": f"row-{i}", ":updated_at": f"2026-01-0{i}T00:00:00.000Z"}
            for i in range(1, 6)]

    def fake_get(url, params, headers=None):
        assert "complaint_type" in params["$select"] and "$offset" not in params
        if "2025-12-01" not in params["$where"]:
            return []
        import re
        m = re.search(r":id > '(row-\d+)'", params["$where"])
        rest = [d for d in data if not m or d[":id"] > m.group(1)]
        return [dict(d) for d in rest[:params["$limit"]]]

    monkeypatch.setattr(nyc311, "get_json", fake_get)
    res = nyc311.run(sink, settings, "r1", "backfill", date(2025, 12, 1), date(2026, 1, 1))
    assert res["rows"] == 5 and res["files"] == 3      # páginas de 2, 2, 1
    recs = _read_all(root, "nyc311")
    assert sorted(r["unique_key"] for r in recs) == ["1", "2", "3", "4", "5"]
    assert all(":id" not in r for r in recs)
    assert sink.read_json("_state/nyc311.json")["watermark"] == "2026-01-05T00:00:00.000Z"


def test_nyc311_incremental_usa_margen(env, monkeypatch):
    settings, sink, _ = env
    sink.write_json("_state/nyc311.json", {"watermark": "2026-01-10T00:00:00.000Z"})
    seen = {}

    def fake_get(url, params, headers=None):
        seen["where"] = params["$where"]
        return []

    monkeypatch.setattr(nyc311, "get_json", fake_get)
    nyc311.run(sink, settings, "r2", "incremental")
    assert seen["where"] == ":updated_at > '2026-01-07T00:00:00'"   # 3 días de margen


def test_incremental_sin_watermark_falla_y_queda_en_bitacora(env, monkeypatch):
    settings, sink, root = env
    m = run_source("nyc311", sink, settings, "incremental", None, None)
    assert m["status"] == "FAILED" and "watermark" in m["error"]
    assert list(root.glob("_manifests/nyc311/*.json"))


def test_weather_records(env, monkeypatch):
    settings, sink, root = env
    payload = {"daily": {"time": ["2026-01-01", "2026-01-02"], "temperature_2m_max": [3.1, 4.2],
                         "temperature_2m_min": [-1, 0], "precipitation_sum": [0, 5.5],
                         "snowfall_sum": [0, 0]}}
    monkeypatch.setattr(weather, "get_json", lambda url, params: payload)
    res = weather.run(sink, settings, "r3", "incremental")
    assert res["rows"] == 10                       # 5 boroughs x 2 días
    recs = _read_all(root, "weather")
    assert {r["borough"] for r in recs} == {"MANHATTAN", "BROOKLYN", "QUEENS", "BRONX", "STATEN ISLAND"}


def test_census_sin_llave_falla_claro(env):
    settings, sink, _ = env
    settings.census_api_key = None
    with pytest.raises(RuntimeError, match="CENSUS_API_KEY"):
        census.run(sink, settings, "r5", "backfill", year=2023)


def test_respuesta_no_json_da_error_claro(monkeypatch):
    from ingestion import http

    class R:
        status_code, text = 200, "<html><title>Missing Key</title></html>"
        def raise_for_status(self): pass
        def json(self): raise ValueError("no json")

    monkeypatch.setattr(http.requests, "get", lambda *a, **k: R())
    with pytest.raises(http.NonJsonResponse, match="Missing Key"):
        http.get_json("https://x")


def test_census_records(env, monkeypatch):
    settings, sink, root = env
    settings.census_api_key = "test"

    def fake_get(url, params):
        if params["for"].startswith("county"):
            return [["NAME", "B01003_001E", "state", "county"],
                    ["Bronx County, New York", "1443229", "36", "005"]]
        return [["NAME", "B01003_001E", "zip code tabulation area"], ["ZCTA5 10001", "27004", "10001"]]

    monkeypatch.setattr(census, "get_json", fake_get)
    res = census.run(sink, settings, "r4", "backfill", year=2023)
    recs = _read_all(root, "census")
    assert res["rows"] == 2
    assert recs[0]["borough"] == "BRONX" and recs[1]["level"] == "zcta"
    assert recs[1]["zcta"] == "10001" and "zip code tabulation area" not in recs[1]


def test_cli_backfill_sin_fechas_falla_con_mensaje(capsys):
    from ingestion.run import main
    with pytest.raises(SystemExit) as e:
        main(["--source", "nyc311", "--mode", "backfill"])
    assert e.value.code == 2
    assert "requiere --start y --end" in capsys.readouterr().err
