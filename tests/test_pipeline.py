"""Pruebas de las transformaciones silver/gold con Spark local (sin Delta ni Databricks)."""
from datetime import date

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from pipeline import gold, quality, silver  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def _bronze_sr(spark):
    cols = ["unique_key", "created_date", "closed_date", "due_date", "resolution_action_updated_date",
            "agency", "agency_name", "complaint_type", "descriptor", "location_type", "status",
            "incident_zip", "borough", "community_board", "council_district",
            "open_data_channel_type", "latitude", "longitude", "_updated_at", "_ingested_at"]
    rows = [
        # 1: versión vieja (Open) y nueva (Closed) -> debe quedar la nueva
        ("1", "2026-11-01T08:00:00.000", None, "2026-11-03T08:00:00.000", None, "nypd", "NYPD", "Noise", "Loud Music",
         None, "Open", "10001", "manhattan", None, None, "PHONE", "40.75", "-73.99",
         "2026-11-01T09:00:00.000Z", "2026-11-01T10:00:00"),
        ("1", "2026-11-01T08:00:00.000", "2026-11-02T08:00:00.000", "2026-11-03T08:00:00.000", None, "NYPD", "NYPD",
         "Noise", "Loud Music", None, "Closed", "10001-1234", "MANHATTAN", None, None, "PHONE", "40.75", "-73.99",
         "2026-11-02T09:00:00.000Z", "2026-11-02T10:00:00"),
        # 2: cerrado antes de creado + borough inválido + sin zip
        ("2", "2026-11-05T08:00:00.000", "2026-11-04T08:00:00.000", None, None, "DOT", "Transportation",
         "Pothole", None, None, "Closed", "N/A", "Unspecified", None, None, "ONLINE", None, None,
         "2026-11-05T09:00:00.000Z", "2026-11-05T10:00:00"),
        # 3: abierto y vencido
        ("3", "2026-11-02T08:00:00.000", None, "2026-11-04T08:00:00.000", None, "DSNY", "Sanitation",
         "Dirty Condition", "Trash", None, "Open", "11201", "BROOKLYN", None, None, "MOBILE", "40.69", "-73.99",
         "2026-11-02T09:00:00.000Z", "2026-11-02T10:00:00"),
    ]
    return spark.createDataFrame(rows, ", ".join(f"`{c}` string" for c in cols))


def test_silver_dedupe_y_derivados(spark):
    sr = silver.clean_service_requests(_bronze_sr(spark)).orderBy("unique_key").collect()
    assert len(sr) == 3
    r1, r2, r3 = sr
    assert r1.status == "Closed" and r1.incident_zip == "10001" and r1.borough == "MANHATTAN"
    assert r1.resolution_hours == 24.0 and r1.closed_within_due is True
    assert r2.borough == "UNSPECIFIED" and r2.incident_zip is None
    assert r2.dq_closed_before_created and r2.resolution_hours is None
    assert r3.is_closed is False and r3.dq_missing_geo is False


def test_quality_estados(spark):
    sr = silver.clean_service_requests(_bronze_sr(spark))
    res = {r["check_name"]: r for r in quality.run_checks(sr, "silver.service_request")}
    assert res["unique_key_no_nulo"]["status"] == "PASS"
    assert res["cierre_antes_de_creacion"]["failed_rows"] == 1
    assert res["cierre_antes_de_creacion"]["status"] == "FAIL"     # 33 % > 2 %


def test_weather_prefiere_archivo(spark):
    rows = [("MANHATTAN", "2026-11-01", 10.0, 1.0, 0.0, 0.0, "forecast", "2026-11-03T00:00:00"),
            ("MANHATTAN", "2026-11-01", 11.0, 2.0, 0.0, 0.0, "archive", "2026-11-02T00:00:00")]
    df = spark.createDataFrame(rows, ["borough", "date", "temperature_2m_max", "temperature_2m_min",
                                      "precipitation_sum", "snowfall_sum", "origin", "_ingested_at"])
    out = silver.clean_weather(df).collect()
    assert len(out) == 1 and out[0].origin == "archive" and out[0].temp_max_c == 11.0


def test_gold_modelo(spark):
    sr = silver.clean_service_requests(_bronze_sr(spark))
    pop_b = spark.createDataFrame(
        [("county", "2023", "MANHATTAN", None, "1597451"), ("zcta", "2023", None, "10001", "27004")],
        "level string, acs_year string, borough string, zcta string, B01003_001E string")
    pop = silver.clean_population(pop_b)
    dim_b = gold.build_dim_borough(spark, pop)
    dim_l = gold.build_dim_location(sr, pop, dim_b)
    fact = gold.build_fact_service_request(sr, dim_b)

    assert dim_b.count() == 6
    assert dim_b.filter("borough = 'MANHATTAN'").first().population == 1597451
    assert dim_l.filter("zip_code = '10001'").first().zip_population == 27004
    assert dim_l.filter("location_key = 0").count() == 1          # miembro desconocido
    # integridad referencial: toda fila del hecho tiene location en la dimensión
    assert fact.join(dim_l, "location_key", "left_anti").count() == 0
    f1 = fact.filter("unique_key = 1").first()
    f3 = fact.filter("unique_key = 3").first()
    assert f1.closed_within_sla is True and f1.is_overdue is False      # cerrada en 24 h
    assert f3.is_overdue is True and f3.closed_within_sla is None       # abierta > 7 días
    assert f3.created_date_key == 20261102

    snap = gold.build_backlog_snapshot(sr, date(2026, 11, 3)).collect()
    assert sum(r.open_requests for r in snap) == 1                 # solo la solicitud 3 sigue abierta
    snap10 = gold.build_backlog_snapshot(sr, date(2026, 11, 10)).collect()
    assert sum(r.overdue_requests for r in snap10) == 1            # al día 10 ya superó 7 días

    dd = gold.build_dim_date(spark, date(2026, 11, 1), date(2026, 11, 30))
    first = dd.orderBy("date_key").first()
    assert dd.count() == 30 and first.day_name == "Domingo" and first.month_name == "Noviembre"
