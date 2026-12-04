# Databricks notebook source
# MAGIC %md
# MAGIC # Fase 0 — Prueba de factibilidad en Databricks Free Edition
# MAGIC 1. Crea el schema y el Volume de aterrizaje.
# MAGIC 2. Prueba si el cómputo serverless puede salir a las 3 APIs.
# MAGIC
# MAGIC **Resultado esperado:** si las 3 APIs responden `OK`, la ingesta puede correr también dentro de Databricks.
# MAGIC Si fallan, se usa GitHub Actions como ingesta (diseño por defecto del repo).

# COMMAND ----------

CATALOG = "workspace"
for schema in ["nyc311_landing", "nyc311_bronze", "nyc311_silver", "nyc311_gold", "nyc311_ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.nyc311_landing.raw")
display(spark.sql(f"SHOW SCHEMAS IN {CATALOG} LIKE 'nyc311*'"))

# COMMAND ----------

import requests, time

TESTS = {
    "NYC 311 (Socrata)": "https://data.cityofnewyork.us/resource/erm2-nwe9.json?$limit=1",
    "Open-Meteo archivo": "https://archive-api.open-meteo.com/v1/archive?latitude=40.78&longitude=-73.97&start_date=2025-01-01&end_date=2025-01-02&daily=temperature_2m_max",
    "Census ACS": "https://api.census.gov/data/2023/acs/acs5?get=NAME,B01003_001E&for=county:061&in=state:36",
}
rows = []
for name, url in TESTS.items():
    t0 = time.time()
    try:
        r = requests.get(url, timeout=30)
        rows.append((name, "OK" if r.ok else f"HTTP {r.status_code}", round(time.time() - t0, 2), r.text[:120]))
    except Exception as e:
        rows.append((name, "BLOQUEADO", round(time.time() - t0, 2), str(e)[:120]))
display(spark.createDataFrame(rows, ["fuente", "resultado", "segundos", "muestra"]))
