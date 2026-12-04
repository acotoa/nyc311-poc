# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver — limpieza, deduplicación y calidad
# MAGIC - `service_request`: MERGE incremental por `unique_key` (gana la versión más reciente).
# MAGIC - `weather_daily` y `population`: reconstrucción completa (tablas pequeñas).
# MAGIC - Chequeos de calidad → `nyc311_ops.dq_results`.

# COMMAND ----------

import os
import sys
import uuid

sys.path.append(os.path.abspath(".."))          # raíz del repo (módulo pipeline/)

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from pipeline import quality, silver

dbutils.widgets.text("catalog", "workspace")
CAT = dbutils.widgets.get("catalog")
B, S, OPS = f"{CAT}.nyc311_bronze", f"{CAT}.nyc311_silver", f"{CAT}.nyc311_ops"
RUN_ID = uuid.uuid4().hex[:12]

spark.conf.set("spark.sql.session.timeZone", "America/New_York")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {S}")

# COMMAND ----------

# MAGIC %md ## Solicitudes 311 (incremental)

# COMMAND ----------

target = f"{S}.service_request"
bronze = spark.table(f"{B}.service_request_raw")

if spark.catalog.tableExists(target):
    last = spark.table(target).agg(F.max("_ingested_at")).first()[0]
    batch = bronze.filter(F.col("_ingested_at") > F.lit(last)) if last else bronze
else:
    batch = bronze

clean = silver.clean_service_requests(batch)
n_batch = clean.count()

if not spark.catalog.tableExists(target):
    clean.write.option("delta.enableChangeDataFeed", "true").saveAsTable(target)
elif n_batch:
    (DeltaTable.forName(spark, target).alias("t")
        .merge(clean.alias("s"), "t.unique_key = s.unique_key")
        .whenMatchedUpdateAll(condition="s.source_updated_ts >= t.source_updated_ts")
        .whenNotMatchedInsertAll()
        .execute())
print(f"service_request: {n_batch} filas procesadas en este lote")

# COMMAND ----------

# MAGIC %md ## Clima y población (reconstrucción completa)

# COMMAND ----------

if spark.catalog.tableExists(f"{B}.weather_raw"):
    (silver.clean_weather(spark.table(f"{B}.weather_raw"))
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}.weather_daily"))

if spark.catalog.tableExists(f"{B}.population_raw"):
    (silver.clean_population(spark.table(f"{B}.population_raw"))
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}.population"))

# COMMAND ----------

# MAGIC %md ## Calidad de datos

# COMMAND ----------

results = quality.run_checks(spark.table(target), target, run_id=RUN_ID)
dq = spark.createDataFrame(results)
dq.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{OPS}.dq_results")
display(dq.select("check_name", "failed_rows", "total_rows", "failed_pct", "status"))

fails = [r["check_name"] for r in results if r["status"] == "FAIL"]
if fails:
    print(f"ATENCIÓN: chequeos en FAIL: {fails} (se reporta en el monitoreo; no detiene la carga)")
