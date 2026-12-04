# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Monitoreo — frescura, cargas y calidad
# MAGIC Registra el estado en `nyc311_ops.health_log`. Si algo está mal, **el notebook falla a propósito**
# MAGIC y el Job envía la alerta por correo (muestra de integración: alerta automática).

# COMMAND ----------

from datetime import datetime, timezone

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("max_horas_sin_datos", "48")
CAT = dbutils.widgets.get("catalog")
MAX_H = float(dbutils.widgets.get("max_horas_sin_datos"))
OPS, S = f"{CAT}.nyc311_ops", f"{CAT}.nyc311_silver"
spark.conf.set("spark.sql.session.timeZone", "America/New_York")

# COMMAND ----------

problems = []

# 1) Frescura: horas desde la última solicitud creada
fresh = spark.sql(f"""
  SELECT MAX(created_ts) AS ultimo_dato,
         (unix_timestamp(current_timestamp()) - unix_timestamp(MAX(created_ts))) / 3600 AS horas
  FROM {S}.service_request""").first()
if fresh.horas is None:
    problems.append("No hay datos en silver.service_request")
elif fresh.horas > MAX_H:
    problems.append(f"Datos desactualizados: {fresh.horas:.1f} h desde el último registro")

# 2) Última corrida de cada fuente diaria
last_runs = spark.sql(f"""
  SELECT source, status, started_at, error FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY source ORDER BY started_at DESC) rn
    FROM {OPS}.load_log WHERE source IN ('nyc311', 'weather')) WHERE rn = 1""").collect()
for r in last_runs:
    if r.status != "SUCCESS":
        problems.append(f"Última carga de {r.source} en {r.status}: {r.error}")

# 3) Calidad: chequeos en FAIL de la última corrida
dq_fail = spark.sql(f"""
  SELECT check_name, failed_pct FROM {OPS}.dq_results
  WHERE run_id = (SELECT run_id FROM {OPS}.dq_results ORDER BY checked_at DESC LIMIT 1)
    AND status = 'FAIL'""").collect()
problems += [f"Calidad FAIL: {r.check_name} ({r.failed_pct} %)" for r in dq_fail]

# COMMAND ----------

health = spark.createDataFrame([{
    "checked_at": datetime.now(timezone.utc),
    "ultimo_dato": fresh.ultimo_dato,
    "horas_desde_ultimo_dato": float(fresh.horas or -1),
    "estado": "ALERTA" if problems else "OK",
    "detalle": " | ".join(problems) or None,
}], "checked_at timestamp, ultimo_dato timestamp, horas_desde_ultimo_dato double, estado string, detalle string")
health.write.mode("append").saveAsTable(f"{OPS}.health_log")
display(health)

if problems:
    raise Exception("Monitoreo NYC 311 — " + " | ".join(problems))
