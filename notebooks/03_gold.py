# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold — modelo dimensional y vistas de KPIs
# MAGIC Constelación de hechos: `fact_service_request`, `fact_weather_daily`, `fact_backlog_snapshot`
# MAGIC con dimensiones compartidas `dim_date`, `dim_borough`, `dim_location`, `dim_agency`, `dim_problem`.

# COMMAND ----------

import os
import sys
from datetime import date, datetime
from zoneinfo import ZoneInfo

sys.path.append(os.path.abspath(".."))

from pipeline import gold

dbutils.widgets.text("catalog", "workspace")
CAT = dbutils.widgets.get("catalog")
S, G = f"{CAT}.nyc311_silver", f"{CAT}.nyc311_gold"

spark.conf.set("spark.sql.session.timeZone", "America/New_York")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {G}")


def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{G}.{name}")
    print(f"{name}: {spark.table(f'{G}.{name}').count():,} filas")

# COMMAND ----------

sr = spark.table(f"{S}.service_request")
population = spark.table(f"{S}.population") if spark.catalog.tableExists(f"{S}.population") \
    else spark.createDataFrame([], "level string, acs_year int, borough string, zcta string, population bigint")

save(gold.build_dim_date(spark, date(2020, 1, 1), date(2027, 12, 31)), "dim_date")
save(gold.build_dim_borough(spark, population), "dim_borough")
dim_borough = spark.table(f"{G}.dim_borough")
save(gold.build_dim_location(sr, population, dim_borough), "dim_location")
save(gold.build_dim_agency(sr), "dim_agency")
save(gold.build_dim_problem(sr), "dim_problem")
save(gold.build_fact_service_request(sr, dim_borough), "fact_service_request")

if spark.catalog.tableExists(f"{S}.weather_daily"):
    save(gold.build_fact_weather_daily(spark.table(f"{S}.weather_daily"), dim_borough), "fact_weather_daily")

# COMMAND ----------

# MAGIC %md ## Snapshot diario del backlog (se reemplaza solo el día de corte)

# COMMAND ----------

snap_date = datetime.now(ZoneInfo("America/New_York")).date()
snap = gold.build_backlog_snapshot(sr, snap_date)
key = int(snap_date.strftime("%Y%m%d"))
if spark.catalog.tableExists(f"{G}.fact_backlog_snapshot"):
    spark.sql(f"DELETE FROM {G}.fact_backlog_snapshot WHERE snapshot_date_key = {key}")
    snap.write.mode("append").saveAsTable(f"{G}.fact_backlog_snapshot")
else:
    snap.write.saveAsTable(f"{G}.fact_backlog_snapshot")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vistas de KPIs (fuente única de verdad)
# MAGIC Los dashboards de Databricks las usan directamente; Power BI replica la fórmula en DAX y
# MAGIC `v_kpi_control_mensual` sirve para el criterio de éxito "diferencia < 1 %".

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {G}.v_kpi_diario AS
SELECT d.date, d.year_month, a.agency, a.agency_name, b.borough,
       COUNT(*)                                                     AS solicitudes_creadas,
       SUM(CASE WHEN f.is_closed THEN 1 ELSE 0 END)                 AS solicitudes_cerradas,
       PERCENTILE_APPROX(f.resolution_hours, 0.5)                   AS mediana_horas_resolucion,
       AVG(CASE WHEN f.closed_within_sla THEN 1.0
                WHEN f.closed_within_sla = false THEN 0.0 END)      AS pct_dentro_plazo,
       AVG(CASE WHEN f.is_overdue THEN 1.0 ELSE 0.0 END)            AS pct_vencidas
FROM {G}.fact_service_request f
JOIN {G}.dim_date d    ON f.created_date_key = d.date_key
JOIN {G}.dim_agency a  ON f.agency_key = a.agency_key
JOIN {G}.dim_borough b ON f.borough_key = b.borough_key
GROUP BY ALL
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {G}.v_kpi_control_mensual AS
SELECT d.year_month,
       COUNT(*)                                                         AS solicitudes,
       ROUND(PERCENTILE(f.resolution_hours, 0.5), 2)                    AS mediana_horas_resolucion,
       ROUND(100 * AVG(CASE WHEN f.closed_within_sla THEN 1.0
                            WHEN f.closed_within_sla = false THEN 0.0 END), 2) AS pct_dentro_plazo,
       ROUND(100 * AVG(CASE WHEN f.is_overdue THEN 1.0 ELSE 0.0 END), 2)  AS pct_vencidas,
       ROUND(1000 * COUNT(*) / MAX(t.poblacion_nyc), 2)                 AS solicitudes_por_1000_hab
FROM {G}.fact_service_request f
JOIN {G}.dim_date d ON f.created_date_key = d.date_key
CROSS JOIN (SELECT SUM(population) AS poblacion_nyc FROM {G}.dim_borough) t
GROUP BY d.year_month
""")
display(spark.table(f"{G}.v_kpi_control_mensual").orderBy("year_month"))
