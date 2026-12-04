# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze — aterrizaje → tablas Delta (Auto Loader)
# MAGIC Lee de forma incremental los archivos `json.gz` que deja la ingesta en el Volume y los agrega
# MAGIC a tablas bronze sin transformar (todo como texto) + metadatos de carga.
# MAGIC También consolida los manifiestos en `nyc311_ops.load_log` (bitácora de cargas).

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
CAT = dbutils.widgets.get("catalog")
RAW = f"/Volumes/{CAT}/nyc311_landing/raw"
CHK = f"/Volumes/{CAT}/nyc311_ops/checkpoints"

spark.conf.set("spark.sql.session.timeZone", "America/New_York")
for s in ["nyc311_bronze", "nyc311_ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CAT}.{s}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.nyc311_ops.checkpoints")

# COMMAND ----------

from pyspark.sql import functions as F


def load_bronze(source: str, table: str):
    path = f"{RAW}/{source}/"
    try:
        entries = dbutils.fs.ls(path)
    except Exception:          # la carpeta aún no existe
        entries = []
    if not any(f.name.startswith("ingest_date=") for f in entries):
        print(f"{source}: sin archivos, se omite")
        return
    df = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "json")
          .option("cloudFiles.schemaLocation", f"{CHK}/{source}/schema")
          .option("cloudFiles.inferColumnTypes", "false")      # bronze = texto tal cual llega
          .load(path))
    if ":updated_at" in df.columns:
        df = df.withColumnRenamed(":updated_at", "_updated_at")
    (df.withColumn("_source_file", F.col("_metadata.file_path"))
       .withColumn("_ingested_at", F.current_timestamp())
       .writeStream
       .option("checkpointLocation", f"{CHK}/{source}/checkpoint")
       .option("mergeSchema", "true")
       .trigger(availableNow=True)
       .toTable(f"{CAT}.nyc311_bronze.{table}")
       .awaitTermination())
    print(f"{source}: OK -> {CAT}.nyc311_bronze.{table}")


load_bronze("nyc311", "service_request_raw")
load_bronze("weather", "weather_raw")
load_bronze("census", "population_raw")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bitácora de cargas (muestra de soporte)
# MAGIC Los manifiestos son la fuente de verdad; la tabla se reconstruye completa (es pequeña e idempotente).

# COMMAND ----------

manifests = spark.read.option("multiLine", "true").json(f"{RAW}/_manifests/*/*.json")
for c in ["error", "watermark", "files", "rows"]:
    if c not in manifests.columns:
        manifests = manifests.withColumn(c, F.lit(None).cast("string"))

load_log = manifests.select(
    "run_id", "source", "mode", "status",
    F.col("rows").cast("bigint").alias("rows"),
    F.col("files").cast("int").alias("files"),
    F.col("duration_s").cast("double").alias("duration_s"),
    F.to_timestamp("started_at").alias("started_at"),
    F.to_timestamp("finished_at").alias("finished_at"),
    F.col("watermark").cast("string").alias("watermark"),
    F.col("error").cast("string").alias("error"),
)
load_log.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CAT}.nyc311_ops.load_log")
display(spark.table(f"{CAT}.nyc311_ops.load_log").orderBy(F.desc("started_at")).limit(20))
