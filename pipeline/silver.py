"""Transformaciones bronze -> silver (funciones puras de PySpark, probadas en tests/)."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

VALID_BOROUGHS = ["MANHATTAN", "BROOKLYN", "QUEENS", "BRONX", "STATEN ISLAND"]


def _ts(col: str):
    # Socrata entrega "2026-11-01T00:12:34.000" (hora local de NYC, sin zona).
    return F.to_timestamp(F.col(col))


def dedupe_latest(df: DataFrame, key: str, order_cols: list[str]) -> DataFrame:
    w = Window.partitionBy(key).orderBy(*[F.col(c).desc_nulls_last() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def clean_service_requests(bronze: DataFrame) -> DataFrame:
    """Tipado, normalización, derivados y banderas de calidad. Una fila por unique_key
    (la versión más reciente según :updated_at)."""
    df = dedupe_latest(bronze, "unique_key", ["_updated_at", "_ingested_at"])
    borough = F.upper(F.trim(F.col("borough")))
    zip5 = F.regexp_extract(F.col("incident_zip"), r"^(\d{5})", 1)

    df = df.select(
        F.col("unique_key").cast("bigint").alias("unique_key"),
        _ts("created_date").alias("created_ts"),
        _ts("closed_date").alias("closed_ts"),
        _ts("due_date").alias("due_ts"),
        _ts("resolution_action_updated_date").alias("resolution_updated_ts"),
        F.upper(F.trim("agency")).alias("agency"),
        F.trim("agency_name").alias("agency_name"),
        F.trim("complaint_type").alias("problem"),          # etiqueta pública: "Problem"
        F.trim("descriptor").alias("problem_detail"),       # etiqueta pública: "Problem Detail"
        F.trim("location_type").alias("location_type"),
        F.initcap(F.trim("status")).alias("status"),
        F.when(zip5 != "", zip5).alias("incident_zip"),
        F.when(borough.isin(VALID_BOROUGHS), borough).otherwise(F.lit("UNSPECIFIED")).alias("borough"),
        F.trim("community_board").alias("community_board"),
        F.trim("council_district").alias("council_district"),
        F.upper(F.trim("open_data_channel_type")).alias("channel"),
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        F.to_timestamp("_updated_at").alias("source_updated_ts"),
        F.col("_ingested_at"),
    )

    closed_ok = F.col("closed_ts").isNotNull() & (F.col("closed_ts") >= F.col("created_ts"))
    return (
        df.withColumn("is_closed", F.col("status") == "Closed")
          .withColumn("resolution_hours", F.when(
              closed_ok, (F.unix_timestamp("closed_ts") - F.unix_timestamp("created_ts")) / 3600.0))
          .withColumn("closed_within_due", F.when(
              closed_ok & F.col("due_ts").isNotNull(), F.col("closed_ts") <= F.col("due_ts")))
          # Banderas de calidad (no se borran filas: se marcan y se miden).
          .withColumn("dq_closed_before_created",
                      F.coalesce(F.col("closed_ts") < F.col("created_ts"), F.lit(False)))
          .withColumn("dq_missing_borough", F.col("borough") == "UNSPECIFIED")
          .withColumn("dq_missing_zip", F.col("incident_zip").isNull())
          .withColumn("dq_missing_geo", F.col("latitude").isNull() | F.col("longitude").isNull())
          .withColumn("dq_closed_without_date", F.col("is_closed") & F.col("closed_ts").isNull())
    )


def clean_weather(bronze: DataFrame) -> DataFrame:
    """Una fila por (borough, fecha). Gana el dato de archivo (ERA5) sobre el de pronóstico;
    entre iguales, el más reciente."""
    df = bronze.withColumn("_origin_rank", F.when(F.col("origin") == "archive", 0).otherwise(1))
    w = Window.partitionBy("borough", "date").orderBy(F.col("_origin_rank"), F.col("_ingested_at").desc())
    return (
        df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
          .select(
              F.upper("borough").alias("borough"),
              F.to_date("date").alias("date"),
              F.col("temperature_2m_max").cast("double").alias("temp_max_c"),
              F.col("temperature_2m_min").cast("double").alias("temp_min_c"),
              F.col("precipitation_sum").cast("double").alias("precip_mm"),
              F.col("snowfall_sum").cast("double").alias("snow_cm"),
              F.col("origin"),
          )
    )


def clean_population(bronze: DataFrame) -> DataFrame:
    """Último año ACS disponible, por nivel (county / zcta)."""
    latest = bronze.groupBy("level").agg(F.max(F.col("acs_year").cast("int")).alias("acs_year"))
    df = bronze.withColumn("acs_year", F.col("acs_year").cast("int")).join(latest, ["level", "acs_year"])
    return df.select(
        "level", "acs_year",
        F.col("borough"),
        F.col("zcta"),
        F.col("B01003_001E").cast("bigint").alias("population"),
    ).dropDuplicates(["level", "acs_year", "borough", "zcta"])
