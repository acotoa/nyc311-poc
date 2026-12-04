"""Modelo dimensional (constelación de hechos) para la capa gold.

Dimensiones:  dim_date, dim_borough, dim_location (ZIP), dim_agency, dim_problem
Hechos:       fact_service_request   (grano: una solicitud 311)
              fact_weather_daily     (grano: borough x día)
              fact_backlog_snapshot  (grano: día de corte x agencia x borough; snapshot periódico)
"""
from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .silver import VALID_BOROUGHS

# Objetivo de servicio (SLA) en horas. El dataset trae fecha de vencimiento en solo ~0,4 %
# de las solicitudes, así que el plazo se mide contra un objetivo fijo, parametrizable.
SLA_HOURS = 168   # 7 días

BOROUGH_KEYS = {b: i + 1 for i, b in enumerate(VALID_BOROUGHS)}   # UNSPECIFIED = 0
MESES = ["Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio", "Julio", "Agosto",
         "Septiembre", "Octubre", "Noviembre", "Diciembre"]
DIAS = ["Domingo", "Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado"]


def date_key(col):
    return F.date_format(col, "yyyyMMdd").cast("int")


def build_dim_date(spark: SparkSession, start: date, end: date) -> DataFrame:
    df = spark.sql(f"SELECT explode(sequence(DATE'{start}', DATE'{end}', INTERVAL 1 DAY)) AS date")
    mes = F.element_at(F.array(*[F.lit(m) for m in MESES]), F.month("date"))
    dia = F.element_at(F.array(*[F.lit(d) for d in DIAS]), F.dayofweek("date"))
    return df.select(
        date_key(F.col("date")).alias("date_key"), "date",
        F.year("date").alias("year"), F.quarter("date").alias("quarter"),
        F.month("date").alias("month"), mes.alias("month_name"),
        F.date_format("date", "yyyy-MM").alias("year_month"),
        F.weekofyear("date").alias("iso_week"), F.dayofweek("date").alias("day_of_week"),
        dia.alias("day_name"), F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


def build_dim_borough(spark: SparkSession, population: DataFrame) -> DataFrame:
    rows = [(0, "UNSPECIFIED")] + [(k, b) for b, k in BOROUGH_KEYS.items()]
    base = spark.createDataFrame(rows, "borough_key int, borough string")
    pop = population.filter("level = 'county'").select("borough", "population", "acs_year")
    return base.join(pop, "borough", "left").select("borough_key", "borough", "population", "acs_year")


def build_dim_location(sr: DataFrame, population: DataFrame, dim_borough: DataFrame) -> DataFrame:
    """Una fila por ZIP. Si un ZIP aparece en varios boroughs se asigna el más frecuente."""
    counts = (sr.filter("incident_zip IS NOT NULL").groupBy("incident_zip", "borough").count())
    top = (counts.withColumn("_rn", F.row_number().over(
        Window.partitionBy("incident_zip").orderBy(F.col("count").desc())))
        .filter("_rn = 1").drop("_rn", "count"))
    zpop = population.filter("level = 'zcta'").select(
        F.col("zcta").alias("incident_zip"), F.col("population").alias("zip_population"))
    unknown = sr.sparkSession.createDataFrame([("00000", "UNSPECIFIED")], "incident_zip string, borough string")
    return (top.unionByName(unknown)
            .join(dim_borough.select("borough", "borough_key"), "borough", "left")
            .join(zpop, "incident_zip", "left")
            .select(F.col("incident_zip").cast("int").alias("location_key"),
                    F.col("incident_zip").alias("zip_code"), "borough_key", "borough", "zip_population"))


def build_dim_agency(sr: DataFrame) -> DataFrame:
    return (sr.groupBy("agency").agg(F.max("agency_name").alias("agency_name"))
              .select(F.xxhash64("agency").alias("agency_key"), "agency", "agency_name"))


def build_dim_problem(sr: DataFrame) -> DataFrame:
    return (sr.select("problem", "problem_detail").dropDuplicates()
              .select(F.xxhash64("problem", "problem_detail").alias("problem_key"),
                      F.coalesce("problem", F.lit("(sin dato)")).alias("problem"),
                      F.coalesce("problem_detail", F.lit("(sin dato)")).alias("problem_detail")))


def build_fact_service_request(sr: DataFrame, dim_borough: DataFrame,
                               sla_hours: int = SLA_HOURS) -> DataFrame:
    age_h = (F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("created_ts")) / 3600.0
    within_sla = F.when(F.col("resolution_hours").isNotNull(), F.col("resolution_hours") <= sla_hours)
    overdue = (F.coalesce(F.col("resolution_hours") > sla_hours, F.lit(False)) |
               (~F.col("is_closed") & (age_h > sla_hours)))
    return (sr.join(dim_borough.select("borough", "borough_key"), "borough", "left")
              .select(
                  "unique_key",
                  date_key(F.col("created_ts")).alias("created_date_key"),
                  date_key(F.col("closed_ts")).alias("closed_date_key"),
                  F.xxhash64("agency").alias("agency_key"),
                  F.xxhash64("problem", "problem_detail").alias("problem_key"),
                  F.coalesce(F.col("incident_zip"), F.lit("00000")).cast("int").alias("location_key"),
                  "borough_key", "status", "channel",
                  "created_ts", "closed_ts", "due_ts",
                  F.hour("created_ts").alias("created_hour"),
                  "resolution_hours", "is_closed", "closed_within_due",
                  within_sla.alias("closed_within_sla"),
                  overdue.alias("is_overdue"),
                  "latitude", "longitude",
              ))


def build_fact_weather_daily(weather: DataFrame, dim_borough: DataFrame) -> DataFrame:
    return (weather.join(dim_borough.select("borough", "borough_key"), "borough")
                   .select(date_key(F.col("date")).alias("date_key"), "borough_key",
                           "temp_max_c", "temp_min_c", "precip_mm", "snow_cm", "origin"))


def build_backlog_snapshot(sr: DataFrame, snapshot_date: date, sla_hours: int = SLA_HOURS) -> DataFrame:
    """Foto del backlog al cierre del día: solicitudes abiertas y vencidas por agencia y borough."""
    cut = F.lit(f"{snapshot_date} 23:59:59").cast("timestamp")
    open_at_cut = (F.col("created_ts") <= cut) & (F.col("closed_ts").isNull() | (F.col("closed_ts") > cut))
    return (sr.filter(open_at_cut)
              .groupBy("agency", "borough")
              .agg(F.count(F.lit(1)).alias("open_requests"),
                   F.sum(F.when((F.unix_timestamp(cut) - F.unix_timestamp("created_ts")) / 3600.0 > sla_hours, 1)
                         .otherwise(0)).alias("overdue_requests"),
                   F.avg((F.unix_timestamp(cut) - F.unix_timestamp("created_ts")) / 86400.0)
                    .alias("avg_age_days"))
              .select(F.lit(int(snapshot_date.strftime("%Y%m%d"))).alias("snapshot_date_key"),
                      F.xxhash64("agency").alias("agency_key"),
                      F.coalesce(F.element_at(F.create_map(*[x for b, k in BOROUGH_KEYS.items()
                                                              for x in (F.lit(b), F.lit(k))]),
                                              F.col("borough")), F.lit(0)).alias("borough_key"),
                      "open_requests", "overdue_requests",
                      F.round("avg_age_days", 2).alias("avg_age_days")))
