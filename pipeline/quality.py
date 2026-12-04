"""Chequeos de calidad de datos. Cada chequeo devuelve filas fallidas, total y estado
(PASS / WARN / FAIL) según umbrales en %. El resultado se guarda en nyc311_ops.dq_results."""
from datetime import datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# (nombre, expresión que marca la fila como fallida, umbral WARN %, umbral FAIL %)
SERVICE_REQUEST_CHECKS = [
    ("unique_key_no_nulo", "unique_key IS NULL", 0.0, 0.0),
    ("created_ts_no_nulo", "created_ts IS NULL", 0.0, 0.1),
    ("cierre_antes_de_creacion", "dq_closed_before_created", 0.5, 2.0),
    ("cerrado_sin_fecha_cierre", "dq_closed_without_date", 1.0, 5.0),
    ("borough_no_especificado", "dq_missing_borough", 2.0, 10.0),
    ("zip_faltante", "dq_missing_zip", 5.0, 20.0),
    ("sin_coordenadas", "dq_missing_geo", 5.0, 20.0),
    ("fecha_creacion_futura", "created_ts > current_timestamp()", 0.0, 0.1),
]


def _status(pct: float, warn: float, fail: float) -> str:
    if pct > fail:
        return "FAIL"
    if pct > warn:
        return "WARN"
    return "PASS"


def run_checks(df: DataFrame, table: str, checks=SERVICE_REQUEST_CHECKS, run_id: str | None = None):
    """Calcula todos los chequeos en una sola pasada. Devuelve lista de dicts."""
    aggs = [F.count(F.lit(1)).alias("_total")] + [
        F.sum(F.when(F.expr(expr), 1).otherwise(0)).alias(name) for name, expr, _, _ in checks
    ]
    row = df.agg(*aggs).collect()[0]
    total = row["_total"] or 0
    now = datetime.now(timezone.utc)
    out = []
    for name, _, warn, fail in checks:
        failed = row[name] or 0
        pct = round(100.0 * failed / total, 4) if total else 0.0
        out.append({
            "run_id": run_id, "checked_at": now, "table_name": table, "check_name": name,
            "failed_rows": int(failed), "total_rows": int(total), "failed_pct": pct,
            "warn_threshold_pct": warn, "fail_threshold_pct": fail,
            "status": _status(pct, warn, fail),
        })
    return out
