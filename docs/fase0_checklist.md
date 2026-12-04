# Fase 0 — Factibilidad (checklist)

| # | Prueba | Cómo | Resultado | Decisión |
|---|---|---|---|---|
| 1 | Databricks puede salir a internet | Importar y correr `notebooks/00_prueba_conectividad.py` | ☐ OK ☐ Bloqueado | Si OK: la ingesta puede correr también como Job de Databricks. Si no: GitHub Actions (por defecto). |
| 2 | Schema y Volume creados | Mismo notebook (celda 1) | ☐ | — |
| 3 | PAT de Databricks generado | User Settings → Developer → Access tokens | ☐ | Se guarda como secret `DATABRICKS_TOKEN` |
| 4 | GitHub Actions sube al Volume | Run workflow: `weather` / `incremental` | ☐ | Confirma la ruta de ingesta |
| 5 | Muestra real del 311 | Run workflow: `nyc311` / `backfill` / 2026-11-01 → 2026-11-08 | ☐ | Revisar nulos en `closed_date`, `due_date`, `borough` |
| 6 | Power BI ↔ SQL Warehouse | Get Data → Azure Databricks → DirectQuery (host + HTTP path del warehouse) | ☐ | Confirma el dashboard estratégico |

Hallazgos (para la evaluación de calidad de fuentes y la matriz de riesgos):
-
