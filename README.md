# NYC 311 — Sistema de visualización (POC)

Proyecto final SINT-205 · Técnicas Avanzadas de Visualización de Datos (Cenfotec).
Modalidad C (datos abiertos).

## Arquitectura

```
GitHub Actions (cron diario)            Databricks Free Edition                         Visualización
 ├─ 311 API (Socrata, incremental) ─►  Volume landing ─► bronze ─► silver ─► gold ─► AI/BI dashboard (operativo)
 ├─ Clima (Open-Meteo)             ─►     │                                  │     ─► Power BI Desktop, DirectQuery (estratégico, RLS)
 └─ Población (Census ACS, anual)  ─►     └─ _manifests ─► nyc311_ops.load_log ─► chequeos de calidad / alertas
```

## Fuentes

| Fuente | Origen | Licencia / términos | Frecuencia | Modo |
|---|---|---|---|---|
| 311 Service Requests 2020–presente (`erm2-nwe9`) | NYC Open Data (Socrata) | Términos de uso de NYC Open Data | Diaria | Incremental por `:updated_at` |
| Clima diario por borough | Open-Meteo (archivo ERA5 + pronóstico) | CC BY 4.0 | Diaria | Últimos 7 días |
| Población (B01003) por condado y ZCTA | US Census Bureau, ACS 5 años | Dominio público | Anual | Completo |

## Estructura

```
ingestion/        ingesta en Python (CLI: python -m ingestion.run)
notebooks/        notebooks de Databricks (formato fuente .py)
tests/            pruebas unitarias sin red
.github/workflows ingesta programada
docs/             entregables y evidencias
```

## Uso local

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python -m pytest -q
python -m ingestion.run --source weather --mode incremental        # escribe en ./data/landing
```

## Configuración en GitHub

> Primer paso: mueve `ci/ingest.yml` a `.github/workflows/ingest.yml`.


Secrets: `DATABRICKS_HOST`, `DATABRICKS_TOKEN` (PAT), opcionales `SOCRATA_APP_TOKEN`, `CENSUS_API_KEY`.
Variables: `VOLUME_ROOT` (por defecto `/Volumes/workspace/nyc311_landing/raw`), `DATABRICKS_JOB_ID` (Fase 1).

Carga inicial (manual, desde *Actions → ingesta-diaria → Run workflow*):
1. `census` / `backfill`
2. `weather` / `backfill` / start `2024-12-01` / end `2026-11-30`
3. `nyc311` / `backfill` / start `2024-12-01` / end `2026-12-01`

Después, el cron corre 311 y clima en modo incremental todos los días.

## Bitácora de cargas

Cada corrida escribe `_manifests/<fuente>/<run_id>.json` con estado, filas, archivos, duración, watermark y error.
Databricks los consolida en `nyc311_ops.load_log` (muestra de soporte de la POC).

## Transformación en Databricks (Fase 1)

```
notebooks/01_bronze.py     Auto Loader: Volume -> nyc311_bronze.*  + nyc311_ops.load_log
notebooks/02_silver.py     limpieza, MERGE incremental, chequeos -> nyc311_silver.* + nyc311_ops.dq_results
notebooks/03_gold.py       modelo dimensional + vistas de KPIs -> nyc311_gold.*
notebooks/04_monitoreo.py  frescura, cargas y calidad -> nyc311_ops.health_log (falla = alerta por correo)
pipeline/                  transformaciones puras de PySpark (probadas en tests/test_pipeline.py)
dashboards/                dashboard operativo como código (.lvdash.json) y su generador
databricks.yml             Job de 5 tareas + dashboard como código (Databricks Asset Bundle)
```

### Modelo gold (constelación de hechos)

| Tabla | Grano | Llaves |
|---|---|---|
| `fact_service_request` | 1 solicitud 311 | created/closed_date_key, agency_key, problem_key, location_key, borough_key |
| `fact_weather_daily` | borough × día | date_key, borough_key |
| `fact_backlog_snapshot` | día de corte × agencia × borough | snapshot_date_key, agency_key, borough_key |
| `dim_date`, `dim_borough`, `dim_location`, `dim_agency`, `dim_problem` | — | — |

Vistas: `v_kpi_diario` (dashboards) y `v_kpi_control_mensual` (cálculo de control para validar Power BI).

Plazo (SLA): solo ~0,4 % de las solicitudes trae fecha de vencimiento, así que "dentro del plazo" y
"vencida" se miden contra un objetivo fijo de 7 días (`SLA_HOURS` en `pipeline/gold.py`).

### Job y dashboard

```
bronze -> silver -> gold -> dashboard   (refresca "NYC 311 — Operación diaria")
                        \-> monitoreo   (falla a propósito si hay problemas -> correo)
```

El dashboard vive en `dashboards/nyc311_operativo.lvdash.json` (7 datasets, 13 widgets) y se despliega con el
bundle. Para cambiarlo: edita `dashboards/make_dashboard.py` y regenera con
`python dashboards/make_dashboard.py dashboards/nyc311_operativo.lvdash.json`, o edítalo en la interfaz y
tráelo de vuelta con `databricks bundle generate dashboard --existing-id <id>`.

La SQL warehouse se busca por nombre (`Serverless Starter Warehouse`, la de Free Edition). Si la tuya se llama
distinto: `databricks bundle deploy --var="warehouse_id=<id>"`.

### Desplegar el Job

Opción A — CLI (recomendada):
```bash
databricks bundle validate
databricks bundle deploy        # crea el job "[dev <usuario>] nyc311-transform" y el dashboard
databricks bundle run nyc311_transform
```
Opción B — UI: *Workspace → Create → Git folder* con este repo, luego *Jobs → Create job* con las
4 tareas de notebook en orden (bronze → silver → gold → monitoreo) más una tarea de tipo *Dashboard*
después de gold, cómputo serverless y notificación por correo en fallo.

Después, guarda el ID del job como variable `DATABRICKS_JOB_ID` en GitHub: la ingesta diaria lo dispara al terminar.
