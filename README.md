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
