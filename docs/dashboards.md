# Guía de dashboards

> **Plazo (SLA):** como solo ~0,4 % de las solicitudes trae fecha de vencimiento, "dentro del plazo" y "vencida" se miden contra un objetivo fijo de **7 días (168 h)** desde la creación (`SLA_HOURS` en `pipeline/gold.py`). Columnas: `closed_within_sla`, `is_overdue`.

Catálogo: `workspace` · Schema: `nyc311_gold`. Ajusta si usaste otro catálogo.

---

## 1. Dashboard operativo — Databricks AI/BI

**Ya viene como código:** `dashboards/nyc311_operativo.lvdash.json` se despliega con `databricks bundle deploy`
(aparece como «[dev <usuario>] NYC 311 — Operación diaria») y la tarea `dashboard` del Job lo refresca en cada
corrida. Contiene: filtros de agencia y borough, horas desde el último dato, 4 tarjetas (backlog, vencidas,
creadas y cerradas ayer), backlog por tipo de problema, creadas vs. cerradas (60 días), K2 mensual (meses
cerrados), backlog por borough y tabla de vencidas.

Las consultas de abajo quedan como referencia, por si prefieres armarlo a mano.

**ds_tarjetas** → 4 visuales tipo *Counter*
```sql
SELECT a.agency, b.borough,
       COUNT_IF(NOT f.is_closed)                                   AS backlog_abierto,
       COUNT_IF(NOT f.is_closed AND f.is_overdue)                    AS vencidas_abiertas,
       COUNT_IF(f.created_date_key = CAST(date_format(date_sub(current_date(), 1), 'yyyyMMdd') AS INT)) AS creadas_ayer,
       COUNT_IF(f.closed_date_key  = CAST(date_format(date_sub(current_date(), 1), 'yyyyMMdd') AS INT)) AS cerradas_ayer
FROM workspace.nyc311_gold.fact_service_request f
JOIN workspace.nyc311_gold.dim_agency a  USING (agency_key)
JOIN workspace.nyc311_gold.dim_borough b USING (borough_key)
GROUP BY ALL
```

**ds_backlog_problema** → *Bar* horizontal, Y = problem, X = SUM(abiertas), orden descendente, top 10
```sql
SELECT a.agency, b.borough, p.problem, COUNT(*) AS abiertas
FROM workspace.nyc311_gold.fact_service_request f
JOIN workspace.nyc311_gold.dim_agency a  USING (agency_key)
JOIN workspace.nyc311_gold.dim_borough b USING (borough_key)
JOIN workspace.nyc311_gold.dim_problem p USING (problem_key)
WHERE NOT f.is_closed
GROUP BY ALL
```

**ds_mapa** → *Point map* (lat/long), color = vencida
```sql
SELECT a.agency, b.borough, p.problem, f.latitude, f.longitude,
       CASE WHEN f.is_overdue THEN 'Vencida (> 7 días)' ELSE 'En plazo' END AS estado_plazo
FROM workspace.nyc311_gold.fact_service_request f
JOIN workspace.nyc311_gold.dim_agency a  USING (agency_key)
JOIN workspace.nyc311_gold.dim_borough b USING (borough_key)
JOIN workspace.nyc311_gold.dim_problem p USING (problem_key)
WHERE NOT f.is_closed AND f.latitude IS NOT NULL
LIMIT 50000
```

**ds_vencidas_detalle** → *Table*
```sql
SELECT f.unique_key AS solicitud, a.agency, b.borough, p.problem, p.problem_detail,
       f.created_ts AS creada,
       ROUND((unix_timestamp(current_timestamp()) - unix_timestamp(f.created_ts)) / 86400, 1) AS dias_abierta
FROM workspace.nyc311_gold.fact_service_request f
JOIN workspace.nyc311_gold.dim_agency a  USING (agency_key)
JOIN workspace.nyc311_gold.dim_borough b USING (borough_key)
JOIN workspace.nyc311_gold.dim_problem p USING (problem_key)
WHERE NOT f.is_closed AND f.is_overdue
ORDER BY dias_abierta DESC
LIMIT 500
```

**ds_tendencia_diaria** → *Line*, X = date, Y = SUM(solicitudes_creadas) y SUM(solicitudes_cerradas)
```sql
SELECT * FROM workspace.nyc311_gold.v_kpi_diario
WHERE date >= date_sub(current_date(), 60)
```

**ds_frescura** → *Counter* en el encabezado ("Datos al: …")
```sql
SELECT MAX(created_ts) AS ultimo_dato FROM workspace.nyc311_gold.fact_service_request
```

**Filtros globales** (*Add filter*): `agency`, `borough`, `problem` — en cada filtro marca todos los datasets que tengan ese campo.
**Programar:** *Schedule → Add schedule* diario 06:30 + suscripción por correo (evidencia de refresco automático).

---

## 2. Dashboard estratégico — Power BI Desktop

### Conexión
*Obtener datos → Azure Databricks* → Server hostname y HTTP path (SQL Warehouses → tu warehouse → Connection details) → **DirectQuery** → Token de acceso personal.
Carga: `fact_service_request`, `fact_backlog_snapshot`, `fact_weather_daily`, `dim_date`, `dim_agency`, `dim_problem`, `dim_location`, `dim_borough`.

### Relaciones (vista Modelo) — todas 1:* y filtro de un solo sentido
| Desde (1) | Hacia (*) |
|---|---|
| dim_date[date_key] | fact_service_request[created_date_key] |
| dim_date[date_key] | fact_weather_daily[date_key] |
| dim_date[date_key] | fact_backlog_snapshot[snapshot_date_key] |
| dim_agency[agency_key] | fact_service_request[agency_key] y fact_backlog_snapshot[agency_key] |
| dim_problem[problem_key] | fact_service_request[problem_key] |
| dim_location[location_key] | fact_service_request[location_key] |
| dim_borough[borough_key] | fact_service_request, fact_weather_daily, fact_backlog_snapshot |

Marca `dim_date` como tabla de fechas (columna `date`).

### Medidas DAX (tabla `Medidas`)
```DAX
Solicitudes = COUNTROWS ( fact_service_request )

K1 Mediana horas resolución =
    MEDIANX ( FILTER ( fact_service_request, NOT ISBLANK ( fact_service_request[resolution_hours] ) ),
              fact_service_request[resolution_hours] )

K2 % dentro del plazo =
    DIVIDE (
        CALCULATE ( [Solicitudes], fact_service_request[closed_within_sla] = TRUE () ),
        CALCULATE ( [Solicitudes], NOT ISBLANK ( fact_service_request[closed_within_sla] ) ) )

K3 Backlog abierto =
    VAR ultimoCorte = MAX ( fact_backlog_snapshot[snapshot_date_key] )
    RETURN CALCULATE ( SUM ( fact_backlog_snapshot[open_requests] ),
                       fact_backlog_snapshot[snapshot_date_key] = ultimoCorte )

K4 % vencidas =
    DIVIDE ( CALCULATE ( [Solicitudes], fact_service_request[is_overdue] = TRUE () ), [Solicitudes] )

K5 Solicitudes por 1.000 hab =
    DIVIDE ( [Solicitudes], SUM ( dim_borough[population] ) ) * 1000

Cobertura de vencimiento =
    DIVIDE ( CALCULATE ( [Solicitudes], NOT ISBLANK ( fact_service_request[due_ts] ) ), [Solicitudes] )

K2 mes anterior = CALCULATE ( [K2 % dentro del plazo], DATEADD ( dim_date[date], -1, MONTH ) )
K2 variación = [K2 % dentro del plazo] - [K2 mes anterior]
```
Formato: K2, K4 y Cobertura en %, K1 con 1 decimal.

> En DirectQuery, `MEDIANX` puede ser lenta sobre millones de filas. Si una tarjeta tarda >5 s, filtra el reporte a los últimos 24 meses (ya lo están) o cambia `fact_service_request` a modo **Dual/Importación**.

### Página 1 «Desempeño»
- 4 tarjetas: K1, K2 (con K2 variación), K4, K5.
- Gráfico de líneas: eje X `dim_date[year_month]`, valores K1 y K2 (eje secundario).
- Barras horizontales: `dim_agency[agency]` × K2, línea constante de meta 80 %, top 10 agencias por solicitudes.
- Barras: `dim_borough[borough]` × K5 (excluye UNSPECIFIED con filtro de visual).
- Segmentadores: `dim_date[year_month]`, `dim_agency[agency]`.

### Página 2 «Clima»
- Dispersión: X = promedio `fact_weather_daily[temp_max_c]`, Y = [Solicitudes], detalle = `dim_date[date]`.

### Seguridad por filas (RLS) — muestra de integración
*Modelado → Administrar roles → Nuevo*:
- Rol `DSNY`: tabla `dim_agency`, filtro `[agency] = "DSNY"`
- Rol `NYPD`: `[agency] = "NYPD"` (y así para las que quieras mostrar)

Prueba: *Modelado → Ver como → DSNY* → captura de pantalla (evidencia).
En producción el rol sería dinámico: tabla de mapeo usuario→agencia y `[email] = USERPRINCIPALNAME()`.

Guarda el archivo como `powerbi/nyc311_estrategico.pbix`.

---

## 3. Validación cruzada (criterio C3: diferencia < 1 %)

En Databricks SQL:
```sql
SELECT * FROM workspace.nyc311_gold.v_kpi_control_mensual ORDER BY year_month DESC LIMIT 3;
```
En Power BI: tabla con `dim_date[year_month]`, [Solicitudes], [K1 Mediana horas resolución], [K2 % dentro del plazo].
En el dashboard de Databricks: el mismo mes con el filtro de fecha.

Anota los tres valores de un mismo mes y calcula `|valor − control| / control`. Captura las tres pantallas.

> La vista de control usa la mediana exacta (`PERCENTILE`) y el dashboard diario la aproximada (`PERCENTILE_APPROX`); compara K1 contra la vista de control.

---

## 4. Evidencias para el documento (checklist)
- [ ] Captura del dashboard operativo con filtros aplicados
- [ ] Captura del dashboard Power BI página 1 y 2
- [ ] Captura de «Ver como rol» (RLS)
- [ ] Captura de la corrida del Job en Databricks (4 tareas verdes)
- [ ] Captura de GitHub Actions (corrida programada)
- [ ] `SELECT * FROM workspace.nyc311_ops.load_log ORDER BY started_at DESC` (captura)
- [ ] `SELECT check_name, failed_pct, status FROM workspace.nyc311_ops.dq_results ORDER BY checked_at DESC LIMIT 8` (captura)
- [ ] Correo de alerta del Job (si se disparó) o captura de `health_log`
- [ ] Tiempo de carga de cada dashboard (cronómetro, 5 intentos)
- [ ] Tiempo del usuario de prueba respondiendo las 3 preguntas
