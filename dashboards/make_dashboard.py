"""Genera dashboards/nyc311_operativo.lvdash.json (Databricks AI/BI)."""
import json, sys

G = "workspace.nyc311_gold"
J = f"""FROM {G}.fact_service_request f
JOIN {G}.dim_agency a USING (agency_key)
JOIN {G}.dim_borough b USING (borough_key)"""

def ds(name, title, sql):
    return {"name": name, "displayName": title, "queryLines": [l + "\n" for l in sql.strip().split("\n")]}

datasets = [
    ds("ds_tarjetas", "Tarjetas del día", f"""
SELECT a.agency, b.borough,
       COUNT_IF(NOT f.is_closed) AS backlog_abierto,
       COUNT_IF(NOT f.is_closed AND f.is_overdue) AS vencidas_abiertas,
       COUNT_IF(to_date(f.created_ts) = u.ultimo_dia) AS creadas_ultimo_dia,
       COUNT_IF(to_date(f.closed_ts) = u.ultimo_dia) AS cerradas_ultimo_dia
{J}
CROSS JOIN (SELECT MAX(to_date(created_ts)) AS ultimo_dia FROM {G}.fact_service_request) u
GROUP BY ALL"""),
    ds("ds_backlog_problema", "Backlog por tipo de problema", f"""
SELECT a.agency, b.borough, p.problem, COUNT(*) AS abiertas
{J}
JOIN {G}.dim_problem p USING (problem_key)
WHERE NOT f.is_closed
GROUP BY ALL"""),
    ds("ds_backlog_borough", "Backlog por borough", f"""
SELECT a.agency, b.borough, COUNT(*) AS abiertas, COUNT_IF(f.is_overdue) AS vencidas
{J}
WHERE NOT f.is_closed AND b.borough <> 'UNSPECIFIED'
GROUP BY ALL"""),
    ds("ds_tendencia", "Creadas y cerradas por día (60 días)", f"""
SELECT date, agency, borough, solicitudes_creadas, solicitudes_cerradas
FROM {G}.v_kpi_diario
WHERE date >= date_sub(current_date(), 60) AND date < current_date()"""),
    ds("ds_plazo_mensual", "Cumplimiento de plazo por mes (toda la ciudad, meses cerrados)", f"""
SELECT d.year_month,
       ROUND(100 * AVG(CASE WHEN f.closed_within_sla THEN 1.0
                            WHEN f.closed_within_sla = false THEN 0.0 END), 2) AS pct_plazo
FROM {G}.fact_service_request f
JOIN {G}.dim_date d ON f.created_date_key = d.date_key
WHERE d.date >= '2025-01-01' AND d.date < date_trunc('MONTH', current_date())
GROUP BY d.year_month"""),
    ds("ds_vencidas", "Solicitudes vencidas abiertas", f"""
SELECT f.unique_key AS solicitud, a.agency, b.borough, p.problem AS problema,
       p.problem_detail AS detalle, l.zip_code AS codigo_postal, f.created_ts AS creada,
       ROUND((unix_timestamp(current_timestamp()) - unix_timestamp(f.created_ts)) / 86400, 1) AS dias_abierta
{J}
JOIN {G}.dim_problem p USING (problem_key)
JOIN {G}.dim_location l USING (location_key)
WHERE NOT f.is_closed AND f.is_overdue"""),
    ds("ds_frescura", "Frescura", f"""
SELECT MAX(created_ts) AS ultimo_dato,
       ROUND((unix_timestamp(current_timestamp()) - unix_timestamp(MAX(created_ts))) / 3600, 1) AS horas
FROM {G}.fact_service_request"""),
]

def q(name, dataset, fields, disagg=False):
    return {"name": name, "query": {"datasetName": dataset,
            "fields": [{"name": n, "expression": e} for n, e in fields], "disaggregated": disagg}}

def frame(title, desc=None):
    f = {"showTitle": True, "title": title}
    if desc:
        f["showDescription"] = True
        f["description"] = desc
    return f

def place(widget, x, y, w, h):
    return {"widget": widget, "position": {"x": x, "y": y, "width": w, "height": h}}

def counter(name, dataset, col, title, desc=None):
    fname = f"sum({col})"
    return {"name": name, "queries": [q("main_query", dataset, [(fname, f"SUM(`{col}`)")])],
            "spec": {"version": 2, "widgetType": "counter",
                     "encodings": {"value": {"fieldName": fname, "displayName": title}},
                     "frame": frame(title, desc)}}

def filt(name, col, title, datasets_):
    queries, fields = [], []
    for d in datasets_:
        qn = f"f_{col}_{d}"
        queries.append(q(qn, d, [(col, f"`{col}`")]))
        fields.append({"fieldName": col, "displayName": title, "queryName": qn})
    return {"name": name, "queries": queries,
            "spec": {"version": 2, "widgetType": "filter-multi-select",
                     "encodings": {"fields": fields}, "frame": frame(title)}}

# ds_plazo_mensual queda fuera: el % se calcula en SQL a nivel ciudad (un porcentaje no se suma entre grupos).
FILTERABLE = ["ds_tarjetas", "ds_backlog_problema", "ds_backlog_borough", "ds_tendencia", "ds_vencidas"]

layout = [
    place({"name": "titulo", "multilineTextboxSpec": {"lines": [
        "## NYC 311 — Operación diaria\n",
        "Backlog, solicitudes vencidas (más de 7 días abiertas) y tendencia. Se actualiza cada madrugada con el Job `nyc311-transform`."]}},
        0, 0, 6, 2),
    place(filt("f_agency", "agency", "Agencia", FILTERABLE), 0, 2, 2, 1),
    place(filt("f_borough", "borough", "Borough", FILTERABLE), 2, 2, 2, 1),
    place({"name": "frescura", "queries": [q("main_query", "ds_frescura", [("max(horas)", "MAX(`horas`)")])],
           "spec": {"version": 2, "widgetType": "counter",
                    "encodings": {"value": {"fieldName": "max(horas)", "displayName": "Horas desde el último dato"}},
                    "frame": frame("Horas desde el último dato", "Alerta si supera 48 h")}}, 4, 2, 2, 2),
    place(counter("c_backlog", "ds_tarjetas", "backlog_abierto", "Backlog abierto"), 0, 4, 2, 3),
    place(counter("c_vencidas", "ds_tarjetas", "vencidas_abiertas", "Vencidas abiertas", "Abiertas hace más de 7 días"), 2, 4, 2, 3),
    place(counter("c_creadas", "ds_tarjetas", "creadas_ultimo_dia", "Creadas", "Último día con datos (NYC publica con ~1 día de rezago)"), 4, 4, 1, 3),
    place(counter("c_cerradas", "ds_tarjetas", "cerradas_ultimo_dia", "Cerradas", "Último día con datos"), 5, 4, 1, 3),
    place({"name": "b_problema",
           "queries": [q("main_query", "ds_backlog_problema", [("problem", "`problem`"), ("sum(abiertas)", "SUM(`abiertas`)")])],
           "spec": {"version": 3, "widgetType": "bar",
                    "encodings": {"x": {"fieldName": "sum(abiertas)", "scale": {"type": "quantitative"}, "displayName": "Solicitudes abiertas"},
                                  "y": {"fieldName": "problem", "scale": {"type": "categorical", "sort": {"by": "x-reversed"}}, "displayName": "Tipo de problema"}},
                    "frame": frame("Backlog por tipo de problema")}}, 0, 7, 3, 7),
    place({"name": "l_tendencia",
           "queries": [q("main_query", "ds_tendencia", [("date", "`date`"),
                        ("sum(solicitudes_creadas)", "SUM(`solicitudes_creadas`)"),
                        ("sum(solicitudes_cerradas)", "SUM(`solicitudes_cerradas`)")])],
           "spec": {"version": 3, "widgetType": "line",
                    "encodings": {"x": {"fieldName": "date", "scale": {"type": "temporal"}, "displayName": "Fecha"},
                                  "y": {"scale": {"type": "quantitative"}, "fields": [
                                      {"fieldName": "sum(solicitudes_creadas)", "displayName": "Creadas"},
                                      {"fieldName": "sum(solicitudes_cerradas)", "displayName": "Cerradas"}]}},
                    "frame": frame("Creadas vs. cerradas por día (últimos 60 días)")}}, 3, 7, 3, 7),
    place({"name": "l_plazo",
           "queries": [q("main_query", "ds_plazo_mensual", [("year_month", "`year_month`"),
                        ("avg(pct_plazo)", "AVG(`pct_plazo`)")])],
           "spec": {"version": 3, "widgetType": "line",
                    "encodings": {"x": {"fieldName": "year_month", "scale": {"type": "categorical"}, "displayName": "Mes"},
                                  "y": {"fieldName": "avg(pct_plazo)", "scale": {"type": "quantitative"}, "displayName": "% cerradas en ≤ 7 días"}},
                    "frame": frame("K2 · % cerradas en 7 días o menos (toda la ciudad)", "Solo meses cerrados; no responde a los filtros de agencia o borough")}}, 0, 14, 3, 7),
    place({"name": "b_borough",
           "queries": [q("main_query", "ds_backlog_borough", [("borough", "`borough`"),
                        ("sum(abiertas)", "SUM(`abiertas`)"), ("sum(vencidas)", "SUM(`vencidas`)")])],
           "spec": {"version": 3, "widgetType": "bar",
                    "encodings": {"x": {"fieldName": "borough", "scale": {"type": "categorical"}, "displayName": "Borough"},
                                  "y": {"scale": {"type": "quantitative"}, "fields": [
                                      {"fieldName": "sum(abiertas)", "displayName": "Abiertas"},
                                      {"fieldName": "sum(vencidas)", "displayName": "Vencidas"}]}},
                    "frame": frame("Backlog y vencidas por borough")}}, 3, 14, 3, 7),
    place({"name": "t_vencidas",
           "queries": [q("main_query", "ds_vencidas", [(c, f"`{c}`") for c in
                        ["solicitud", "agency", "borough", "problema", "detalle", "codigo_postal", "creada", "dias_abierta"]], disagg=True)],
           "spec": {"version": 2, "widgetType": "table",
                    "encodings": {"columns": [
                        {"fieldName": "solicitud", "displayName": "Solicitud"},
                        {"fieldName": "agency", "displayName": "Agencia"},
                        {"fieldName": "borough", "displayName": "Borough"},
                        {"fieldName": "problema", "displayName": "Problema"},
                        {"fieldName": "detalle", "displayName": "Detalle"},
                        {"fieldName": "codigo_postal", "displayName": "Código postal"},
                        {"fieldName": "creada", "displayName": "Creada"},
                        {"fieldName": "dias_abierta", "displayName": "Días abierta"}]},
                    "frame": frame("Solicitudes vencidas abiertas", "Ordene por «Días abierta» para priorizar")}}, 0, 21, 6, 9),
]

dashboard = {"datasets": datasets,
             "pages": [{"name": "operacion", "displayName": "Operación diaria", "layout": layout,
                        "pageType": "PAGE_TYPE_CANVAS"}]}
json.dump(dashboard, open(sys.argv[1], "w", encoding="utf-8"), ensure_ascii=False, indent=2)
print("ok", len(datasets), "datasets,", len(layout), "widgets")
