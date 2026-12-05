# Dashboard estratégico — Power BI

- `nyc311_estrategico.pbix`: reporte en **DirectQuery** sobre `workspace.nyc311_gold` (SQL warehouse de Databricks).
- `modelo_nyc311.tmdl`: script TMDL con las 10 relaciones, las medidas (K1–K5) y los 3 roles de RLS.
  Para recrear el modelo: Power BI Desktop → vista TMDL → pegar → *Apply*.

Páginas:
1. **Desempeño**: tarjetas K1, K2, K4, K5; tendencia mensual de K2 (eje principal) y K1 (eje secundario);
   K2 por agencia; K5 por borough; tabla mensual de control; segmentadores de mes y agencia.
2. **Clima**: solicitudes diarias vs. temperatura máxima promedio.

Filtro de todo el reporte: fecha entre 2025-01-01 y 2026-11-30 (meses completos).

Notas:
- **K1 (mediana)** se lee de la vista `v_kpi_control_mensual`: en DirectQuery, `MEDIAN` intenta traer
  todas las filas y supera el límite de 1 M de filas de Power BI. Es un KPI de nivel ciudad (no filtra por agencia).
- **RLS**: roles `Agencia DSNY`, `Agencia NYPD`, `Agencia HPD` (filtro sobre `dim_agency[agency]`).
  Prueba: *Modelado → Ver como → Agencia DSNY*.
- Validación C3 (noviembre 2026): Power BI = vista de control → 332.230 solicitudes, K1 4,79 h, K2 93,35 %, K4 19,89 %.
