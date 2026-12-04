"""Fuente 1: NYC 311 Service Requests (Socrata / SODA API).

Dataset: https://data.cityofnewyork.us/d/erm2-nwe9  (actualización diaria)

Modos:
- backfill:    descarga por rango de created_date, en bloques mensuales.
- incremental: descarga lo creado o modificado desde el último watermark
               (campo de sistema :updated_at), menos REPROCESS_DAYS de margen
               para capturar cambios de estado (Open -> Closed).
"""
import logging
from datetime import date, datetime, timedelta, timezone

from .config import NYC311_COLUMNS
from .http import get_json

log = logging.getLogger(__name__)

ENDPOINT = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
SOURCE = "nyc311"


def _month_ranges(start: date, end: date):
    cur = date(start.year, start.month, 1)
    while cur < end:
        nxt = date(cur.year + (cur.month // 12), cur.month % 12 + 1, 1)
        yield max(cur, start), min(nxt, end)
        cur = nxt


def build_params(where: str, limit: int, after_id: str | None = None) -> dict:
    # Paginación por llave sobre el id interno de Socrata (:id). A diferencia de $offset,
    # el costo de cada página no crece con la profundidad, lo que evita los 503/timeouts.
    if after_id:
        where = f"({where}) AND :id > '{after_id}'"
    return {
        "$select": ",".join(NYC311_COLUMNS + [":updated_at", ":id"]),
        "$where": where,
        "$order": ":id",
        "$limit": limit,
    }


def fetch_pages(where: str, settings):
    """Genera páginas (listas de dicts) hasta agotar el resultado."""
    headers = {"X-App-Token": settings.socrata_app_token} if settings.socrata_app_token else None
    after_id, n = None, 0
    while True:
        page = get_json(ENDPOINT, build_params(where, settings.page_size, after_id), headers)
        if not page:
            break
        after_id = page[-1][":id"]
        for rec in page:                      # :id solo sirve para paginar
            rec.pop(":id", None)
        n += len(page)
        log.info("  %s filas acumuladas (%s)", f"{n:,}", where[:70])
        yield page
        if len(page) < settings.page_size:
            break


def _write_pages(where, sink, settings, run_id, ingest_date, files, counter):
    rows = 0
    max_updated = None
    for page in fetch_pages(where, settings):
        counter[0] += 1
        rel = f"{SOURCE}/ingest_date={ingest_date}/{run_id}_{counter[0]:04d}.json.gz"
        files.append(sink.write_records(rel, page))
        rows += len(page)
        page_max = max((r.get(":updated_at", "") for r in page), default="")
        if page_max and (max_updated is None or page_max > max_updated):
            max_updated = page_max
    return rows, max_updated


def run(sink, settings, run_id: str, mode: str, start: date | None = None,
        end: date | None = None) -> dict:
    ingest_date = datetime.now(timezone.utc).date().isoformat()
    files, counter, rows, max_updated = [], [0], 0, None

    if mode == "backfill":
        if not (start and end):
            raise ValueError("backfill requiere --start y --end")
        for a, b in _month_ranges(start, end):
            where = f"created_date >= '{a.isoformat()}T00:00:00' AND created_date < '{b.isoformat()}T00:00:00'"
            r, m = _write_pages(where, sink, settings, run_id, ingest_date, files, counter)
            rows += r
            if m and (max_updated is None or m > max_updated):
                max_updated = m
    elif mode == "incremental":
        state = sink.read_json(f"_state/{SOURCE}.json") or {}
        if not state.get("watermark"):
            raise RuntimeError("No hay watermark. Corre primero un backfill.")
        wm = datetime.fromisoformat(state["watermark"].replace("Z", "+00:00"))
        since = (wm - timedelta(days=settings.reprocess_days)).strftime("%Y-%m-%dT%H:%M:%S")
        where = f":updated_at > '{since}'"
        rows, max_updated = _write_pages(where, sink, settings, run_id, ingest_date, files, counter)
    else:
        raise ValueError(f"Modo no soportado: {mode}")

    if max_updated:
        prev = (sink.read_json(f"_state/{SOURCE}.json") or {}).get("watermark")
        if not prev or max_updated > prev:
            sink.write_json(f"_state/{SOURCE}.json", {"watermark": max_updated, "run_id": run_id})

    return {"rows": rows, "files": len(files), "watermark": max_updated}
