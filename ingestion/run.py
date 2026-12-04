"""CLI de ingesta. Escribe un manifiesto por corrida (bitácora de cargas).

Ejemplos:
  python -m ingestion.run --source nyc311 --mode backfill --start 2024-12-01 --end 2026-12-01
  python -m ingestion.run --source all --mode incremental
  SINK=volume python -m ingestion.run --source weather --mode incremental
"""
import argparse
import logging
import sys
import time
import traceback
import uuid
from datetime import date, datetime, timezone

from . import census, nyc311, weather
from .config import Settings
from .sinks import make_sink

SOURCES = {"nyc311": nyc311, "weather": weather, "census": census}
log = logging.getLogger("ingestion")


def run_source(name, sink, settings, mode, start, end) -> dict:
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"
    manifest = {
        "run_id": run_id, "source": name, "mode": mode,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "params": {"start": str(start) if start else None, "end": str(end) if end else None},
    }
    t0 = time.time()
    try:
        result = SOURCES[name].run(sink, settings, run_id, mode, start, end)
        manifest.update(status="SUCCESS", **result)
    except Exception as e:  # se registra y se propaga el fallo
        manifest.update(status="FAILED", rows=0, files=0, error=str(e),
                        traceback=traceback.format_exc(limit=3))
    manifest["finished_at"] = datetime.now(timezone.utc).isoformat()
    manifest["duration_s"] = round(time.time() - t0, 2)
    sink.write_json(f"_manifests/{name}/{run_id}.json", manifest)
    log.info("%s %s: %s filas, %ss", name, manifest["status"], manifest.get("rows"), manifest["duration_s"])
    if manifest["status"] == "FAILED":
        log.error("%s: %s\n%s", name, manifest["error"], manifest.get("traceback", ""))
    return manifest


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Ingesta NYC 311 POC")
    p.add_argument("--source", choices=[*SOURCES, "all"], required=True)
    p.add_argument("--mode", choices=["backfill", "incremental"], required=True)
    p.add_argument("--start", type=date.fromisoformat)
    p.add_argument("--end", type=date.fromisoformat)
    args = p.parse_args(argv)
    if args.mode == "backfill" and args.source in ("nyc311", "weather", "all") and not (args.start and args.end):
        p.error("--mode backfill requiere --start y --end (YYYY-MM-DD)")
    if args.start and args.end and args.start >= args.end:
        p.error("--start debe ser anterior a --end")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = Settings()
    sink = make_sink(settings)
    names = list(SOURCES) if args.source == "all" else [args.source]
    results = [run_source(n, sink, settings, args.mode, args.start, args.end) for n in names]
    failed = [r["source"] for r in results if r["status"] != "SUCCESS"]
    if failed:
        log.error("Fuentes con fallo: %s", failed)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
