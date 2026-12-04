"""Destinos de escritura: carpeta local o Volume de Unity Catalog (Databricks).

Estructura en el destino:
  <root>/<source>/ingest_date=YYYY-MM-DD/<run_id>_<n>.json.gz   (datos, JSON lines)
  <root>/_manifests/<source>/<run_id>.json                      (bitácora de la corrida)
  <root>/_state/<source>.json                                   (watermark)
"""
import gzip
import io
import json
import os
from pathlib import Path


def _dumps_lines(records: list[dict]) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        for rec in records:
            gz.write((json.dumps(rec, ensure_ascii=False) + "\n").encode("utf-8"))
    return buf.getvalue()


class LocalSink:
    def __init__(self, root: str):
        self.root = Path(root)

    def _write(self, rel: str, data: bytes):
        p = self.root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
        return str(p)

    def _read(self, rel: str) -> bytes | None:
        p = self.root / rel
        return p.read_bytes() if p.exists() else None

    def write_records(self, rel: str, records: list[dict]) -> str:
        return self._write(rel, _dumps_lines(records))

    def write_json(self, rel: str, obj: dict) -> str:
        return self._write(rel, json.dumps(obj, indent=2, default=str).encode("utf-8"))

    def read_json(self, rel: str) -> dict | None:
        raw = self._read(rel)
        return json.loads(raw) if raw else None


class VolumeSink(LocalSink):
    """Sube archivos a un Volume con el Files API (databricks-sdk).
    Requiere DATABRICKS_HOST y DATABRICKS_TOKEN en el entorno.
    Dentro de Databricks también funciona como ruta local (/Volumes/...)."""

    def __init__(self, root: str):
        self.root_str = root.rstrip("/")
        if os.path.isdir(self.root_str):          # corriendo dentro de Databricks
            super().__init__(self.root_str)
            self.client = None
        else:
            from databricks.sdk import WorkspaceClient
            self.client = WorkspaceClient()

    def _write(self, rel: str, data: bytes):
        if self.client is None:
            return super()._write(rel, data)
        path = f"{self.root_str}/{rel}"
        self.client.files.upload(path, io.BytesIO(data), overwrite=True)
        return path

    def _read(self, rel: str) -> bytes | None:
        if self.client is None:
            return super()._read(rel)
        path = f"{self.root_str}/{rel}"
        try:
            return self.client.files.download(path).contents.read()
        except Exception:  # NotFound
            return None


def make_sink(settings):
    if settings.sink == "volume":
        return VolumeSink(settings.volume_root)
    return LocalSink(settings.local_root)
