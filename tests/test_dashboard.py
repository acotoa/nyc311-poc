"""Integridad del dashboard como código: JSON válido y referencias internas consistentes."""
import json
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
DASH = ROOT / "dashboards" / "nyc311_operativo.lvdash.json"


def test_dashboard_referencias():
    d = json.loads(DASH.read_text(encoding="utf-8"))
    names = {ds["name"] for ds in d["datasets"]}
    for page in d["pages"]:
        for item in page["layout"]:
            w = item["widget"]
            queries = {q["name"]: q for q in w.get("queries", [])}
            for q in queries.values():
                assert q["query"]["datasetName"] in names, (w["name"], q["query"]["datasetName"])
            for enc in w.get("spec", {}).get("encodings", {}).get("fields", []):
                if "queryName" in enc:
                    assert enc["queryName"] in queries
            pos = item["position"]
            assert pos["x"] + pos["width"] <= 6, w["name"]


def test_bundle_refresca_dashboard_despues_de_gold():
    b = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
    assert b["resources"]["dashboards"]["nyc311_operativo"]["file_path"].endswith(DASH.name)
    tasks = {t["task_key"]: t for t in b["resources"]["jobs"]["nyc311_transform"]["tasks"]}
    assert tasks["dashboard"]["depends_on"] == [{"task_key": "gold"}]
    assert "dashboard_task" in tasks["dashboard"]
