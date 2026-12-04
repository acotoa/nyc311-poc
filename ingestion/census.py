"""Fuente 3: población (US Census Bureau, ACS 5 años, variable B01003_001E).

Dos niveles:
- county: los 5 boroughs (condados) de NYC.
- zcta:   código postal (ZCTA); se filtra a NYC en silver cruzando con incident_zip.
Se actualiza una vez al año (refresco anual en el orquestador).
"""
from datetime import date, datetime, timezone

from .config import NYC_COUNTIES
from .http import get_json

SOURCE = "census"
VAR = "B01003_001E"


def _rows_to_records(rows: list[list], level: str, year: int) -> list[dict]:
    # Delta no admite espacios en nombres de columna: se normaliza el encabezado.
    header = ["zcta" if h == "zip code tabulation area" else h for h in rows[0]]
    data = rows[1:]
    out = []
    for row in data:
        rec = dict(zip(header, row))
        rec["level"] = level
        rec["acs_year"] = year
        if level == "county":
            rec["borough"] = NYC_COUNTIES.get(rec.get("county"))
        out.append(rec)
    return out


def run(sink, settings, run_id: str, mode: str, start: date | None = None,
        end: date | None = None, year: int | None = None) -> dict:
    # ACS 5 años se publica con ~2 años de rezago.
    year = year or (datetime.now().year - 2)
    url = f"https://api.census.gov/data/{year}/acs/acs5"
    if not settings.census_api_key:
        raise RuntimeError(
            "Falta CENSUS_API_KEY: la API del Census exige llave. Solicítala gratis en "
            "https://api.census.gov/data/key_signup.html y guárdala como secret del repo.")
    key = {"key": settings.census_api_key}
    ingest_date = datetime.now(timezone.utc).date().isoformat()

    county = get_json(url, {"get": f"NAME,{VAR}", "for": f"county:{','.join(NYC_COUNTIES)}",
                            "in": "state:36", **key})
    zcta = get_json(url, {"get": f"NAME,{VAR}", "for": "zip code tabulation area:*", **key})

    records = _rows_to_records(county, "county", year) + _rows_to_records(zcta, "zcta", year)
    sink.write_records(f"{SOURCE}/ingest_date={ingest_date}/{run_id}_0001.json.gz", records)
    return {"rows": len(records), "files": 1, "watermark": str(year)}
