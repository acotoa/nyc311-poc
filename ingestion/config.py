"""Configuración central de la ingesta. Todo se lee de variables de entorno
para que el mismo código corra en local, en GitHub Actions o en Databricks."""
import os
from dataclasses import dataclass, field

# Columnas del 311 que usa el modelo (reduce ~60 % el volumen descargado).
# Nota: en la API los nombres técnicos NO cambiaron; solo cambiaron las etiquetas
# (complaint_type = "Problem", descriptor = "Problem Detail").
NYC311_COLUMNS = [
    "unique_key", "created_date", "closed_date", "due_date",
    "resolution_action_updated_date", "agency", "agency_name",
    "complaint_type", "descriptor", "location_type", "status",
    "incident_zip", "borough", "community_board", "council_district",
    "open_data_channel_type", "latitude", "longitude",
]

# Centroides aproximados de los 5 boroughs (para el clima diario).
BOROUGH_CENTROIDS = {
    "MANHATTAN": (40.7831, -73.9712),
    "BROOKLYN": (40.6782, -73.9442),
    "QUEENS": (40.7282, -73.7949),
    "BRONX": (40.8448, -73.8648),
    "STATEN ISLAND": (40.5795, -74.1502),
}

# Condados (FIPS) de NYC dentro del estado 36 (NY), para el censo.
NYC_COUNTIES = {
    "005": "BRONX", "047": "BROOKLYN", "061": "MANHATTAN",
    "081": "QUEENS", "085": "STATEN ISLAND",
}


@dataclass
class Settings:
    sink: str = field(default_factory=lambda: os.getenv("SINK", "local"))
    local_root: str = field(default_factory=lambda: os.getenv("LOCAL_ROOT", "./data/landing"))
    volume_root: str = field(default_factory=lambda: os.getenv(
        "VOLUME_ROOT", "/Volumes/workspace/nyc311_landing/raw"))
    socrata_app_token: str | None = field(default_factory=lambda: os.getenv("SOCRATA_APP_TOKEN"))
    census_api_key: str | None = field(default_factory=lambda: os.getenv("CENSUS_API_KEY"))
    page_size: int = field(default_factory=lambda: int(os.getenv("PAGE_SIZE", "20000")))
    # Días que se vuelven a pedir en modo incremental para capturar cambios de estado.
    reprocess_days: int = field(default_factory=lambda: int(os.getenv("REPROCESS_DAYS", "3")))
