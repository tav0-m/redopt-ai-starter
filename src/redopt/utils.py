from __future__ import annotations

import math
from pathlib import Path

import pandas as pd


def read_gtfs_csv(path: Path, **kwargs) -> pd.DataFrame:
    """Lee un archivo GTFS tolerando BOM y codificaciones frecuentes."""
    last_error: Exception | None = None
    for encoding in ("utf-8-sig", "utf-8", "latin-1"):
        try:
            return pd.read_csv(
                path,
                dtype=str,
                encoding=encoding,
                low_memory=False,
                **kwargs,
            )
        except UnicodeDecodeError as exc:
            last_error = exc
    raise ValueError(f"No se pudo leer {path}: {last_error}")


def gtfs_time_to_seconds(value: str | float | None) -> float:
    """Convierte HH:MM:SS GTFS a segundos y admite horas mayores que 23."""
    if value is None or pd.isna(value):
        return math.nan
    parts = str(value).strip().split(":")
    if len(parts) != 3:
        raise ValueError(f"Hora GTFS inválida: {value}")
    hours, minutes, seconds = map(int, parts)
    if hours < 0 or not 0 <= minutes < 60 or not 0 <= seconds < 60:
        raise ValueError(f"Hora GTFS inválida: {value}")
    return float(hours * 3600 + minutes * 60 + seconds)


def haversine_km(
    lat1: float,
    lon1: float,
    lat2: float,
    lon2: float,
) -> float:
    radius_km = 6371.0088
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lon2 - lon1)

    a = (
        math.sin(d_phi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2) ** 2
    )
    return 2 * radius_km * math.asin(math.sqrt(a))
