from __future__ import annotations

import math
import unicodedata
from pathlib import Path
from typing import Any

import pandas as pd


def normalise_token(value: object) -> str:
    """Normaliza texto a mayúsculas sin diacríticos para comparar claves.

    Estaba definida cuatro veces, en dos variantes que divergían: las de
    `analysis.route_demand` y `analysis.stage_demand` hacían
    `str(value).strip()`, de modo que un nulo producía el literal `"NAN"`
    —una categoría fantasma que nunca coincide con `LABORAL` ni con
    `BUS`—; las de `ingestion.stages` y `processing.service_crosswalk`
    devolvían cadena vacía.

    Se unifica en la variante que trata el nulo como ausencia, porque
    fabricar una categoría a partir de un dato faltante es un error
    silencioso: no falla, sólo reparte mal las filas.
    """
    try:
        missing = bool(pd.isna(value))
    except (TypeError, ValueError):
        # pd.isna sobre una secuencia devuelve un array; ahí no hay
        # ausencia escalar que interpretar.
        missing = False
    token = "" if missing else str(value).strip()
    return "".join(
        character
        for character in unicodedata.normalize("NFKD", token)
        if not unicodedata.combining(character)
    ).upper()


def read_gtfs_csv(path: Path, **kwargs: Any) -> pd.DataFrame:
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
