"""Convención única de nombres para los artefactos del pipeline.

Cada archivo que genera RedOpt codifica sus parámetros en el nombre:
`network_kpis_2026_04_2026_04_13_laboral.parquet` identifica período,
fecha de referencia y tipo de día. Esa convención es, en la práctica, el
esquema de la base de datos del proyecto.

Antes vivía replicada a mano: `period.replace("-", "_")` aparecía más de
veinte veces y los mismos stems se reconstruían de forma independiente en
`cli`, `validation.project_status`, `governance.evidence_requests`,
`analysis.capacity_scenarios` y `analysis.operational_feasibility`. Una
divergencia entre dos de esos sitios no produce un error de tipos ni una
excepción con diagnóstico: produce un «archivo no encontrado» a mitad del
pipeline.

Este módulo es el único lugar donde se construye un nombre de artefacto.
Los alcances (`PeriodScope`, `NetworkScope`, ...) corresponden a las seis
formas de clave que usa el pipeline; agregar un artefacto nuevo significa
elegir un alcance existente, no inventar una convención.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path

__all__ = [
    "CapacityScope",
    "DateScope",
    "DayScope",
    "NetworkScope",
    "PeriodScope",
    "ProfileScope",
    "date_token",
    "day_type_token",
    "filename_token",
    "filter_token",
    "model_token",
    "period_token",
    "route_token",
    "signed_number_token",
]


# --------------------------------------------------------------------
# Normalización de tokens
# --------------------------------------------------------------------

_PERIOD_PATTERN = re.compile(r"^\d{4}-\d{2}$")
_DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def period_token(value: str) -> str:
    """Convierte un período `AAAA-MM` en su token `AAAA_MM`."""
    text = str(value).strip()
    if not _PERIOD_PATTERN.match(text):
        raise ValueError(f"Período inválido, se espera AAAA-MM: {value!r}")
    return text.replace("-", "_")


def date_token(value: date | str) -> str:
    """Convierte una fecha `AAAA-MM-DD` en su token `AAAA_MM_DD`."""
    text = value.isoformat() if isinstance(value, date) else str(value).strip()
    if not _DATE_PATTERN.match(text):
        raise ValueError(f"Fecha inválida, se espera AAAA-MM-DD: {value!r}")
    return text.replace("-", "_")


def day_type_token(value: str) -> str:
    """Devuelve el tipo de día en minúsculas, como en los nombres de archivo."""
    text = str(value).strip()
    if not text:
        raise ValueError("day_type no puede estar vacío.")
    return text.lower()


def model_token(value: str) -> str:
    """Devuelve el modelo de perfil (`LINEAR`/`CIRCULAR`) en minúsculas."""
    text = str(value).strip()
    if not text:
        raise ValueError("profile_model no puede estar vacío.")
    return text.lower()


FILENAME_TOKEN_MAX_LENGTH = 100


def filename_token(value: object, *, fallback: str) -> str:
    """Reduce un texto libre a caracteres seguros para un nombre de archivo.

    Unifica dos implementaciones que divergían.
    `analysis.route_demand._safe_report_token` recortaba los guiones bajos
    de los extremos pero no limitaba el largo;
    `validation.project_status._safe_token` limitaba a 100 caracteres pero
    no recortaba. Un `route_id` terminado en carácter no alfanumérico
    (`"506."`) producía `506` al generar el perfil y `506_` al buscarlo:
    un falso «archivo faltante».

    Se conserva el recorte, porque es el comportamiento del generador, y
    el límite de largo, porque protege del límite de ruta del sistema de
    archivos.
    """
    token = re.sub(r"[^A-Za-z0-9_-]+", "_", str(value).strip())
    return token.strip("_")[:FILENAME_TOKEN_MAX_LENGTH] or fallback


def route_token(value: object) -> str:
    """Token de un recorrido. Sin valor utilizable devuelve `route`."""
    return filename_token(value, fallback="route")


def filter_token(value: object) -> str:
    """Token de un filtro opcional de reporte. Sin valor devuelve `all`.

    El fallback distinto no es un detalle cosmético: en
    `network_ranking_..._all_...` la palabra indica que no se aplicó
    filtro, mientras que en un perfil `route` sería un recorrido inválido.
    """
    return filename_token(value, fallback="all")


def signed_number_token(value: float) -> str:
    """Codifica un número con signo sin caracteres ambiguos.

    `-10.5 -> "m10_5"`, `0 -> "0"`, `10 -> "p10"`. Antes era
    `analysis.operational_feasibility._number_token`.
    """
    number = float(value)
    if number == 0:
        return "0"
    sign = "m" if number < 0 else "p"
    magnitude = f"{abs(number):g}".replace(".", "_")
    return f"{sign}{magnitude}"


def _join(directory: Path, stem: str, suffix: str) -> Path:
    if not suffix.startswith("."):
        raise ValueError(f"El sufijo debe empezar con punto: {suffix!r}")
    return directory / f"{stem}{suffix}"


# --------------------------------------------------------------------
# Alcances
# --------------------------------------------------------------------


@dataclass(frozen=True)
class PeriodScope:
    """Artefactos que sólo dependen del período mensual.

    `demand_boardings`, `stage_boardings`, `stage_od`,
    `stage_quality_report`, `stage_od_quality`.
    """

    period: str

    def stem(self, prefix: str) -> str:
        return f"{prefix}_{period_token(self.period)}"

    def path(self, directory: Path, prefix: str, suffix: str) -> Path:
        return _join(directory, self.stem(prefix), suffix)


@dataclass(frozen=True)
class DateScope:
    """Artefactos anclados a una fecha de referencia, sin tipo de día.

    `operational_supply`, `stage_service_crosswalk`, `route_circularity`,
    `gtfs_snapshot_inventory`.
    """

    reference_date: date | str

    def stem(self, prefix: str) -> str:
        return f"{prefix}_{date_token(self.reference_date)}"

    def path(self, directory: Path, prefix: str, suffix: str) -> Path:
        return _join(directory, self.stem(prefix), suffix)


@dataclass(frozen=True)
class DayScope:
    """Artefactos por fecha de referencia y tipo de día.

    `circular_load_readiness`, `circular_load_pilot`.
    """

    reference_date: date | str
    day_type: str

    def stem(self, prefix: str) -> str:
        return (
            f"{prefix}_{date_token(self.reference_date)}"
            f"_{day_type_token(self.day_type)}"
        )

    def path(self, directory: Path, prefix: str, suffix: str) -> Path:
        return _join(directory, self.stem(prefix), suffix)


@dataclass(frozen=True)
class NetworkScope:
    """Período + fecha de referencia + tipo de día.

    Es el alcance más usado del proyecto: `network_kpis`,
    `network_exceptions`, `network_exception_cases`,
    `network_exception_reviews`, `route_variant_candidates`,
    `route_variant_decisions`, `route_variant_evidence`,
    `route_variant_override_proposals`, `variant_evidence_requests`,
    `project_status`.
    """

    period: str
    reference_date: date | str
    day_type: str

    def stem(self, prefix: str) -> str:
        return (
            f"{prefix}_{period_token(self.period)}"
            f"_{date_token(self.reference_date)}"
            f"_{day_type_token(self.day_type)}"
        )

    def path(self, directory: Path, prefix: str, suffix: str) -> Path:
        return _join(directory, self.stem(prefix), suffix)


@dataclass(frozen=True)
class ProfileScope:
    """Perfil de carga: período + recorrido + sentido + modelo + día.

    Dos partes del stem son opcionales y su ausencia es significativa:

    - `direction_id=None` significa «ambos sentidos» y omite el segmento
      `_sentido_N`, no lo rellena con un valor por defecto.
    - `profile_model="LINEAR"` omite el marcador `_circular`, de modo que
      un perfil circular nunca sobrescribe la línea base lineal.

    Esa convención estaba implementada tres veces —en `load_profiles`,
    `validation.project_status` y `analysis.circular_load_pilot`— con
    distinta colocación de los guiones bajos. Coincidían por casualidad.
    """

    period: str
    route_id: str
    day_type: str
    direction_id: int | None = None
    profile_model: str = "LINEAR"

    def stem(self, prefix: str = "route_load_profile") -> str:
        direction = (
            "" if self.direction_id is None
            else f"_sentido_{int(self.direction_id)}"
        )
        model = model_token(self.profile_model)
        marker = "_circular" if model == "circular" else ""
        return (
            f"{prefix}_{period_token(self.period)}"
            f"_{route_token(self.route_id)}{direction}{marker}"
            f"_{day_type_token(self.day_type)}"
        )

    def path(
        self,
        directory: Path,
        suffix: str,
        prefix: str = "route_load_profile",
    ) -> Path:
        return _join(directory, self.stem(prefix), suffix)


@dataclass(frozen=True)
class CapacityScope:
    """Escenarios y factibilidad: perfil + sentido explícito.

    `demand_change_pct` sólo aparece en `capacity_feasibility`, que se
    evalúa para un escenario de demanda concreto.
    """

    period: str
    route_id: str
    direction_id: int
    profile_model: str
    day_type: str
    demand_change_pct: float | None = None

    def stem(self, prefix: str) -> str:
        stem = (
            f"{prefix}_{period_token(self.period)}"
            f"_{route_token(self.route_id)}"
            f"_sentido_{int(self.direction_id)}"
            f"_{model_token(self.profile_model)}"
            f"_{day_type_token(self.day_type)}"
        )
        if self.demand_change_pct is None:
            return stem
        return f"{stem}_demanda_{signed_number_token(self.demand_change_pct)}"

    def path(self, directory: Path, prefix: str, suffix: str) -> Path:
        return _join(directory, self.stem(prefix), suffix)
