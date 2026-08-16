from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import date, datetime
from pathlib import Path

import pandas as pd

from redopt.artifacts import DateScope
from redopt.processing.circularity import (
    CONFIRMED_CIRCULAR_SHARE_PCT,
    MAXIMUM_CLOSURE_RATIO_PCT,
    MAXIMUM_TERMINAL_GAP_KM,
    MINIMUM_CIRCULAR_DISTANCE_KM,
)

REQUIRED_COLUMNS = {
    "route_id",
    "route_name",
    "direction_id",
    "primary_destination",
    "scheduled_trip_templates",
    "distinct_stop_patterns",
    "dominant_pattern_share_pct",
    "median_trip_distance_km",
    "median_terminal_distance_km",
    "p90_terminal_distance_km",
    "median_closure_ratio_pct",
    "circular_trip_templates",
    "circular_trip_share_pct",
    "reference_start_stop_name",
    "reference_end_stop_name",
    "circularity_status",
    "circularity_evidence",
    "load_profile_model_status",
    "automatic_profile_model_change_allowed",
}
ALLOWED_STATUSES = {
    "CONFIRMED_CIRCULAR",
    "MIXED_PATTERN_REVIEW",
    "NON_CIRCULAR",
    "INSUFFICIENT_GEOMETRY",
}


class CircularRouteAuditError(ValueError):
    """Indica que el inventario de circularidad no es auditable."""


@dataclass(frozen=True)
class CircularRouteAuditResult:
    source_path: str
    feed_info_path: str
    report_path: str
    reference_date: str
    feed_version: str
    feed_start_date: str
    feed_end_date: str
    route_direction_rows: int
    unique_routes: int
    confirmed_circular_rows: int
    confirmed_circular_routes: int
    mixed_pattern_review_rows: int
    insufficient_geometry_rows: int
    non_circular_rows: int
    circular_trip_templates: int
    total_trip_templates: int
    circular_trip_template_share_pct: float
    high_evidence_circular_rows: int
    thresholds: dict[str, float]
    top_circular_routes: list[dict[str, object]]
    overall_status: str
    automatic_profile_model_change_allowed: bool


def _feed_info(path: Path) -> tuple[str, date, date]:
    if not path.exists():
        raise CircularRouteAuditError(
            f"No existe feed_info.txt: {path}"
        )
    frame = pd.read_csv(
        path,
        dtype="string",
        usecols=["feed_version", "feed_start_date", "feed_end_date"],
    )
    if frame.empty:
        raise CircularRouteAuditError("feed_info.txt está vacío.")
    row = frame.iloc[0]
    try:
        start = datetime.strptime(
            str(row["feed_start_date"]),
            "%Y%m%d",
        ).date()
        end = datetime.strptime(
            str(row["feed_end_date"]),
            "%Y%m%d",
        ).date()
    except ValueError:
        raise CircularRouteAuditError(
            "feed_info.txt contiene fechas inválidas."
        ) from None
    return str(row["feed_version"]), start, end


def _pct(numerator: float, denominator: float) -> float:
    return 0.0 if denominator == 0 else numerator / denominator * 100


def _top_rows(
    frame: pd.DataFrame,
    top_n: int,
) -> list[dict[str, object]]:
    selected = frame.loc[
        frame["circularity_status"].eq("CONFIRMED_CIRCULAR")
    ].sort_values(
        [
            "scheduled_trip_templates",
            "median_trip_distance_km",
            "route_id",
            "direction_id",
        ],
        ascending=[False, False, True, True],
        kind="stable",
    ).head(top_n)
    return [
        {
            "route_id": str(row.route_id),
            "route_name": str(row.route_name),
            "direction_id": int(row.direction_id),
            "destination": str(row.primary_destination),
            "scheduled_trip_templates": int(
                row.scheduled_trip_templates
            ),
            "distinct_stop_patterns": int(row.distinct_stop_patterns),
            "dominant_pattern_share_pct": round(
                float(row.dominant_pattern_share_pct),
                4,
            ),
            "median_trip_distance_km": round(
                float(row.median_trip_distance_km),
                4,
            ),
            "median_terminal_distance_km": round(
                float(row.median_terminal_distance_km),
                4,
            ),
            "circular_trip_share_pct": round(
                float(row.circular_trip_share_pct),
                4,
            ),
            "reference_start_stop_name": str(
                row.reference_start_stop_name
            ),
            "reference_end_stop_name": str(
                row.reference_end_stop_name
            ),
            "circularity_evidence": str(row.circularity_evidence),
            "load_profile_model_status": str(
                row.load_profile_model_status
            ),
        }
        for row in selected.itertuples(index=False)
    ]


def audit_circular_routes(
    *,
    circularity_path: Path,
    feed_info_path: Path,
    reports_dir: Path,
    reference_date: date,
    top_n: int = 20,
) -> CircularRouteAuditResult:
    """Resume la circularidad del snapshot sin alterar modelos de carga."""
    if not circularity_path.exists():
        raise CircularRouteAuditError(
            f"No existe la clasificación: {circularity_path}"
        )
    if top_n < 1 or top_n > 200:
        raise CircularRouteAuditError(
            "top_n debe estar entre 1 y 200."
        )
    frame = pd.read_csv(
        circularity_path,
        dtype={"route_id": "string", "direction_id": "Int64"},
        encoding="utf-8-sig",
    )
    missing = sorted(REQUIRED_COLUMNS - set(frame.columns))
    if missing:
        raise CircularRouteAuditError(
            "Faltan columnas en la clasificación: " + ", ".join(missing)
        )
    if frame.empty:
        raise CircularRouteAuditError(
            "La clasificación de circularidad está vacía."
        )
    if frame.duplicated(["route_id", "direction_id"]).any():
        raise CircularRouteAuditError(
            "La clasificación contiene claves duplicadas."
        )
    unknown = sorted(
        set(frame["circularity_status"].astype(str)) - ALLOWED_STATUSES
    )
    if unknown:
        raise CircularRouteAuditError(
            "Hay estados de circularidad desconocidos: "
            + ", ".join(unknown)
        )
    profile_change_flags = (
        frame["automatic_profile_model_change_allowed"]
        .fillna("")
        .astype(str)
        .str.casefold()
    )
    unsafe = ~profile_change_flags.isin({"false", "0", "no"})
    if unsafe.any():
        raise CircularRouteAuditError(
            "La clasificación no puede cambiar perfiles automáticamente."
        )

    feed_version, feed_start, feed_end = _feed_info(feed_info_path)
    if not feed_start <= reference_date <= feed_end:
        raise CircularRouteAuditError(
            f"El GTFS {feed_version} no cubre "
            f"{reference_date.isoformat()}."
        )
    confirmed = frame["circularity_status"].eq("CONFIRMED_CIRCULAR")
    mixed = frame["circularity_status"].eq("MIXED_PATTERN_REVIEW")
    insufficient = frame["circularity_status"].eq(
        "INSUFFICIENT_GEOMETRY"
    )
    non_circular = frame["circularity_status"].eq("NON_CIRCULAR")
    circular_trips = int(frame["circular_trip_templates"].sum())
    total_trips = int(frame["scheduled_trip_templates"].sum())

    reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = DateScope(reference_date).path(
        reports_dir, "route_circularity", ".json"
    )
    result = CircularRouteAuditResult(
        source_path=str(circularity_path),
        feed_info_path=str(feed_info_path),
        report_path=str(report_path),
        reference_date=reference_date.isoformat(),
        feed_version=feed_version,
        feed_start_date=feed_start.isoformat(),
        feed_end_date=feed_end.isoformat(),
        route_direction_rows=len(frame),
        unique_routes=int(frame["route_id"].nunique()),
        confirmed_circular_rows=int(confirmed.sum()),
        confirmed_circular_routes=int(
            frame.loc[confirmed, "route_id"].nunique()
        ),
        mixed_pattern_review_rows=int(mixed.sum()),
        insufficient_geometry_rows=int(insufficient.sum()),
        non_circular_rows=int(non_circular.sum()),
        circular_trip_templates=circular_trips,
        total_trip_templates=total_trips,
        circular_trip_template_share_pct=round(
            _pct(circular_trips, total_trips),
            4,
        ),
        high_evidence_circular_rows=int(
            (
                confirmed
                & frame["circularity_evidence"].eq("HIGH")
            ).sum()
        ),
        thresholds={
            "minimum_trip_distance_km": (
                MINIMUM_CIRCULAR_DISTANCE_KM
            ),
            "maximum_terminal_gap_km": MAXIMUM_TERMINAL_GAP_KM,
            "maximum_closure_ratio_pct": (
                MAXIMUM_CLOSURE_RATIO_PCT
            ),
            "confirmed_circular_share_pct": (
                CONFIRMED_CIRCULAR_SHARE_PCT
            ),
        },
        top_circular_routes=_top_rows(frame, top_n),
        overall_status=(
            "REVIEW_REQUIRED"
            if mixed.any() or insufficient.any()
            else "CLASSIFIED"
        ),
        automatic_profile_model_change_allowed=False,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
