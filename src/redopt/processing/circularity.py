from __future__ import annotations

import hashlib
from dataclasses import dataclass

import numpy as np
import pandas as pd


EARTH_RADIUS_KM = 6371.0088
MINIMUM_CIRCULAR_DISTANCE_KM = 2.0
MAXIMUM_TERMINAL_GAP_KM = 0.5
MAXIMUM_CLOSURE_RATIO_PCT = 10.0
CONFIRMED_CIRCULAR_SHARE_PCT = 80.0

CIRCULARITY_COLUMNS = [
    "route_id",
    "route_name",
    "direction_id",
    "primary_destination",
    "scheduled_trip_templates",
    "distinct_stop_patterns",
    "dominant_pattern_trip_templates",
    "dominant_pattern_share_pct",
    "median_stops",
    "median_trip_distance_km",
    "distance_source",
    "median_terminal_distance_km",
    "p90_terminal_distance_km",
    "median_closure_ratio_pct",
    "same_terminal_stop_trip_templates",
    "circular_trip_templates",
    "circular_trip_share_pct",
    "representative_trip_id",
    "reference_start_stop_id",
    "reference_start_stop_name",
    "reference_end_stop_id",
    "reference_end_stop_name",
    "representative_terminal_distance_km",
    "representative_trip_distance_km",
    "circularity_status",
    "circularity_evidence",
    "classification_method",
    "load_profile_model_status",
    "automatic_profile_model_change_allowed",
]


@dataclass(frozen=True)
class StopPatternGeometry:
    sequence_distance_km: float
    terminal_distance_km: float
    closure_ratio_pct: float
    same_terminal_stop: bool
    is_circular: bool


class CircularityError(ValueError):
    """Indica que no es posible clasificar la circularidad GTFS."""


def _haversine(
    lat1: np.ndarray,
    lon1: np.ndarray,
    lat2: np.ndarray,
    lon2: np.ndarray,
) -> np.ndarray:
    lat1_rad = np.radians(lat1)
    lon1_rad = np.radians(lon1)
    lat2_rad = np.radians(lat2)
    lon2_rad = np.radians(lon2)
    delta_lat = lat2_rad - lat1_rad
    delta_lon = lon2_rad - lon1_rad
    value = (
        np.sin(delta_lat / 2) ** 2
        + np.cos(lat1_rad)
        * np.cos(lat2_rad)
        * np.sin(delta_lon / 2) ** 2
    )
    return (
        2
        * EARTH_RADIUS_KM
        * np.arcsin(np.sqrt(np.clip(value, 0, 1)))
    )


def measure_stop_pattern(
    *,
    stop_ids: list[str] | tuple[str, ...],
    latitudes: list[float] | np.ndarray,
    longitudes: list[float] | np.ndarray,
) -> StopPatternGeometry:
    """Mide el cierre de una secuencia sin asumir que repite su parada."""
    ids = tuple(str(value) for value in stop_ids)
    lat = np.asarray(latitudes, dtype=float)
    lon = np.asarray(longitudes, dtype=float)
    if len(ids) != len(lat) or len(lat) != len(lon):
        raise CircularityError(
            "stop_ids, latitudes y longitudes deben tener igual largo."
        )
    if len(ids) < 2 or not np.isfinite(lat).all() or not np.isfinite(lon).all():
        raise CircularityError(
            "Se requieren al menos dos paradas con coordenadas válidas."
        )
    sequence_distance = float(
        _haversine(
            lat[:-1],
            lon[:-1],
            lat[1:],
            lon[1:],
        ).sum()
    )
    terminal_distance = float(
        _haversine(
            lat[:1],
            lon[:1],
            lat[-1:],
            lon[-1:],
        )[0]
    )
    closure_ratio = (
        terminal_distance / sequence_distance * 100
        if sequence_distance > 0
        else float("nan")
    )
    same_stop = ids[0] == ids[-1]
    is_circular = bool(
        sequence_distance >= MINIMUM_CIRCULAR_DISTANCE_KM
        and (
            same_stop
            or (
                terminal_distance <= MAXIMUM_TERMINAL_GAP_KM
                and closure_ratio <= MAXIMUM_CLOSURE_RATIO_PCT
            )
        )
    )
    return StopPatternGeometry(
        sequence_distance_km=sequence_distance,
        terminal_distance_km=terminal_distance,
        closure_ratio_pct=closure_ratio,
        same_terminal_stop=same_stop,
        is_circular=is_circular,
    )


def _pattern_id(stop_ids: tuple[str, ...]) -> str:
    digest = hashlib.sha256(
        "\x1f".join(stop_ids).encode("utf-8")
    ).hexdigest()
    return digest[:12]


def _distance_source(values: pd.Series) -> str:
    sources = sorted(set(values.dropna().astype(str)))
    if not sources:
        return "unavailable"
    if len(sources) == 1:
        return sources[0]
    return "mixed"


def _status(share: object, trips: object) -> str:
    if pd.isna(trips) or int(trips) == 0 or pd.isna(share):
        return "INSUFFICIENT_GEOMETRY"
    value = float(share)
    if value >= CONFIRMED_CIRCULAR_SHARE_PCT:
        return "CONFIRMED_CIRCULAR"
    if value > 0:
        return "MIXED_PATTERN_REVIEW"
    return "NON_CIRCULAR"


def _evidence(status: str, trips: int, share: float) -> str:
    if status == "INSUFFICIENT_GEOMETRY":
        return "LOW"
    if trips >= 5 and (
        share >= 95.0 or abs(share) <= 1e-9
    ):
        return "HIGH"
    return "MEDIUM"


def _profile_status(status: str) -> str:
    return {
        "CONFIRMED_CIRCULAR": "CIRCULAR_REVIEW_REQUIRED",
        "MIXED_PATTERN_REVIEW": "PATTERN_REVIEW_REQUIRED",
        "NON_CIRCULAR": "LINEAR_MODEL_SUPPORTED",
        "INSUFFICIENT_GEOMETRY": "GEOMETRY_REVIEW_REQUIRED",
    }[status]


def build_route_circularity(
    *,
    sequence: pd.DataFrame,
    route_catalog: pd.DataFrame,
    trip_distances: pd.DataFrame,
) -> pd.DataFrame:
    """Clasifica cada recorrido-sentido sin modificar perfiles de carga."""
    required_sequence = {
        "trip_id",
        "route_id",
        "route_name",
        "direction_id",
        "stop_id",
        "stop_name",
        "stop_sequence_num",
        "stop_lat_num",
        "stop_lon_num",
    }
    required_catalog = {
        "route_id",
        "route_name",
        "direction_id",
        "number_of_trips",
        "primary_destination",
    }
    required_distances = {
        "trip_id",
        "distance_km",
        "distance_source",
    }
    for missing, label in (
        (required_sequence - set(sequence.columns), "secuencia"),
        (required_catalog - set(route_catalog.columns), "catálogo"),
        (required_distances - set(trip_distances.columns), "distancias"),
    ):
        if missing:
            raise CircularityError(
                f"Faltan columnas en {label}: " + ", ".join(sorted(missing))
            )

    ordered = sequence.dropna(
        subset=[
            "trip_id",
            "route_id",
            "direction_id",
            "stop_id",
            "stop_sequence_num",
            "stop_lat_num",
            "stop_lon_num",
        ]
    ).copy()
    ordered["route_id"] = ordered["route_id"].astype(str)
    ordered["direction_id"] = ordered["direction_id"].astype(str)
    ordered = ordered.sort_values(
        ["trip_id", "stop_sequence_num"],
        kind="stable",
    )

    pattern_rows: list[dict[str, object]] = []
    for trip_id, trip in ordered.groupby("trip_id", sort=False):
        if len(trip) < 2:
            continue
        stop_ids = tuple(trip["stop_id"].astype(str))
        first = trip.iloc[0]
        last = trip.iloc[-1]
        pattern_rows.append(
            {
                "trip_id": str(trip_id),
                "route_id": str(first["route_id"]),
                "direction_id": str(first["direction_id"]),
                "pattern_id": _pattern_id(stop_ids),
                "number_of_stops": int(len(trip)),
                "start_stop_id": str(first["stop_id"]),
                "start_stop_name": str(first["stop_name"]),
                "end_stop_id": str(last["stop_id"]),
                "end_stop_name": str(last["stop_name"]),
                "start_lat": float(first["stop_lat_num"]),
                "start_lon": float(first["stop_lon_num"]),
                "end_lat": float(last["stop_lat_num"]),
                "end_lon": float(last["stop_lon_num"]),
            }
        )
    patterns = pd.DataFrame(
        pattern_rows,
        columns=[
            "trip_id",
            "route_id",
            "direction_id",
            "pattern_id",
            "number_of_stops",
            "start_stop_id",
            "start_stop_name",
            "end_stop_id",
            "end_stop_name",
            "start_lat",
            "start_lon",
            "end_lat",
            "end_lon",
        ],
    )
    distances = trip_distances[
        ["trip_id", "distance_km", "distance_source"]
    ].drop_duplicates("trip_id")
    patterns = patterns.merge(
        distances,
        on="trip_id",
        how="left",
        validate="one_to_one",
    )
    patterns["terminal_distance_km"] = _haversine(
        patterns["start_lat"].to_numpy(dtype=float),
        patterns["start_lon"].to_numpy(dtype=float),
        patterns["end_lat"].to_numpy(dtype=float),
        patterns["end_lon"].to_numpy(dtype=float),
    )
    patterns["closure_ratio_pct"] = (
        patterns["terminal_distance_km"]
        .div(patterns["distance_km"].where(patterns["distance_km"].gt(0)))
        .mul(100)
    )
    patterns["same_terminal_stop"] = patterns["start_stop_id"].eq(
        patterns["end_stop_id"]
    )
    patterns["is_circular"] = (
        patterns["distance_km"].ge(MINIMUM_CIRCULAR_DISTANCE_KM)
        & (
            patterns["same_terminal_stop"]
            | (
                patterns["terminal_distance_km"].le(
                    MAXIMUM_TERMINAL_GAP_KM
                )
                & patterns["closure_ratio_pct"].le(
                    MAXIMUM_CLOSURE_RATIO_PCT
                )
            )
        )
    )

    grouped = (
        patterns.groupby(
            ["route_id", "direction_id"],
            as_index=False,
            dropna=False,
        )
        .agg(
            measured_trip_templates=("trip_id", "nunique"),
            distinct_stop_patterns=("pattern_id", "nunique"),
            median_stops=("number_of_stops", "median"),
            median_trip_distance_km=("distance_km", "median"),
            distance_source=("distance_source", _distance_source),
            median_terminal_distance_km=(
                "terminal_distance_km",
                "median",
            ),
            p90_terminal_distance_km=(
                "terminal_distance_km",
                lambda values: values.quantile(0.9),
            ),
            median_closure_ratio_pct=("closure_ratio_pct", "median"),
            same_terminal_stop_trip_templates=(
                "same_terminal_stop",
                "sum",
            ),
            circular_trip_templates=("is_circular", "sum"),
        )
    )
    grouped["circular_trip_share_pct"] = (
        grouped["circular_trip_templates"]
        .div(grouped["measured_trip_templates"])
        .mul(100)
    )

    pattern_counts = (
        patterns.groupby(
            ["route_id", "direction_id", "pattern_id"],
            as_index=False,
        )
        .agg(
            dominant_pattern_trip_templates=("trip_id", "nunique"),
            representative_trip_id=("trip_id", "min"),
            pattern_stops=("number_of_stops", "median"),
        )
        .sort_values(
            [
                "route_id",
                "direction_id",
                "dominant_pattern_trip_templates",
                "pattern_stops",
                "representative_trip_id",
            ],
            ascending=[True, True, False, False, True],
            kind="stable",
        )
        .drop_duplicates(["route_id", "direction_id"])
    )
    representative = patterns[
        [
            "trip_id",
            "start_stop_id",
            "start_stop_name",
            "end_stop_id",
            "end_stop_name",
            "terminal_distance_km",
            "distance_km",
        ]
    ].rename(
        columns={
            "trip_id": "representative_trip_id",
            "start_stop_id": "reference_start_stop_id",
            "start_stop_name": "reference_start_stop_name",
            "end_stop_id": "reference_end_stop_id",
            "end_stop_name": "reference_end_stop_name",
            "terminal_distance_km": (
                "representative_terminal_distance_km"
            ),
            "distance_km": "representative_trip_distance_km",
        }
    )
    dominant = pattern_counts.merge(
        representative,
        on="representative_trip_id",
        how="left",
        validate="one_to_one",
    ).drop(columns=["pattern_stops"])

    catalog = route_catalog[
        [
            "route_id",
            "route_name",
            "direction_id",
            "number_of_trips",
            "primary_destination",
        ]
    ].copy()
    catalog["route_id"] = catalog["route_id"].astype(str)
    catalog["direction_id"] = catalog["direction_id"].astype(str)
    output = (
        catalog.merge(
            grouped,
            on=["route_id", "direction_id"],
            how="left",
            validate="one_to_one",
        )
        .merge(
            dominant,
            on=["route_id", "direction_id"],
            how="left",
            validate="one_to_one",
        )
        .rename(columns={"number_of_trips": "scheduled_trip_templates"})
    )
    output["dominant_pattern_share_pct"] = (
        output["dominant_pattern_trip_templates"]
        .div(output["measured_trip_templates"])
        .mul(100)
    )
    output["circularity_status"] = [
        _status(share, trips)
        for share, trips in zip(
            output["circular_trip_share_pct"],
            output["measured_trip_templates"],
            strict=True,
        )
    ]
    output["circularity_evidence"] = [
        _evidence(
            status,
            0 if pd.isna(trips) else int(trips),
            0.0 if pd.isna(share) else float(share),
        )
        for status, trips, share in zip(
            output["circularity_status"],
            output["measured_trip_templates"],
            output["circular_trip_share_pct"],
            strict=True,
        )
    ]
    output["classification_method"] = (
        "GTFS_TRIP_DISTANCE_AND_TERMINAL_GAP"
    )
    output["load_profile_model_status"] = output[
        "circularity_status"
    ].map(_profile_status)
    output["automatic_profile_model_change_allowed"] = False
    output = output.drop(columns=["measured_trip_templates"])

    numeric_columns = [
        "dominant_pattern_share_pct",
        "median_stops",
        "median_trip_distance_km",
        "median_terminal_distance_km",
        "p90_terminal_distance_km",
        "median_closure_ratio_pct",
        "circular_trip_share_pct",
        "representative_terminal_distance_km",
        "representative_trip_distance_km",
    ]
    output[numeric_columns] = output[numeric_columns].round(4)
    count_columns = [
        "scheduled_trip_templates",
        "distinct_stop_patterns",
        "dominant_pattern_trip_templates",
        "same_terminal_stop_trip_templates",
        "circular_trip_templates",
    ]
    output[count_columns] = output[count_columns].fillna(0).astype(int)
    if output.duplicated(["route_id", "direction_id"]).any():
        raise CircularityError(
            "La clasificación produjo recorridos-sentidos duplicados."
        )
    if output["automatic_profile_model_change_allowed"].any():
        raise CircularityError(
            "La clasificación no puede cambiar perfiles automáticamente."
        )
    return output[CIRCULARITY_COLUMNS].sort_values(
        ["route_name", "direction_id"],
        kind="stable",
    ).reset_index(drop=True)
