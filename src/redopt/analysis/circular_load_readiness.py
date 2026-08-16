from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from redopt.analysis.load_profiles import (
    LoadProfileError,
    _circular_cut_sensitivity,
    _load_stop_crosswalk,
    _patterns_from_frame,
    _select_pattern,
)
from redopt.artifacts import DayScope
from redopt.utils import normalise_token

MINIMUM_STOP_HOMOLOGY_COVERAGE_PCT = 98.0
MINIMUM_CIRCULAR_SEQUENCE_COVERAGE_PCT = 95.0
MINIMUM_COVERAGE_GAIN_PCT_POINTS = 5.0
MAXIMUM_CUT_SENSITIVITY_PCT = 0.01
HIGH_PRIORITY_RECOVERED_TRIPS_PER_DAY = 1_000.0
MEDIUM_PRIORITY_RECOVERED_TRIPS_PER_DAY = 500.0


READINESS_SCHEMA = pa.schema(
    [
        ("period", pa.string()),
        ("reference_date", pa.string()),
        ("day_type", pa.string()),
        ("route_id", pa.string()),
        ("route_name", pa.string()),
        ("direction_id", pa.int8()),
        ("destination", pa.string()),
        ("circularity_evidence", pa.string()),
        ("circular_trip_share_pct", pa.float64()),
        ("operational_mapping_status", pa.string()),
        ("technical_service_count", pa.int16()),
        ("technical_service_codes", pa.string()),
        ("mapping_methods", pa.string()),
        ("service_days", pa.int16()),
        ("supply_status", pa.string()),
        ("scheduled_departures", pa.float64()),
        ("strict_od_trips_per_day", pa.float64()),
        ("stop_homologated_od_trips_per_day", pa.float64()),
        ("stop_homology_coverage_pct", pa.float64()),
        ("gtfs_reference", pa.string()),
        ("pattern_id", pa.string()),
        ("sequence_stops", pa.int16()),
        ("pattern_trip_templates", pa.int16()),
        ("linear_sequence_coverage_pct", pa.float64()),
        ("circular_sequence_coverage_pct", pa.float64()),
        ("linear_strict_coverage_pct", pa.float64()),
        ("circular_strict_coverage_pct", pa.float64()),
        ("coverage_gain_pct_points", pa.float64()),
        ("linear_mapped_od_trips_per_day", pa.float64()),
        ("circular_mapped_od_trips_per_day", pa.float64()),
        ("recovered_od_trips_per_day", pa.float64()),
        ("cut_sensitivity_max_coverage_delta_pct", pa.float64()),
        ("readiness_status", pa.string()),
        ("priority_tier", pa.string()),
        ("priority_score", pa.float64()),
        ("priority_rank", pa.int16()),
        ("recommendation", pa.string()),
        ("human_review_required", pa.bool_()),
        ("automatic_profile_generation_allowed", pa.bool_()),
    ]
)


class CircularLoadReadinessError(ValueError):
    """Indica que no puede auditarse la cartera de perfiles circulares."""


@dataclass(frozen=True)
class CircularLoadReadinessResult:
    circularity_path: str
    service_crosswalk_path: str
    od_path: str
    stop_crosswalk_path: str
    supply_path: str
    trip_sequence_path: str
    output_path: str
    csv_path: str
    report_path: str
    period: str
    reference_date: str
    day_type: str
    service_dates: list[str]
    confirmed_circular_route_directions: int
    operationally_mapped_route_directions: int
    route_directions_with_od: int
    ready_route_directions: int
    status_counts: dict[str, int]
    priority_counts: dict[str, int]
    thresholds: dict[str, float]
    top_ready_candidates: list[dict[str, object]]
    overall_status: str
    human_review_required: bool
    automatic_profile_generation_allowed: bool


def _require_paths(paths: tuple[tuple[Path, str], ...]) -> None:
    for path, label in paths:
        if not path.exists():
            raise CircularLoadReadinessError(
                f"No existe {label}: {path}"
            )


def _round_optional(value: object, decimals: int = 4) -> float | None:
    if value is None or pd.isna(value):
        return None
    return round(float(value), decimals)


def _pct(numerator: float, denominator: float) -> float | None:
    if denominator <= 0:
        return None
    return numerator / denominator * 100


def _load_circular_inventory(path: Path) -> pd.DataFrame:
    frame = pd.read_csv(
        path,
        dtype={"route_id": "string", "direction_id": "Int64"},
        encoding="utf-8-sig",
    )
    required = {
        "route_id",
        "route_name",
        "direction_id",
        "primary_destination",
        "circularity_status",
        "circularity_evidence",
        "circular_trip_share_pct",
        "automatic_profile_model_change_allowed",
    }
    missing = sorted(required - set(frame.columns))
    if missing:
        raise CircularLoadReadinessError(
            "Faltan columnas en la clasificación circular: "
            + ", ".join(missing)
        )
    selected = frame.loc[
        frame["circularity_status"].eq("CONFIRMED_CIRCULAR")
    ].copy()
    if selected.empty:
        raise CircularLoadReadinessError(
            "No hay sentidos confirmados como circulares."
        )
    if selected["direction_id"].isna().any():
        raise CircularLoadReadinessError(
            "Hay sentidos circulares con direction_id nulo."
        )
    selected["route_id"] = selected["route_id"].astype(str)
    selected["direction_id"] = selected["direction_id"].astype(int)
    if selected.duplicated(["route_id", "direction_id"]).any():
        raise CircularLoadReadinessError(
            "El inventario circular contiene claves duplicadas."
        )
    unsafe = (
        selected["automatic_profile_model_change_allowed"]
        .fillna("")
        .astype(str)
        .str.strip()
        .str.casefold()
        .isin({"true", "1", "yes", "sí", "si"})
    )
    if unsafe.any():
        raise CircularLoadReadinessError(
            "El inventario permite cambios automáticos de modelo."
        )
    return selected


def _load_service_mapping(
    path: Path,
    circular_keys: set[tuple[str, int]],
) -> pd.DataFrame:
    frame = pd.read_parquet(
        path,
        columns=[
            "period",
            "reference_date",
            "technical_service_code",
            "route_id",
            "direction_id",
            "mapping_method",
            "matched_to_operations",
        ],
    )
    frame = frame.loc[
        frame["matched_to_operations"].fillna(False)
        & frame["route_id"].notna()
        & frame["direction_id"].notna()
    ].copy()
    frame["route_id"] = frame["route_id"].astype(str)
    frame["direction_id"] = frame["direction_id"].astype(int)
    frame = frame.loc[
        [
            key in circular_keys
            for key in zip(
                frame["route_id"],
                frame["direction_id"],
                strict=True,
            )
        ]
    ].copy()
    frame["technical_service_code"] = (
        frame["technical_service_code"].astype(str)
    )
    unique_mapping = frame[
        [
            "technical_service_code",
            "route_id",
            "direction_id",
        ]
    ].drop_duplicates()
    conflicts = unique_mapping.duplicated(
        "technical_service_code",
        keep=False,
    )
    if conflicts.any():
        codes = sorted(
            unique_mapping.loc[
                conflicts,
                "technical_service_code",
            ].unique()
        )
        raise CircularLoadReadinessError(
            "Hay servicios técnicos asignados a más de un sentido: "
            + ", ".join(codes[:10])
        )
    return frame.drop_duplicates(
        [
            "technical_service_code",
            "route_id",
            "direction_id",
            "mapping_method",
        ]
    )


def _load_od(
    path: Path,
    technical_codes: list[str],
    day_type: str,
) -> tuple[pd.DataFrame, list[str]]:
    dataset = ds.dataset(path, format="parquet")
    day_filter = ds.field("day_type") == day_type
    service_dates = sorted(
        str(value)
        for value in set(
            dataset.to_table(
                columns=["service_date"],
                filter=day_filter,
            )
            .column("service_date")
            .to_pylist()
        )
    )
    if not technical_codes:
        return pd.DataFrame(), service_dates
    table = dataset.to_table(
        columns=[
            "service_date",
            "technical_service_code",
            "boarding_stop_id",
            "alighting_stop_id",
            "expanded_passenger_trips",
        ],
        filter=(
            day_filter
            & ds.field("technical_service_code").isin(technical_codes)
        ),
    )
    return table.to_pandas(), service_dates


def _readiness_status(
    *,
    has_mapping: bool,
    strict_od: float,
    scheduled_departures: float,
    pattern_error: str | None,
    stop_homology_coverage_pct: float | None,
    circular_sequence_coverage_pct: float | None,
    coverage_gain_pct_points: float | None,
    cut_sensitivity_pct: float | None,
) -> tuple[str, str]:
    if not has_mapping:
        return (
            "BLOCKED_NO_OPERATIONAL_MAPPING",
            "REVIEW_SERVICE_MAPPING",
        )
    if strict_od <= 0:
        return "BLOCKED_NO_OD", "REVIEW_OD_AVAILABILITY"
    if scheduled_departures <= 0:
        return "BLOCKED_NO_SUPPLY", "REVIEW_OPERATIONAL_SUPPLY"
    if pattern_error is not None:
        return "REVIEW_PATTERN_UNAVAILABLE", "REVIEW_GTFS_PATTERN"
    if (
        stop_homology_coverage_pct is None
        or stop_homology_coverage_pct
        < MINIMUM_STOP_HOMOLOGY_COVERAGE_PCT
    ):
        return "REVIEW_STOP_HOMOLOGY", "IMPROVE_STOP_HOMOLOGY"
    if (
        circular_sequence_coverage_pct is None
        or circular_sequence_coverage_pct
        < MINIMUM_CIRCULAR_SEQUENCE_COVERAGE_PCT
    ):
        return (
            "REVIEW_SEQUENCE_COVERAGE",
            "REVIEW_GTFS_SEQUENCE_COVERAGE",
        )
    if (
        cut_sensitivity_pct is None
        or cut_sensitivity_pct > MAXIMUM_CUT_SENSITIVITY_PCT
    ):
        return "REVIEW_CUT_SENSITIVITY", "REVIEW_CIRCULAR_CUT"
    if (
        coverage_gain_pct_points is None
        or coverage_gain_pct_points < MINIMUM_COVERAGE_GAIN_PCT_POINTS
    ):
        return "REVIEW_LOW_MATERIAL_GAIN", "KEEP_LINEAR_PENDING_REVIEW"
    return "READY", "GENERATE_AFTER_HUMAN_APPROVAL"


def _priority_tier(status: str, recovered: float) -> str:
    if status != "READY":
        return "NOT_READY"
    if recovered >= HIGH_PRIORITY_RECOVERED_TRIPS_PER_DAY:
        return "HIGH"
    if recovered >= MEDIUM_PRIORITY_RECOVERED_TRIPS_PER_DAY:
        return "MEDIUM"
    return "STANDARD"


def _top_candidates(frame: pd.DataFrame, top_n: int) -> list[dict[str, object]]:
    selected = frame.loc[
        frame["readiness_status"].eq("READY")
    ].sort_values(
        ["priority_rank", "route_id", "direction_id"],
        kind="stable",
    ).head(top_n)
    return [
        {
            "priority_rank": int(row.priority_rank),
            "route_id": str(row.route_id),
            "direction_id": int(row.direction_id),
            "destination": str(row.destination),
            "priority_tier": str(row.priority_tier),
            "strict_od_trips_per_day": round(
                float(row.strict_od_trips_per_day),
                4,
            ),
            "linear_sequence_coverage_pct": round(
                float(row.linear_sequence_coverage_pct),
                4,
            ),
            "circular_sequence_coverage_pct": round(
                float(row.circular_sequence_coverage_pct),
                4,
            ),
            "coverage_gain_pct_points": round(
                float(row.coverage_gain_pct_points),
                4,
            ),
            "recovered_od_trips_per_day": round(
                float(row.recovered_od_trips_per_day),
                4,
            ),
            "priority_score": round(float(row.priority_score), 4),
        }
        for row in selected.itertuples(index=False)
    ]


def audit_circular_load_readiness(
    *,
    circularity_path: Path,
    service_crosswalk_path: Path,
    od_path: Path,
    stop_crosswalk_path: Path,
    supply_path: Path,
    trip_sequence_path: Path,
    processed_dir: Path,
    reports_dir: Path,
    day_type: str = "LABORAL",
    top_n: int = 20,
) -> CircularLoadReadinessResult:
    """Prioriza perfiles circulares sin generarlos automáticamente."""
    _require_paths(
        (
            (circularity_path, "inventario de circularidad"),
            (service_crosswalk_path, "homologación de servicios"),
            (od_path, "Parquet OD"),
            (stop_crosswalk_path, "homologación de paradas"),
            (supply_path, "oferta operacional"),
            (trip_sequence_path, "secuencias GTFS"),
        )
    )
    selected_day_type = normalise_token(day_type)
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise CircularLoadReadinessError(
            "day_type debe ser LABORAL, SABADO o DOMINGO."
        )
    if top_n < 1 or top_n > 200:
        raise CircularLoadReadinessError(
            "top_n debe estar entre 1 y 200."
        )

    circularity = _load_circular_inventory(circularity_path)
    circular_keys = set(
        zip(
            circularity["route_id"],
            circularity["direction_id"],
            strict=True,
        )
    )
    mapping = _load_service_mapping(
        service_crosswalk_path,
        circular_keys,
    )
    periods = sorted(set(mapping["period"].dropna().astype(str)))
    reference_dates = sorted(
        set(mapping["reference_date"].dropna().astype(str))
    )
    if len(periods) != 1 or len(reference_dates) != 1:
        raise CircularLoadReadinessError(
            "La homologación debe tener un período y fecha únicos."
        )
    period = periods[0]
    reference_date = reference_dates[0]

    code_mapping = mapping[
        [
            "technical_service_code",
            "route_id",
            "direction_id",
        ]
    ].drop_duplicates()
    od, service_dates = _load_od(
        od_path,
        sorted(code_mapping["technical_service_code"].unique()),
        selected_day_type,
    )
    if not service_dates:
        raise CircularLoadReadinessError(
            f"No hay fechas OD para {selected_day_type}."
        )
    if not od.empty:
        od = od.merge(
            code_mapping,
            on="technical_service_code",
            how="inner",
            validate="many_to_one",
        )
    else:
        od = pd.DataFrame(
            columns=[
                "service_date",
                "technical_service_code",
                "boarding_stop_id",
                "alighting_stop_id",
                "expanded_passenger_trips",
                "route_id",
                "direction_id",
            ]
        )
    stop_crosswalk = _load_stop_crosswalk(stop_crosswalk_path)
    od["mapped_boarding_stop_id"] = od["boarding_stop_id"].map(
        stop_crosswalk
    )
    od["mapped_alighting_stop_id"] = od["alighting_stop_id"].map(
        stop_crosswalk
    )

    supply = pd.read_parquet(
        supply_path,
        columns=[
            "route_id",
            "direction_id",
            "day_type",
            "scheduled_departures",
        ],
    )
    supply["route_id"] = supply["route_id"].astype(str)
    supply["direction_id"] = pd.to_numeric(
        supply["direction_id"],
        errors="coerce",
    )
    supply["scheduled_departures"] = pd.to_numeric(
        supply["scheduled_departures"],
        errors="coerce",
    ).fillna(0.0)
    supply = supply.loc[
        supply["day_type"].astype(str).eq(selected_day_type)
        & supply["direction_id"].notna()
    ].copy()
    supply["direction_id"] = supply["direction_id"].astype(int)
    departures_by_key = supply.groupby(
        ["route_id", "direction_id"]
    )["scheduled_departures"].sum()

    sequence = pd.read_parquet(
        trip_sequence_path,
        columns=[
            "trip_id",
            "route_id",
            "direction_id",
            "stop_id",
            "stop_sequence_num",
            "stop_name",
        ],
    )
    sequence["route_id"] = sequence["route_id"].astype(str)
    sequence = sequence.loc[
        sequence["route_id"].isin(set(circularity["route_id"]))
    ]
    reference = (
        trip_sequence_path.parent.name
        if trip_sequence_path.parent.parent.name == "gtfs_snapshots"
        else "CURRENT"
    )
    patterns_by_route = {
        route_id: _patterns_from_frame(
            route_sequence,
            reference,
            is_primary_reference=True,
        )
        for route_id, route_sequence in sequence.groupby(
            "route_id",
            sort=False,
        )
    }
    # dict(groupby) no equivale a la comprensión: pandas expone las
    # claves de otra forma y el constructor falla.
    mapping_by_key = {  # noqa: C416
        key: group
        for key, group in mapping.groupby(
            ["route_id", "direction_id"],
            sort=False,
        )
    }
    od_by_key = {  # noqa: C416
        key: group
        for key, group in od.groupby(
            ["route_id", "direction_id"],
            sort=False,
        )
    }
    number_of_days = len(service_dates)
    rows: list[dict[str, object]] = []
    for circular in circularity.sort_values(
        ["route_id", "direction_id"],
        kind="stable",
    ).itertuples(index=False):
        key = (str(circular.route_id), int(circular.direction_id))
        mapped_services = mapping_by_key.get(key)
        has_mapping = mapped_services is not None
        technical_codes = (
            []
            if mapped_services is None
            else sorted(
                mapped_services["technical_service_code"]
                .astype(str)
                .unique()
            )
        )
        mapping_methods = (
            []
            if mapped_services is None
            else sorted(
                mapped_services["mapping_method"]
                .dropna()
                .astype(str)
                .unique()
            )
        )
        direction_od = od_by_key.get(key, od.iloc[0:0]).copy()
        strict_total = float(
            direction_od["expanded_passenger_trips"].sum()
        )
        stops_mapped = (
            direction_od["mapped_boarding_stop_id"].notna()
            & direction_od["mapped_alighting_stop_id"].notna()
        )
        homologated_od = direction_od.loc[stops_mapped].copy()
        homologated_total = float(
            homologated_od["expanded_passenger_trips"].sum()
        )
        stop_homology_pct = _pct(homologated_total, strict_total)
        scheduled_departures = float(
            departures_by_key.get(key, 0.0)
        )
        pattern = None
        pattern_error = None
        linear_coverage = None
        circular_coverage = None
        cut_sensitivity = None
        if homologated_total > 0:
            homologated_od["boarding_stop_id"] = homologated_od[
                "mapped_boarding_stop_id"
            ]
            homologated_od["alighting_stop_id"] = homologated_od[
                "mapped_alighting_stop_id"
            ]
            pair_flows = (
                homologated_od.groupby(
                    ["boarding_stop_id", "alighting_stop_id"],
                    as_index=False,
                )["expanded_passenger_trips"]
                .sum()
            )
            try:
                _, _, linear_coverage = _select_pattern(
                    patterns_by_route.get(key[0], []),
                    pair_flows,
                    key[1],
                    circular=False,
                )
                pattern, _, circular_coverage = _select_pattern(
                    patterns_by_route.get(key[0], []),
                    pair_flows,
                    key[1],
                    circular=True,
                )
                cut_sensitivity = _circular_cut_sensitivity(
                    pattern,
                    pair_flows,
                )
            except LoadProfileError as exc:
                pattern_error = str(exc)

        strict_per_day = strict_total / number_of_days
        homologated_per_day = homologated_total / number_of_days
        linear_mapped_per_day = (
            0.0
            if linear_coverage is None
            else homologated_per_day * linear_coverage / 100
        )
        circular_mapped_per_day = (
            0.0
            if circular_coverage is None
            else homologated_per_day * circular_coverage / 100
        )
        recovered_per_day = max(
            circular_mapped_per_day - linear_mapped_per_day,
            0.0,
        )
        gain = (
            None
            if linear_coverage is None or circular_coverage is None
            else circular_coverage - linear_coverage
        )
        linear_strict_coverage = _pct(
            linear_mapped_per_day,
            strict_per_day,
        )
        circular_strict_coverage = _pct(
            circular_mapped_per_day,
            strict_per_day,
        )
        status, recommendation = _readiness_status(
            has_mapping=has_mapping,
            strict_od=strict_total,
            scheduled_departures=scheduled_departures,
            pattern_error=pattern_error,
            stop_homology_coverage_pct=stop_homology_pct,
            circular_sequence_coverage_pct=circular_coverage,
            coverage_gain_pct_points=gain,
            cut_sensitivity_pct=cut_sensitivity,
        )
        priority_score = (
            0.0
            if circular_strict_coverage is None
            else recovered_per_day
            * circular_strict_coverage
            / 100
        )
        rows.append(
            {
                "period": period,
                "reference_date": reference_date,
                "day_type": selected_day_type,
                "route_id": key[0],
                "route_name": str(circular.route_name),
                "direction_id": key[1],
                "destination": str(circular.primary_destination),
                "circularity_evidence": str(
                    circular.circularity_evidence
                ),
                "circular_trip_share_pct": _round_optional(
                    circular.circular_trip_share_pct
                ),
                "operational_mapping_status": (
                    "MAPPED" if has_mapping else "NOT_MAPPED"
                ),
                "technical_service_count": len(technical_codes),
                "technical_service_codes": "|".join(technical_codes),
                "mapping_methods": "|".join(mapping_methods),
                "service_days": number_of_days,
                "supply_status": (
                    "AVAILABLE"
                    if scheduled_departures > 0
                    else "NO_SCHEDULED_DEPARTURES"
                ),
                "scheduled_departures": round(
                    scheduled_departures,
                    4,
                ),
                "strict_od_trips_per_day": round(strict_per_day, 4),
                "stop_homologated_od_trips_per_day": round(
                    homologated_per_day,
                    4,
                ),
                "stop_homology_coverage_pct": _round_optional(
                    stop_homology_pct
                ),
                "gtfs_reference": (
                    None if pattern is None else pattern.reference
                ),
                "pattern_id": (
                    None if pattern is None else pattern.pattern_id
                ),
                "sequence_stops": (
                    None if pattern is None else len(pattern.stop_ids)
                ),
                "pattern_trip_templates": (
                    None
                    if pattern is None
                    else pattern.trip_templates
                ),
                "linear_sequence_coverage_pct": _round_optional(
                    linear_coverage
                ),
                "circular_sequence_coverage_pct": _round_optional(
                    circular_coverage
                ),
                "linear_strict_coverage_pct": _round_optional(
                    linear_strict_coverage
                ),
                "circular_strict_coverage_pct": _round_optional(
                    circular_strict_coverage
                ),
                "coverage_gain_pct_points": _round_optional(gain),
                "linear_mapped_od_trips_per_day": round(
                    linear_mapped_per_day,
                    4,
                ),
                "circular_mapped_od_trips_per_day": round(
                    circular_mapped_per_day,
                    4,
                ),
                "recovered_od_trips_per_day": round(
                    recovered_per_day,
                    4,
                ),
                "cut_sensitivity_max_coverage_delta_pct": (
                    _round_optional(cut_sensitivity, 10)
                ),
                "readiness_status": status,
                "priority_tier": _priority_tier(
                    status,
                    recovered_per_day,
                ),
                "priority_score": round(priority_score, 4),
                "priority_rank": None,
                "recommendation": recommendation,
                "human_review_required": True,
                "automatic_profile_generation_allowed": False,
            }
        )

    output = pd.DataFrame(rows)
    ready_order = output.loc[
        output["readiness_status"].eq("READY")
    ].sort_values(
        [
            "priority_score",
            "recovered_od_trips_per_day",
            "route_id",
            "direction_id",
        ],
        ascending=[False, False, True, True],
        kind="stable",
    )
    output.loc[ready_order.index, "priority_rank"] = range(
        1,
        len(ready_order) + 1,
    )
    output = output.sort_values(
        [
            "readiness_status",
            "priority_rank",
            "route_id",
            "direction_id",
        ],
        na_position="last",
        kind="stable",
    ).reset_index(drop=True)
    output = output[[field.name for field in READINESS_SCHEMA]]

    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    scope = DayScope(reference_date, selected_day_type)
    name = "circular_load_readiness"
    output_path = scope.path(processed_dir, name, ".parquet")
    csv_path = scope.path(reports_dir, name, ".csv")
    report_path = scope.path(reports_dir, name, ".json")
    pq.write_table(
        pa.Table.from_pandas(
            output,
            schema=READINESS_SCHEMA,
            preserve_index=False,
            safe=True,
        ),
        output_path,
        compression="zstd",
    )
    output.to_csv(csv_path, index=False, encoding="utf-8-sig")

    status_counts = {
        str(key): int(value)
        for key, value in output["readiness_status"]
        .value_counts()
        .sort_index()
        .items()
    }
    priority_counts = {
        str(key): int(value)
        for key, value in output["priority_tier"]
        .value_counts()
        .sort_index()
        .items()
    }
    thresholds = {
        "minimum_stop_homology_coverage_pct": (
            MINIMUM_STOP_HOMOLOGY_COVERAGE_PCT
        ),
        "minimum_circular_sequence_coverage_pct": (
            MINIMUM_CIRCULAR_SEQUENCE_COVERAGE_PCT
        ),
        "minimum_coverage_gain_pct_points": (
            MINIMUM_COVERAGE_GAIN_PCT_POINTS
        ),
        "maximum_cut_sensitivity_pct": (
            MAXIMUM_CUT_SENSITIVITY_PCT
        ),
        "high_priority_recovered_trips_per_day": (
            HIGH_PRIORITY_RECOVERED_TRIPS_PER_DAY
        ),
        "medium_priority_recovered_trips_per_day": (
            MEDIUM_PRIORITY_RECOVERED_TRIPS_PER_DAY
        ),
    }
    result = CircularLoadReadinessResult(
        circularity_path=str(circularity_path),
        service_crosswalk_path=str(service_crosswalk_path),
        od_path=str(od_path),
        stop_crosswalk_path=str(stop_crosswalk_path),
        supply_path=str(supply_path),
        trip_sequence_path=str(trip_sequence_path),
        output_path=str(output_path),
        csv_path=str(csv_path),
        report_path=str(report_path),
        period=period,
        reference_date=reference_date,
        day_type=selected_day_type,
        service_dates=service_dates,
        confirmed_circular_route_directions=len(output),
        operationally_mapped_route_directions=int(
            output["operational_mapping_status"].eq("MAPPED").sum()
        ),
        route_directions_with_od=int(
            output["strict_od_trips_per_day"].gt(0).sum()
        ),
        ready_route_directions=int(
            output["readiness_status"].eq("READY").sum()
        ),
        status_counts=status_counts,
        priority_counts=priority_counts,
        thresholds=thresholds,
        top_ready_candidates=_top_candidates(output, top_n),
        overall_status=(
            "PORTFOLIO_REVIEW_REQUIRED"
            if output["readiness_status"].ne("READY").any()
            else "READY_FOR_HUMAN_APPROVAL"
        ),
        human_review_required=True,
        automatic_profile_generation_allowed=False,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
