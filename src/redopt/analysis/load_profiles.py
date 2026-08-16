from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from redopt.analysis.cyclic_profiles import (
    CyclicProfileError,
    build_cyclic_flow_arrays,
    normalise_cycle,
    pair_position_circular,
)
from redopt.analysis.route_demand import (
    _available_route_text,
    _destination_lookup,
)
from redopt.analysis.supply_demand import (
    _assign_periods,
    _period_catalog,
    _ratio,
)
from redopt.analysis.uncertainty import (
    MEAN_CI_METHOD,
    MEAN_CI_NOMINAL_COVERAGE_PCT,
    MINIMUM_SERVICE_DAYS_FOR_MEAN_CI,
    WIDE_MEAN_CI_RELATIVE_WIDTH_PCT,
    summarize_nonnegative_mean_ci95,
)
from redopt.artifacts import ProfileScope
from redopt.utils import normalise_token

LOAD_PROFILE_SCHEMA = pa.schema(
    [
        ("period", pa.string()),
        ("reference_date", pa.string()),
        ("day_type", pa.string()),
        ("service_days", pa.int16()),
        ("route_id", pa.string()),
        ("direction_id", pa.int8()),
        ("destination", pa.string()),
        ("gtfs_reference", pa.string()),
        ("pattern_id", pa.string()),
        ("pattern_trip_templates", pa.int16()),
        ("sequence_stops", pa.int16()),
        ("profile_model", pa.string()),
        ("model_selection_method", pa.string()),
        ("circularity_status", pa.string()),
        ("closing_segment_included", pa.bool_()),
        ("cut_stop_id", pa.string()),
        ("sequence_coverage_pct", pa.float64()),
        ("linear_baseline_sequence_coverage_pct", pa.float64()),
        ("coverage_gain_pct_points", pa.float64()),
        ("cut_sensitivity_max_coverage_delta_pct", pa.float64()),
        ("period_code", pa.string()),
        ("period_order", pa.int8()),
        ("start_time", pa.string()),
        ("end_time", pa.string()),
        ("segment_index", pa.int16()),
        ("from_stop_id", pa.string()),
        ("from_stop_name", pa.string()),
        ("to_stop_id", pa.string()),
        ("to_stop_name", pa.string()),
        ("average_boardings_at_from_stop", pa.float64()),
        ("average_alightings_at_from_stop", pa.float64()),
        ("average_passenger_crossings_per_day", pa.float64()),
        ("daily_passenger_crossings_std", pa.float64()),
        ("average_passenger_crossings_standard_error", pa.float64()),
        ("average_passenger_crossings_ci95_lower", pa.float64()),
        ("average_passenger_crossings_ci95_upper", pa.float64()),
        (
            "average_passenger_crossings_ci95_relative_width_pct",
            pa.float64(),
        ),
        ("sampling_uncertainty_status", pa.string()),
        ("sampling_uncertainty_method", pa.string()),
        ("empirical_calibration_available", pa.bool_()),
        ("calibration_status", pa.string()),
        ("scheduled_departures", pa.float64()),
        ("average_places_per_departure", pa.float64()),
        ("estimated_passengers_per_departure", pa.float64()),
        ("estimated_passengers_per_departure_ci95_lower", pa.float64()),
        ("estimated_passengers_per_departure_ci95_upper", pa.float64()),
        ("estimated_load_factor_pct", pa.float64()),
        ("estimated_load_factor_ci95_lower_pct", pa.float64()),
        ("estimated_load_factor_ci95_upper_pct", pa.float64()),
        ("diagnostic_status", pa.string()),
    ]
)


class LoadProfileError(ValueError):
    """Indica que no es posible estimar un perfil de carga auditable."""


@dataclass(frozen=True)
class RouteLoadProfileResult:
    od_path: str
    stop_crosswalk_path: str
    crosswalk_path: str
    supply_path: str
    route_circularity_path: str | None
    output_path: str
    report_path: str
    period: str
    reference_date: str
    day_type: str
    route_id: str
    selected_direction_id: int | None
    profile_model: str
    model_selection_method: str
    service_dates: list[str]
    average_strict_passenger_trips: float
    average_stop_homologated_passenger_trips: float
    stop_homology_coverage_pct: float
    average_mapped_passenger_trips: float
    linear_baseline_average_mapped_passenger_trips: float
    average_recovered_passenger_trips: float
    sequence_coverage_pct: float
    linear_baseline_sequence_coverage_pct: float
    coverage_gain_pct_points: float
    cut_sensitivity_max_coverage_delta_pct: float
    output_rows: int
    maximum_balance_error: float
    sampling_uncertainty_method: str
    sampling_uncertainty_nominal_coverage_pct: float
    sampling_uncertainty_minimum_service_days: int
    sampling_uncertainty_eligible_rows: int
    sampling_uncertainty_estimated_rows: int
    sampling_uncertainty_zero_variance_rows: int
    sampling_uncertainty_insufficient_days_rows: int
    sampling_uncertainty_no_mapped_passenger_rows: int
    sampling_uncertainty_wide_interval_threshold_pct: float
    sampling_uncertainty_wide_interval_rows: int
    sampling_uncertainty_median_relative_ci95_width_pct: float | None
    empirical_calibration_available: bool
    calibration_status: str
    calibration_reason: str
    directions: list[dict[str, object]]


@dataclass(frozen=True)
class _Pattern:
    reference: str
    direction_id: int
    stop_ids: tuple[str, ...]
    stop_names: tuple[str, ...]
    trip_templates: int
    is_primary_reference: bool = False

    @property
    def pattern_id(self) -> str:
        digest = hashlib.sha256()
        digest.update("\x1f".join(self.stop_ids).encode("utf-8"))
        return digest.hexdigest()[:12]


def _pct(numerator: float, denominator: float) -> float:
    return 100.0 if denominator == 0 else numerator / denominator * 100


def _clean_code(value: object) -> str:
    if pd.isna(value):
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def _pair_position(
    stop_ids: tuple[str, ...],
    origin: str,
    destination: str,
) -> tuple[int, int] | None:
    candidates = [
        (destination_index - origin_index, origin_index, destination_index)
        for origin_index, stop_id in enumerate(stop_ids)
        if stop_id == origin
        for destination_index in range(origin_index + 1, len(stop_ids))
        if stop_ids[destination_index] == destination
    ]
    if not candidates:
        return None
    _, origin_index, destination_index = min(candidates)
    return origin_index, destination_index


def _as_circular_pattern(pattern: _Pattern) -> _Pattern:
    try:
        stop_ids, stop_names = normalise_cycle(
            pattern.stop_ids,
            pattern.stop_names,
        )
    except CyclicProfileError as exc:
        raise LoadProfileError(str(exc)) from None
    return _Pattern(
        reference=pattern.reference,
        direction_id=pattern.direction_id,
        stop_ids=stop_ids,
        stop_names=stop_names,
        trip_templates=pattern.trip_templates,
        is_primary_reference=pattern.is_primary_reference,
    )


def _map_pattern_pairs(
    stop_ids: tuple[str, ...],
    pair_flows: pd.DataFrame,
    *,
    circular: bool,
) -> tuple[dict[tuple[str, str], tuple[int, int]], float]:
    positions: dict[tuple[str, str], tuple[int, int]] = {}
    mapped_flow = 0.0
    position_function = (
        pair_position_circular if circular else _pair_position
    )
    for row in pair_flows.itertuples(index=False):
        key = (str(row.boarding_stop_id), str(row.alighting_stop_id))
        position = position_function(stop_ids, *key)
        if position is not None:
            positions[key] = position
            mapped_flow += float(row.expanded_passenger_trips)
    return positions, mapped_flow


def _circular_cut_sensitivity(
    pattern: _Pattern,
    pair_flows: pd.DataFrame,
) -> float:
    total_flow = float(pair_flows["expanded_passenger_trips"].sum())
    stop_count = len(pattern.stop_ids)
    cut_indices = sorted(
        {
            0,
            stop_count // 4,
            stop_count // 2,
            stop_count * 3 // 4,
        }
    )
    coverages = []
    for cut_index in cut_indices:
        rotated = (
            pattern.stop_ids[cut_index:]
            + pattern.stop_ids[:cut_index]
        )
        _, mapped_flow = _map_pattern_pairs(
            rotated,
            pair_flows,
            circular=True,
        )
        coverages.append(_pct(mapped_flow, total_flow))
    return max(coverages, default=0.0) - min(
        coverages,
        default=0.0,
    )


def _load_route_circularity(
    path: Path,
    route_id: str,
) -> dict[int, dict[str, object]]:
    if not path.exists():
        raise LoadProfileError(
            f"No existe la clasificación de circularidad: {path}"
        )
    frame = pd.read_csv(
        path,
        dtype={"route_id": "string", "direction_id": "Int64"},
        encoding="utf-8-sig",
    )
    required = {
        "route_id",
        "direction_id",
        "circularity_status",
        "circular_trip_share_pct",
        "load_profile_model_status",
        "automatic_profile_model_change_allowed",
    }
    missing = sorted(required - set(frame.columns))
    if missing:
        raise LoadProfileError(
            "Faltan columnas en la clasificación circular: "
            + ", ".join(missing)
        )
    selected = frame.loc[
        frame["route_id"].astype(str).str.casefold().eq(
            route_id.casefold()
        )
    ].copy()
    if selected.empty:
        raise LoadProfileError(
            f"No hay clasificación circular para {route_id}."
        )
    if selected["direction_id"].isna().any():
        raise LoadProfileError(
            f"La clasificación circular de {route_id} tiene sentidos nulos."
        )
    selected["direction_id"] = selected["direction_id"].astype(int)
    if selected.duplicated("direction_id").any():
        raise LoadProfileError(
            f"La clasificación circular de {route_id} está duplicada."
        )
    unsafe = (
        selected["automatic_profile_model_change_allowed"]
        .fillna("")
        .astype(str)
        .str.strip()
        .str.casefold()
        .ne("false")
    )
    if unsafe.any():
        raise LoadProfileError(
            "La clasificación circular no conserva el bloqueo de "
            "cambio automático."
        )
    return {
        int(row.direction_id): row._asdict()
        for row in selected.itertuples(index=False)
    }


def _patterns_from_frame(
    frame: pd.DataFrame,
    reference: str,
    *,
    is_primary_reference: bool = False,
) -> list[_Pattern]:
    if frame.empty:
        return []
    frame = frame.dropna(
        subset=["trip_id", "direction_id", "stop_id", "stop_sequence_num"]
    ).copy()
    frame["direction_id"] = pd.to_numeric(
        frame["direction_id"],
        errors="coerce",
    )
    frame = frame.loc[frame["direction_id"].isin([0, 1])]
    frame["stop_sequence_num"] = pd.to_numeric(
        frame["stop_sequence_num"],
        errors="coerce",
    )
    frame = frame.dropna(subset=["stop_sequence_num"])
    sequences: dict[
        tuple[int, tuple[str, ...], tuple[str, ...]],
        int,
    ] = {}
    for (direction_id, _trip_id), trip in frame.groupby(
        ["direction_id", "trip_id"],
        sort=False,
    ):
        ordered = trip.sort_values("stop_sequence_num", kind="stable")
        stop_ids = tuple(ordered["stop_id"].map(_clean_code))
        if len(stop_ids) < 2 or any(not stop_id for stop_id in stop_ids):
            continue
        if "stop_name" in ordered:
            stop_names = tuple(
                (
                    _clean_code(name)
                    if _clean_code(name)
                    else stop_id
                )
                for name, stop_id in zip(
                    ordered["stop_name"],
                    stop_ids,
                    strict=True,
                )
            )
        else:
            stop_names = stop_ids
        key = (int(direction_id), stop_ids, stop_names)
        sequences[key] = sequences.get(key, 0) + 1
    return [
        _Pattern(
            reference=reference,
            direction_id=direction_id,
            stop_ids=stop_ids,
            stop_names=stop_names,
            trip_templates=count,
            is_primary_reference=is_primary_reference,
        )
        for (direction_id, stop_ids, stop_names), count in sequences.items()
    ]


def _current_patterns(
    trip_sequence_path: Path,
    route_id: str,
) -> list[_Pattern]:
    try:
        frame = pd.read_parquet(
            trip_sequence_path,
            columns=[
                "trip_id",
                "route_id",
                "direction_id",
                "stop_id",
                "stop_sequence_num",
                "stop_name",
            ],
            filters=[("route_id", "==", route_id)],
        )
    except (ValueError, TypeError):
        frame = pd.read_parquet(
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
        frame = frame.loc[
            frame["route_id"].astype(str).str.casefold().eq(
                route_id.casefold()
            )
        ]
    reference = (
        trip_sequence_path.parent.name
        if trip_sequence_path.parent.parent.name == "gtfs_snapshots"
        else "CURRENT"
    )
    return _patterns_from_frame(
        frame,
        reference,
        is_primary_reference=True,
    )


def _historical_patterns(
    gtfs_dir: Path,
    route_id: str,
) -> list[_Pattern]:
    trips_path = gtfs_dir / "trips.txt"
    stop_times_path = gtfs_dir / "stop_times.txt"
    stops_path = gtfs_dir / "stops.txt"
    if not all(path.exists() for path in (trips_path, stop_times_path)):
        return []
    trips = pd.read_csv(
        trips_path,
        dtype="string",
        usecols=["route_id", "trip_id", "direction_id"],
    )
    trips = trips.loc[
        trips["route_id"].astype(str).str.casefold().eq(
            route_id.casefold()
        )
    ]
    if trips.empty:
        return []
    trip_ids = set(trips["trip_id"].dropna().astype(str))
    selected_chunks = []
    for chunk in pd.read_csv(
        stop_times_path,
        dtype="string",
        usecols=["trip_id", "stop_id", "stop_sequence"],
        chunksize=250_000,
    ):
        selected = chunk.loc[chunk["trip_id"].isin(trip_ids)]
        if not selected.empty:
            selected_chunks.append(selected)
    if not selected_chunks:
        return []
    stop_times = pd.concat(selected_chunks, ignore_index=True).rename(
        columns={"stop_sequence": "stop_sequence_num"}
    )
    frame = stop_times.merge(
        trips[["trip_id", "direction_id"]],
        on="trip_id",
        how="inner",
        validate="many_to_one",
    )
    if stops_path.exists():
        stops = pd.read_csv(
            stops_path,
            dtype="string",
            usecols=["stop_id", "stop_name"],
        ).drop_duplicates("stop_id")
        frame = frame.merge(
            stops,
            on="stop_id",
            how="left",
            validate="many_to_one",
        )
    reference = gtfs_dir.name
    return _patterns_from_frame(frame, reference)


def _select_pattern(
    patterns: list[_Pattern],
    pair_flows: pd.DataFrame,
    direction_id: int,
    *,
    circular: bool = False,
) -> tuple[_Pattern, dict[tuple[str, str], tuple[int, int]], float]:
    candidates = [
        pattern
        for pattern in patterns
        if pattern.direction_id == direction_id
    ]
    if not candidates:
        raise LoadProfileError(
            f"No hay secuencias GTFS para el sentido {direction_id}."
        )
    total_flow = float(pair_flows["expanded_passenger_trips"].sum())
    scored = []
    for source_pattern in candidates:
        pattern = (
            _as_circular_pattern(source_pattern)
            if circular
            else source_pattern
        )
        positions, mapped_flow = _map_pattern_pairs(
            pattern.stop_ids,
            pair_flows,
            circular=circular,
        )
        scored.append(
            (
                mapped_flow,
                pattern.is_primary_reference,
                pattern.trip_templates,
                len(pattern.stop_ids),
                pattern,
                positions,
            )
        )
    (
        mapped_flow,
        _is_primary,
        _trip_templates,
        _stops,
        selected,
        positions,
    ) = max(scored, key=lambda item: item[:4])
    return selected, positions, _pct(mapped_flow, total_flow)


def _load_mapping(
    crosswalk_path: Path,
    route_query: str,
    direction_id: int | None,
) -> tuple[str, str, str, pd.DataFrame]:
    crosswalk = pd.read_parquet(
        crosswalk_path,
        columns=[
            "period",
            "reference_date",
            "technical_service_code",
            "route_id",
            "direction_id",
            "matched_to_operations",
            "mapping_method",
        ],
    )
    mapped = crosswalk.loc[
        crosswalk["matched_to_operations"]
        & crosswalk["route_id"].notna()
        & crosswalk["direction_id"].notna()
    ].copy()
    selected = mapped.loc[
        mapped["route_id"].astype(str).str.casefold().eq(
            route_query.strip().casefold()
        )
    ].copy()
    if selected.empty:
        raise LoadProfileError(
            f"No se encontró el recorrido '{route_query}'. "
            f"Ejemplos: {_available_route_text(mapped)}"
        )
    route_ids = selected["route_id"].astype(str).unique()
    if len(route_ids) != 1:
        raise LoadProfileError(
            "La consulta coincide con más de un recorrido canónico."
        )
    route_id = route_ids[0]
    if direction_id is not None:
        selected = selected.loc[
            selected["direction_id"].astype(int).eq(direction_id)
        ]
        if selected.empty:
            raise LoadProfileError(
                f"El recorrido {route_id} no tiene sentido {direction_id} "
                "en la homologación."
            )
    periods = sorted(set(selected["period"].dropna().astype(str)))
    dates = sorted(
        set(selected["reference_date"].dropna().astype(str))
    )
    if len(periods) != 1 or len(dates) != 1:
        raise LoadProfileError(
            "La homologación debe tener un período y fecha únicos."
        )
    return route_id, periods[0], dates[0], selected


def _load_od(
    od_path: Path,
    technical_codes: list[str],
    day_type: str,
) -> tuple[pd.DataFrame, list[str]]:
    dataset = ds.dataset(od_path, format="parquet")
    day_filter = ds.field("day_type") == day_type
    service_dates = sorted(
        set(
            dataset.to_table(
                columns=["service_date"],
                filter=day_filter,
            )
            .column("service_date")
            .to_pylist()
        )
    )
    table = dataset.to_table(
        columns=[
            "service_date",
            "technical_service_code",
            "boarding_stop_id",
            "alighting_stop_id",
            "boarding_half_hour_index",
            "observed_stage_records",
            "expanded_passenger_trips",
        ],
        filter=(
            day_filter
            & ds.field("technical_service_code").isin(technical_codes)
        ),
    )
    return table.to_pandas(), service_dates


def _load_stop_crosswalk(path: Path) -> dict[str, str]:
    frame = pd.read_parquet(
        path,
        columns=[
            "mode",
            "stop_internal_id",
            "stop_id",
            "gtfs_match_status",
        ],
    )
    frame = frame.loc[
        frame["mode"].eq("BUS")
        & frame["stop_internal_id"].notna()
        & frame["stop_id"].notna()
        & frame["gtfs_match_status"].isin(["CURRENT", "HISTORICAL"]),
        ["stop_internal_id", "stop_id"],
    ].drop_duplicates()
    duplicates = frame.duplicated("stop_internal_id", keep=False)
    if duplicates.any():
        raise LoadProfileError(
            "La homologación de paradas tiene códigos internos ambiguos."
        )
    return {
        str(row.stop_internal_id).strip(): str(row.stop_id).strip()
        for row in frame.itertuples(index=False)
    }


def _aggregate_supply(supply: pd.DataFrame) -> pd.DataFrame:
    return (
        supply.groupby(
            [
                "direction_id",
                "period_code",
                "period_order",
                "start_time",
                "end_time",
            ],
            as_index=False,
        )
        .agg(
            scheduled_departures=("scheduled_departures", "sum"),
            scheduled_capacity_places=(
                "capacity_places_per_period",
                "sum",
            ),
        )
        .assign(
            average_places_per_departure=lambda frame: [
                _ratio(capacity, departures)
                for capacity, departures in zip(
                    frame["scheduled_capacity_places"],
                    frame["scheduled_departures"],
                    strict=True,
                )
            ]
        )
    )


def _profile_flow_arrays(
    *,
    stop_count: int,
    period_flow_values: list[tuple[int, int, float]],
    is_circular: bool,
) -> tuple[list[float], list[float], list[float], float]:
    if is_circular:
        try:
            cyclic = build_cyclic_flow_arrays(
                stop_count,
                period_flow_values,
            )
        except CyclicProfileError as exc:
            raise LoadProfileError(str(exc)) from None
        return (
            list(cyclic.boardings),
            list(cyclic.alightings),
            list(cyclic.segment_loads),
            cyclic.maximum_conservation_error,
        )

    difference = [0.0] * stop_count
    boardings = [0.0] * stop_count
    alightings = [0.0] * stop_count
    for origin_index, destination_index, value in period_flow_values:
        difference[origin_index] += value
        difference[destination_index] -= value
        boardings[origin_index] += value
        alightings[destination_index] += value
    load = 0.0
    segment_loads = []
    for segment_index in range(stop_count - 1):
        load += difference[segment_index]
        segment_loads.append(load)
    final_balance = load + difference[-1]
    return boardings, alightings, segment_loads, abs(final_balance)


def _build_direction_profile(
    od: pd.DataFrame,
    supply: pd.DataFrame,
    pattern: _Pattern,
    pair_positions: dict[tuple[str, str], tuple[int, int]],
    *,
    period: str,
    reference_date: str,
    day_type: str,
    service_dates: list[str],
    route_id: str,
    destination: str,
    sequence_coverage_pct: float,
    profile_model: str,
    model_selection_method: str,
    circularity_status: str,
    linear_baseline_sequence_coverage_pct: float,
    cut_sensitivity_max_coverage_delta_pct: float,
) -> tuple[pd.DataFrame, float, list[dict[str, object]]]:
    service_dates = [str(value) for value in service_dates]
    service_days = len(service_dates)
    if service_days == 0:
        raise LoadProfileError(
            "No hay fechas de servicio para estimar el perfil."
        )
    selected = od.copy()
    selected["service_date"] = selected["service_date"].astype(str)
    keys = list(
        zip(
            selected["boarding_stop_id"].astype(str),
            selected["alighting_stop_id"].astype(str),
            strict=True,
        )
    )
    selected["origin_index"] = [
        pair_positions.get(key, (None, None))[0] for key in keys
    ]
    selected["destination_index"] = [
        pair_positions.get(key, (None, None))[1] for key in keys
    ]
    selected = selected.dropna(
        subset=["origin_index", "destination_index"]
    )
    selected["origin_index"] = selected["origin_index"].astype(int)
    selected["destination_index"] = selected[
        "destination_index"
    ].astype(int)
    grouped = (
        selected.groupby(
            [
                "service_date",
                "period_code",
                "period_order",
                "origin_index",
                "destination_index",
            ],
            as_index=False,
        )["expanded_passenger_trips"]
        .sum()
    )
    scheduled = _aggregate_supply(supply)
    rows: list[dict[str, object]] = []
    balance_errors = []
    peak_periods = []
    stop_count = len(pattern.stop_ids)
    is_circular = profile_model == "CIRCULAR"
    coverage_gain_pct_points = (
        sequence_coverage_pct
        - linear_baseline_sequence_coverage_pct
    )
    for supply_row in scheduled.sort_values(
        "period_order"
    ).itertuples(index=False):
        period_flows = grouped.loc[
            grouped["period_code"].eq(supply_row.period_code)
            & grouped["period_order"].eq(supply_row.period_order)
        ]
        daily_boardings: list[list[float]] = []
        daily_alightings: list[list[float]] = []
        daily_segment_loads: list[list[float]] = []
        for service_date in service_dates:
            date_flows = period_flows.loc[
                period_flows["service_date"].eq(service_date)
            ]
            period_flow_values = [
                (
                    int(flow.origin_index),
                    int(flow.destination_index),
                    float(flow.expanded_passenger_trips),
                )
                for flow in date_flows.itertuples(index=False)
            ]
            (
                date_boardings,
                date_alightings,
                date_segment_loads,
                date_balance_error,
            ) = _profile_flow_arrays(
                stop_count=stop_count,
                period_flow_values=period_flow_values,
                is_circular=is_circular,
            )
            daily_boardings.append(date_boardings)
            daily_alightings.append(date_alightings)
            daily_segment_loads.append(date_segment_loads)
            balance_errors.append(date_balance_error)

        segment_count = stop_count if is_circular else stop_count - 1
        boardings = [
            sum(values[index] for values in daily_boardings) / service_days
            for index in range(stop_count)
        ]
        alightings = [
            sum(values[index] for values in daily_alightings) / service_days
            for index in range(stop_count)
        ]
        segment_summaries = [
            summarize_nonnegative_mean_ci95(
                [
                    values[segment_index]
                    for values in daily_segment_loads
                ],
                no_signal_status="NO_MAPPED_PASSENGERS",
            )
            for segment_index in range(segment_count)
        ]
        segment_loads = [summary.mean for summary in segment_summaries]

        for segment_index, load in enumerate(segment_loads):
            uncertainty = segment_summaries[segment_index]
            to_index = (
                (segment_index + 1) % stop_count
                if is_circular
                else segment_index + 1
            )
            departures = float(supply_row.scheduled_departures)
            capacity = float(supply_row.scheduled_capacity_places)
            diagnostic_status = (
                "COMPARABLE"
                if departures > 0 and load > 0
                else "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
                if departures <= 0 and load > 0
                else "SUPPLY_WITHOUT_MAPPED_PASSENGERS"
                if departures > 0
                else "INACTIVE"
            )
            rows.append(
                {
                    "period": period,
                    "reference_date": reference_date,
                    "day_type": day_type,
                    "service_days": service_days,
                    "route_id": route_id,
                    "direction_id": pattern.direction_id,
                    "destination": destination,
                    "gtfs_reference": pattern.reference,
                    "pattern_id": pattern.pattern_id,
                    "pattern_trip_templates": pattern.trip_templates,
                    "sequence_stops": stop_count,
                    "profile_model": profile_model,
                    "model_selection_method": model_selection_method,
                    "circularity_status": circularity_status,
                    "closing_segment_included": is_circular,
                    "cut_stop_id": (
                        pattern.stop_ids[0] if is_circular else None
                    ),
                    "sequence_coverage_pct": sequence_coverage_pct,
                    "linear_baseline_sequence_coverage_pct": (
                        linear_baseline_sequence_coverage_pct
                    ),
                    "coverage_gain_pct_points": (
                        coverage_gain_pct_points
                    ),
                    "cut_sensitivity_max_coverage_delta_pct": (
                        cut_sensitivity_max_coverage_delta_pct
                    ),
                    "period_code": str(supply_row.period_code),
                    "period_order": int(supply_row.period_order),
                    "start_time": str(supply_row.start_time),
                    "end_time": str(supply_row.end_time),
                    "segment_index": segment_index,
                    "from_stop_id": pattern.stop_ids[segment_index],
                    "from_stop_name": pattern.stop_names[segment_index],
                    "to_stop_id": pattern.stop_ids[to_index],
                    "to_stop_name": pattern.stop_names[to_index],
                    "average_boardings_at_from_stop": boardings[
                        segment_index
                    ],
                    "average_alightings_at_from_stop": alightings[
                        segment_index
                    ],
                    "average_passenger_crossings_per_day": load,
                    "daily_passenger_crossings_std": (
                        uncertainty.sample_std
                    ),
                    "average_passenger_crossings_standard_error": (
                        uncertainty.standard_error
                    ),
                    "average_passenger_crossings_ci95_lower": (
                        uncertainty.lower
                    ),
                    "average_passenger_crossings_ci95_upper": (
                        uncertainty.upper
                    ),
                    "average_passenger_crossings_ci95_relative_width_pct": (
                        uncertainty.relative_width_pct
                    ),
                    "sampling_uncertainty_status": uncertainty.status,
                    "sampling_uncertainty_method": MEAN_CI_METHOD,
                    "empirical_calibration_available": False,
                    "calibration_status": "NOT_EMPIRICALLY_CALIBRATED",
                    "scheduled_departures": departures,
                    "average_places_per_departure": _ratio(
                        capacity,
                        departures,
                    ),
                    "estimated_passengers_per_departure": _ratio(
                        load,
                        departures,
                    ),
                    "estimated_passengers_per_departure_ci95_lower": (
                        None
                        if uncertainty.lower is None or departures <= 0
                        else uncertainty.lower / departures
                    ),
                    "estimated_passengers_per_departure_ci95_upper": (
                        None
                        if uncertainty.upper is None or departures <= 0
                        else uncertainty.upper / departures
                    ),
                    "estimated_load_factor_pct": (
                        None if capacity <= 0 else load / capacity * 100
                    ),
                    "estimated_load_factor_ci95_lower_pct": (
                        None
                        if uncertainty.lower is None or capacity <= 0
                        else uncertainty.lower / capacity * 100
                    ),
                    "estimated_load_factor_ci95_upper_pct": (
                        None
                        if uncertainty.upper is None or capacity <= 0
                        else uncertainty.upper / capacity * 100
                    ),
                    "diagnostic_status": diagnostic_status,
                }
            )
        if segment_loads:
            peak_index = max(
                range(len(segment_loads)),
                key=segment_loads.__getitem__,
            )
            peak_load = segment_loads[peak_index]
            peak_uncertainty = segment_summaries[peak_index]
            peak_to_index = (
                (peak_index + 1) % stop_count
                if is_circular
                else peak_index + 1
            )
            peak_periods.append(
                {
                    "period_code": str(supply_row.period_code),
                    "time_range": (
                        f"{supply_row.start_time}-{supply_row.end_time}"
                    ),
                    "peak_segment_index": peak_index,
                    "from_stop_id": pattern.stop_ids[peak_index],
                    "from_stop_name": pattern.stop_names[peak_index],
                    "to_stop_id": pattern.stop_ids[peak_to_index],
                    "to_stop_name": pattern.stop_names[peak_to_index],
                    "average_passenger_crossings_per_day": round(
                        peak_load,
                        4,
                    ),
                    "average_passenger_crossings_ci95_lower": (
                        None
                        if peak_uncertainty.lower is None
                        else round(peak_uncertainty.lower, 4)
                    ),
                    "average_passenger_crossings_ci95_upper": (
                        None
                        if peak_uncertainty.upper is None
                        else round(peak_uncertainty.upper, 4)
                    ),
                    "sampling_uncertainty_status": (
                        peak_uncertainty.status
                    ),
                    "scheduled_departures": round(
                        float(supply_row.scheduled_departures),
                        4,
                    ),
                    "estimated_passengers_per_departure": (
                        None
                        if supply_row.scheduled_departures <= 0
                        else round(
                            peak_load
                            / float(supply_row.scheduled_departures),
                            4,
                        )
                    ),
                    "estimated_load_factor_pct": (
                        None
                        if supply_row.scheduled_capacity_places <= 0
                        else round(
                            peak_load
                            / float(
                                supply_row.scheduled_capacity_places
                            )
                            * 100,
                            4,
                        )
                    ),
                    "estimated_load_factor_ci95_lower_pct": (
                        None
                        if peak_uncertainty.lower is None
                        or supply_row.scheduled_capacity_places <= 0
                        else round(
                            peak_uncertainty.lower
                            / float(
                                supply_row.scheduled_capacity_places
                            )
                            * 100,
                            4,
                        )
                    ),
                    "estimated_load_factor_ci95_upper_pct": (
                        None
                        if peak_uncertainty.upper is None
                        or supply_row.scheduled_capacity_places <= 0
                        else round(
                            peak_uncertainty.upper
                            / float(
                                supply_row.scheduled_capacity_places
                            )
                            * 100,
                            4,
                        )
                    ),
                }
            )
    return (
        pd.DataFrame(rows),
        max(balance_errors, default=0.0),
        peak_periods,
    )


def build_route_load_profile(
    od_path: Path,
    stop_crosswalk_path: Path,
    crosswalk_path: Path,
    supply_path: Path,
    trip_sequence_path: Path,
    route_catalog_path: Path,
    processed_dir: Path,
    reports_dir: Path,
    *,
    route_query: str,
    day_type: str = "LABORAL",
    direction_id: int | None = None,
    profile_model: str = "LINEAR",
    route_circularity_path: Path | None = None,
    historical_gtfs_dirs: list[Path] | None = None,
) -> RouteLoadProfileResult:
    """Estima carga media por tramo con bajadas y una secuencia GTFS."""
    if direction_id not in {None, 0, 1}:
        raise LoadProfileError("direction_id debe ser 0 o 1.")
    selected_profile_model = normalise_token(profile_model)
    if selected_profile_model not in {"LINEAR", "CIRCULAR"}:
        raise LoadProfileError(
            "profile_model debe ser LINEAR o CIRCULAR."
        )
    if (
        selected_profile_model == "CIRCULAR"
        and route_circularity_path is None
    ):
        raise LoadProfileError(
            "El modelo CIRCULAR requiere route_circularity_path."
        )
    model_selection_method = (
        "EXPLICIT_CIRCULAR"
        if selected_profile_model == "CIRCULAR"
        else "DEFAULT_SAFE_LINEAR"
    )
    for path, label in (
        (od_path, "Parquet OD"),
        (stop_crosswalk_path, "homologación de paradas"),
        (crosswalk_path, "homologación de servicios"),
        (supply_path, "oferta operacional"),
        (trip_sequence_path, "secuencia GTFS vigente"),
        (route_catalog_path, "catálogo de recorridos"),
    ):
        if not path.exists():
            raise LoadProfileError(f"No existe {label}: {path}")
    selected_day_type = normalise_token(day_type)
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise LoadProfileError(
            "day_type debe ser LABORAL, SABADO o DOMINGO."
        )
    route_id, period, reference_date, mapping = _load_mapping(
        crosswalk_path,
        route_query,
        direction_id,
    )
    circularity_by_direction = (
        _load_route_circularity(route_circularity_path, route_id)
        if route_circularity_path is not None
        else {}
    )
    code_mapping = mapping[
        ["technical_service_code", "direction_id", "mapping_method"]
    ].drop_duplicates()
    od, service_dates = _load_od(
        od_path,
        sorted(code_mapping["technical_service_code"].astype(str).unique()),
        selected_day_type,
    )
    if od.empty or not service_dates:
        raise LoadProfileError(
            f"No hay pares OD de {route_id} para {selected_day_type}."
        )
    od = od.merge(
        code_mapping,
        on="technical_service_code",
        how="inner",
        validate="many_to_one",
    )
    strict_total_before_stop_mapping = float(
        od["expanded_passenger_trips"].sum()
    )
    stop_crosswalk = _load_stop_crosswalk(stop_crosswalk_path)
    od["boarding_stop_id"] = od["boarding_stop_id"].map(
        stop_crosswalk
    )
    od["alighting_stop_id"] = od["alighting_stop_id"].map(
        stop_crosswalk
    )
    stops_mapped = (
        od["boarding_stop_id"].notna()
        & od["alighting_stop_id"].notna()
    )
    stop_homologated_total = float(
        od.loc[stops_mapped, "expanded_passenger_trips"].sum()
    )
    od = od.loc[stops_mapped].copy()
    if od.empty:
        raise LoadProfileError(
            f"Ningún par OD de {route_id} pudo homologarse a paradas GTFS."
        )
    supply = pd.read_parquet(supply_path)
    supply = supply.loc[
        supply["route_id"].astype(str).str.casefold().eq(
            route_id.casefold()
        )
        & supply["day_type"].astype(str).eq(selected_day_type)
        & supply["direction_id"].astype(int).isin(
            mapping["direction_id"].astype(int).unique()
        )
    ].copy()
    if supply.empty:
        raise LoadProfileError(
            f"No hay oferta de {route_id} para {selected_day_type}."
        )
    supply_dates = sorted(
        set(supply["reference_date"].dropna().astype(str))
    )
    if supply_dates != [reference_date]:
        raise LoadProfileError(
            "La fecha de oferta no coincide con la homologación."
        )
    od["half_hour_index"] = od["boarding_half_hour_index"]
    od = _assign_periods(od, _period_catalog(supply))

    patterns = _current_patterns(trip_sequence_path, route_id)
    for gtfs_dir in historical_gtfs_dirs or []:
        patterns.extend(_historical_patterns(gtfs_dir, route_id))
    destinations = _destination_lookup(route_catalog_path, route_id)
    number_of_days = len(service_dates)
    profile_frames = []
    direction_reports = []
    maximum_balance_error = 0.0
    strict_total = strict_total_before_stop_mapping
    mapped_total = 0.0
    linear_baseline_mapped_total = 0.0
    cut_sensitivities = []
    for current_direction, direction_od in od.groupby(
        "direction_id",
        sort=True,
    ):
        current_direction = int(current_direction)
        pair_flows = (
            direction_od.groupby(
                ["boarding_stop_id", "alighting_stop_id"],
                as_index=False,
            )["expanded_passenger_trips"]
            .sum()
        )
        circularity = circularity_by_direction.get(
            current_direction,
            {},
        )
        circularity_status = str(
            circularity.get("circularity_status", "NOT_EVALUATED")
        )
        if (
            selected_profile_model == "CIRCULAR"
            and circularity_status != "CONFIRMED_CIRCULAR"
        ):
            raise LoadProfileError(
                f"El recorrido {route_id} sentido {current_direction} "
                "no está confirmado como circular."
            )
        pattern, positions, coverage_pct = _select_pattern(
            patterns,
            pair_flows,
            current_direction,
            circular=selected_profile_model == "CIRCULAR",
        )
        if selected_profile_model == "CIRCULAR":
            (
                _linear_pattern,
                _linear_positions,
                linear_coverage_pct,
            ) = _select_pattern(
                patterns,
                pair_flows,
                current_direction,
                circular=False,
            )
            cut_sensitivity_pct = _circular_cut_sensitivity(
                pattern,
                pair_flows,
            )
        else:
            linear_coverage_pct = coverage_pct
            cut_sensitivity_pct = 0.0
        cut_sensitivities.append(cut_sensitivity_pct)
        direction_flow_total = float(
            direction_od["expanded_passenger_trips"].sum()
        )
        linear_baseline_mapped_total += (
            direction_flow_total * linear_coverage_pct / 100
        )
        mapped_mask = [
            (
                str(origin),
                str(destination),
            )
            in positions
            for origin, destination in zip(
                direction_od["boarding_stop_id"],
                direction_od["alighting_stop_id"],
                strict=True,
            )
        ]
        direction_mapped_total = float(
            direction_od.loc[
                mapped_mask,
                "expanded_passenger_trips",
            ].sum()
        )
        mapped_total += direction_mapped_total
        direction_supply = supply.loc[
            supply["direction_id"].astype(int).eq(current_direction)
        ]
        profile, balance_error, peak_periods = _build_direction_profile(
            direction_od,
            direction_supply,
            pattern,
            positions,
            period=period,
            reference_date=reference_date,
            day_type=selected_day_type,
            service_dates=service_dates,
            route_id=route_id,
            destination=destinations.get(current_direction, "N/D"),
            sequence_coverage_pct=coverage_pct,
            profile_model=selected_profile_model,
            model_selection_method=model_selection_method,
            circularity_status=circularity_status,
            linear_baseline_sequence_coverage_pct=(
                linear_coverage_pct
            ),
            cut_sensitivity_max_coverage_delta_pct=(
                cut_sensitivity_pct
            ),
        )
        profile_frames.append(profile)
        maximum_balance_error = max(
            maximum_balance_error,
            balance_error,
        )
        direction_reports.append(
            {
                "direction_id": current_direction,
                "destination": destinations.get(
                    current_direction,
                    "N/D",
                ),
                "gtfs_reference": pattern.reference,
                "pattern_id": pattern.pattern_id,
                "pattern_trip_templates": pattern.trip_templates,
                "sequence_stops": len(pattern.stop_ids),
                "profile_model": selected_profile_model,
                "model_selection_method": model_selection_method,
                "circularity_status": circularity_status,
                "circular_trip_share_pct": (
                    None
                    if not circularity
                    else round(
                        float(
                            circularity.get(
                                "circular_trip_share_pct",
                                0.0,
                            )
                        ),
                        4,
                    )
                ),
                "closing_segment_included": (
                    selected_profile_model == "CIRCULAR"
                ),
                "cut_stop_id": (
                    pattern.stop_ids[0]
                    if selected_profile_model == "CIRCULAR"
                    else None
                ),
                "strict_average_passenger_trips": round(
                    float(
                        direction_od["expanded_passenger_trips"].sum()
                    )
                    / number_of_days,
                    4,
                ),
                "mapped_average_passenger_trips": round(
                    direction_mapped_total / number_of_days,
                    4,
                ),
                "linear_baseline_mapped_average_passenger_trips": (
                    round(
                        direction_flow_total
                        * linear_coverage_pct
                        / 100
                        / number_of_days,
                        4,
                    )
                ),
                "recovered_average_passenger_trips": round(
                    (
                        direction_mapped_total
                        - direction_flow_total
                        * linear_coverage_pct
                        / 100
                    )
                    / number_of_days,
                    4,
                ),
                "sequence_coverage_pct": round(coverage_pct, 4),
                "linear_baseline_sequence_coverage_pct": round(
                    linear_coverage_pct,
                    4,
                ),
                "coverage_gain_pct_points": round(
                    coverage_pct - linear_coverage_pct,
                    4,
                ),
                "cut_sensitivity_max_coverage_delta_pct": round(
                    cut_sensitivity_pct,
                    10,
                ),
                "peak_periods": peak_periods,
            }
        )
    if not profile_frames:
        raise LoadProfileError("No se pudo construir ningún perfil.")
    output = pd.concat(profile_frames, ignore_index=True)
    for column in (
        "sequence_coverage_pct",
        "linear_baseline_sequence_coverage_pct",
        "coverage_gain_pct_points",
        "cut_sensitivity_max_coverage_delta_pct",
        "average_boardings_at_from_stop",
        "average_alightings_at_from_stop",
        "average_passenger_crossings_per_day",
        "daily_passenger_crossings_std",
        "average_passenger_crossings_standard_error",
        "average_passenger_crossings_ci95_lower",
        "average_passenger_crossings_ci95_upper",
        "average_passenger_crossings_ci95_relative_width_pct",
        "scheduled_departures",
        "average_places_per_departure",
        "estimated_passengers_per_departure",
        "estimated_passengers_per_departure_ci95_lower",
        "estimated_passengers_per_departure_ci95_upper",
        "estimated_load_factor_pct",
        "estimated_load_factor_ci95_lower_pct",
        "estimated_load_factor_ci95_upper_pct",
    ):
        output[column] = pd.to_numeric(
            output[column],
            errors="coerce",
        ).round(4)
    output = output[[field.name for field in LOAD_PROFILE_SCHEMA]]

    uncertainty_counts = output[
        "sampling_uncertainty_status"
    ].value_counts()
    uncertainty_eligible = output["sampling_uncertainty_status"].isin(
        ["ESTIMATED", "ZERO_VARIANCE"]
    )
    relative_width = output.loc[
        uncertainty_eligible,
        "average_passenger_crossings_ci95_relative_width_pct",
    ].dropna()

    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    scope = ProfileScope(
        period=period,
        route_id=route_id,
        day_type=selected_day_type,
        direction_id=direction_id,
        profile_model=selected_profile_model,
    )
    output_path = scope.path(processed_dir, ".parquet")
    report_path = scope.path(reports_dir, ".json")
    pq.write_table(
        pa.Table.from_pandas(
            output,
            schema=LOAD_PROFILE_SCHEMA,
            preserve_index=False,
            safe=True,
        ),
        output_path,
        compression="zstd",
    )
    result = RouteLoadProfileResult(
        od_path=str(od_path),
        stop_crosswalk_path=str(stop_crosswalk_path),
        crosswalk_path=str(crosswalk_path),
        supply_path=str(supply_path),
        route_circularity_path=(
            None
            if route_circularity_path is None
            else str(route_circularity_path)
        ),
        output_path=str(output_path),
        report_path=str(report_path),
        period=period,
        reference_date=reference_date,
        day_type=selected_day_type,
        route_id=route_id,
        selected_direction_id=direction_id,
        profile_model=selected_profile_model,
        model_selection_method=model_selection_method,
        service_dates=service_dates,
        average_strict_passenger_trips=round(
            strict_total / number_of_days,
            4,
        ),
        average_stop_homologated_passenger_trips=round(
            stop_homologated_total / number_of_days,
            4,
        ),
        stop_homology_coverage_pct=round(
            _pct(stop_homologated_total, strict_total),
            4,
        ),
        average_mapped_passenger_trips=round(
            mapped_total / number_of_days,
            4,
        ),
        linear_baseline_average_mapped_passenger_trips=round(
            linear_baseline_mapped_total / number_of_days,
            4,
        ),
        average_recovered_passenger_trips=round(
            (
                mapped_total
                - linear_baseline_mapped_total
            )
            / number_of_days,
            4,
        ),
        sequence_coverage_pct=round(
            _pct(mapped_total, strict_total),
            4,
        ),
        linear_baseline_sequence_coverage_pct=round(
            _pct(linear_baseline_mapped_total, strict_total),
            4,
        ),
        coverage_gain_pct_points=round(
            _pct(mapped_total, strict_total)
            - _pct(linear_baseline_mapped_total, strict_total),
            4,
        ),
        cut_sensitivity_max_coverage_delta_pct=round(
            max(cut_sensitivities, default=0.0),
            10,
        ),
        output_rows=len(output),
        maximum_balance_error=round(maximum_balance_error, 10),
        sampling_uncertainty_method=MEAN_CI_METHOD,
        sampling_uncertainty_nominal_coverage_pct=(
            MEAN_CI_NOMINAL_COVERAGE_PCT
        ),
        sampling_uncertainty_minimum_service_days=(
            MINIMUM_SERVICE_DAYS_FOR_MEAN_CI
        ),
        sampling_uncertainty_eligible_rows=int(
            uncertainty_eligible.sum()
        ),
        sampling_uncertainty_estimated_rows=int(
            uncertainty_counts.get("ESTIMATED", 0)
        ),
        sampling_uncertainty_zero_variance_rows=int(
            uncertainty_counts.get("ZERO_VARIANCE", 0)
        ),
        sampling_uncertainty_insufficient_days_rows=int(
            uncertainty_counts.get("INSUFFICIENT_SERVICE_DAYS", 0)
        ),
        sampling_uncertainty_no_mapped_passenger_rows=int(
            uncertainty_counts.get("NO_MAPPED_PASSENGERS", 0)
        ),
        sampling_uncertainty_wide_interval_threshold_pct=(
            WIDE_MEAN_CI_RELATIVE_WIDTH_PCT
        ),
        sampling_uncertainty_wide_interval_rows=int(
            relative_width.gt(WIDE_MEAN_CI_RELATIVE_WIDTH_PCT).sum()
        ),
        sampling_uncertainty_median_relative_ci95_width_pct=(
            None
            if relative_width.empty
            else round(float(relative_width.median()), 4)
        ),
        empirical_calibration_available=False,
        calibration_status="NOT_EMPIRICALLY_CALIBRATED",
        calibration_reason=(
            "El IC95 usa variabilidad diaria de pares OD homologados, "
            f"pero este reporte contiene {number_of_days} días de un "
            "solo período y no valida cobertura futura."
        ),
        directions=direction_reports,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
