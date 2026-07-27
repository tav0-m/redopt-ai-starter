from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd

from redopt.analysis.route_demand import (
    _available_route_text,
    _destination_lookup,
    _load_selected_stages,
    _normalise_token,
    _safe_report_token,
)


class SupplyDemandError(ValueError):
    """Indica que oferta y demanda no pueden compararse de forma válida."""


@dataclass(frozen=True)
class SupplyDemandSummary:
    period: str
    reference_date: str
    day_type: str
    route_id: str
    selected_direction_id: int | None
    service_dates: list[str]
    average_boardings: float
    scheduled_departures: float
    scheduled_capacity_places: float
    scheduled_vehicle_km: float
    boardings_per_departure: float | None
    boarding_capacity_intensity_pct: float | None
    boardings_per_vehicle_km: float | None
    demand_without_scheduled_departures: float
    directions: list[dict[str, object]]
    report_path: str


def _ratio(numerator: float, denominator: float) -> float | None:
    if denominator <= 0:
        return None
    return numerator / denominator


def _round_optional(value: float | None) -> float | None:
    return None if value is None else round(float(value), 4)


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
        ],
    )
    mapped = crosswalk.loc[
        crosswalk["matched_to_operations"]
        & crosswalk["route_id"].notna()
        & crosswalk["direction_id"].notna()
    ].copy()
    query = route_query.strip().casefold()
    selected = mapped.loc[
        mapped["route_id"].astype(str).str.casefold().eq(query)
    ].copy()
    if selected.empty:
        raise SupplyDemandError(
            f"No se encontró el recorrido '{route_query}' en la "
            "homologación. Ejemplos disponibles: "
            f"{_available_route_text(mapped)}"
        )
    route_ids = selected["route_id"].astype(str).unique()
    if len(route_ids) != 1:
        raise SupplyDemandError(
            "La consulta coincide con más de un identificador canónico."
        )
    route_id = route_ids[0]
    if direction_id is not None:
        selected = selected.loc[
            selected["direction_id"].astype(int).eq(direction_id)
        ]
        if selected.empty:
            available = sorted(
                mapped.loc[
                    mapped["route_id"]
                    .astype(str)
                    .str.casefold()
                    .eq(query),
                    "direction_id",
                ]
                .dropna()
                .astype(int)
                .unique()
            )
            raise SupplyDemandError(
                f"El recorrido {route_id} no tiene sentido {direction_id}. "
                f"Disponibles: {', '.join(map(str, available))}"
            )
    periods = sorted(set(selected["period"].dropna().astype(str)))
    if len(periods) != 1:
        raise SupplyDemandError(
            "La homologación debe contener exactamente un período."
        )
    reference_dates = sorted(
        set(selected["reference_date"].dropna().astype(str))
    )
    if len(reference_dates) != 1:
        raise SupplyDemandError(
            "La homologación debe contener una única fecha de referencia."
        )
    return route_id, periods[0], reference_dates[0], selected


def _period_catalog(supply: pd.DataFrame) -> pd.DataFrame:
    catalog = supply[
        [
            "direction_id",
            "period_code",
            "period_order",
            "start_time",
            "end_time",
            "start_minute",
            "end_minute_exclusive",
        ]
    ].drop_duplicates()
    duplicate_order = catalog.duplicated(
        ["direction_id", "period_order"],
        keep=False,
    )
    if duplicate_order.any():
        raise SupplyDemandError(
            "La oferta contiene definiciones temporales contradictorias."
        )
    for direction_id, frame in catalog.groupby("direction_id"):
        ordered = frame.sort_values("start_minute")
        previous_end = 0
        for row in ordered.itertuples(index=False):
            if int(row.start_minute) < previous_end:
                raise SupplyDemandError(
                    f"Hay períodos superpuestos en el sentido "
                    f"{int(direction_id)}."
                )
            previous_end = int(row.end_minute_exclusive)
    return catalog


def _assign_periods(
    stage: pd.DataFrame,
    catalog: pd.DataFrame,
) -> pd.DataFrame:
    lookup: dict[tuple[int, int], tuple[str, int]] = {}
    directions = sorted(stage["direction_id"].astype(int).unique())
    for direction_id in directions:
        selected = catalog.loc[
            catalog["direction_id"].astype(int).eq(direction_id)
        ]
        for half_hour_index in range(48):
            minute = half_hour_index * 30
            matches = selected.loc[
                selected["start_minute"].le(minute)
                & selected["end_minute_exclusive"].gt(minute)
            ]
            if len(matches) != 1:
                raise SupplyDemandError(
                    f"La media hora {minute // 60:02d}:"
                    f"{minute % 60:02d} del sentido {direction_id} "
                    f"coincide con {len(matches)} períodos operacionales."
                )
            row = matches.iloc[0]
            lookup[(direction_id, half_hour_index)] = (
                str(row["period_code"]),
                int(row["period_order"]),
            )
    assigned = stage.copy()
    assignments = [
        lookup[(int(direction_id), int(half_hour_index))]
        for direction_id, half_hour_index in zip(
            assigned["direction_id"],
            assigned["half_hour_index"],
            strict=True,
        )
    ]
    assigned["period_code"] = [value[0] for value in assignments]
    assigned["period_order"] = [value[1] for value in assignments]
    return assigned


def _aggregate_supply(supply: pd.DataFrame) -> pd.DataFrame:
    group_columns = [
        "direction_id",
        "period_code",
        "period_order",
        "start_time",
        "end_time",
    ]
    aggregated = (
        supply.groupby(group_columns, as_index=False)
        .agg(
            technical_services=("ts_code", "nunique"),
            scheduled_frequency_buses_per_hour=(
                "scheduled_frequency_buses_per_hour",
                "sum",
            ),
            scheduled_capacity_places_per_hour=(
                "scheduled_capacity_places_per_hour",
                "sum",
            ),
            scheduled_departures=("scheduled_departures", "sum"),
            scheduled_capacity_places=(
                "capacity_places_per_period",
                "sum",
            ),
            scheduled_vehicle_km=("scheduled_vehicle_km", "sum"),
        )
        .sort_values(["direction_id", "period_order"], kind="stable")
    )
    aggregated["average_places_per_departure"] = [
        _ratio(capacity, departures)
        for capacity, departures in zip(
            aggregated["scheduled_capacity_places"],
            aggregated["scheduled_departures"],
            strict=True,
        )
    ]
    aggregated["average_distance_km"] = [
        _ratio(vehicle_km, departures)
        for vehicle_km, departures in zip(
            aggregated["scheduled_vehicle_km"],
            aggregated["scheduled_departures"],
            strict=True,
        )
    ]
    return aggregated


def _period_rows(
    merged: pd.DataFrame,
) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for row in merged.sort_values("period_order").itertuples(index=False):
        boardings = float(row.average_boardings)
        departures = float(row.scheduled_departures)
        capacity = float(row.scheduled_capacity_places)
        vehicle_km = float(row.scheduled_vehicle_km)
        rows.append(
            {
                "period_code": str(row.period_code),
                "period_order": int(row.period_order),
                "time_range": f"{row.start_time}-{row.end_time}",
                "technical_services": int(row.technical_services),
                "average_boardings": round(boardings, 4),
                "scheduled_frequency_buses_per_hour": round(
                    float(row.scheduled_frequency_buses_per_hour),
                    4,
                ),
                "scheduled_departures": round(departures, 4),
                "scheduled_capacity_places": round(capacity, 4),
                "average_places_per_departure": _round_optional(
                    _ratio(capacity, departures)
                ),
                "average_distance_km": _round_optional(
                    _ratio(vehicle_km, departures)
                ),
                "scheduled_vehicle_km": round(vehicle_km, 4),
                "boardings_per_departure": _round_optional(
                    _ratio(boardings, departures)
                ),
                "boarding_capacity_intensity_pct": _round_optional(
                    (
                        None
                        if capacity <= 0
                        else boardings / capacity * 100
                    )
                ),
                "boardings_per_vehicle_km": _round_optional(
                    _ratio(boardings, vehicle_km)
                ),
                "demand_without_scheduled_departures": (
                    round(boardings, 4)
                    if boardings > 0 and departures <= 0
                    else 0.0
                ),
            }
        )
    return rows


def _totals(
    periods: list[dict[str, object]],
) -> dict[str, float | None]:
    boardings = sum(float(row["average_boardings"]) for row in periods)
    departures = sum(float(row["scheduled_departures"]) for row in periods)
    capacity = sum(
        float(row["scheduled_capacity_places"]) for row in periods
    )
    vehicle_km = sum(
        float(row["scheduled_vehicle_km"]) for row in periods
    )
    unmatched = sum(
        float(row["demand_without_scheduled_departures"])
        for row in periods
    )
    return {
        "average_boardings": round(boardings, 4),
        "scheduled_departures": round(departures, 4),
        "scheduled_capacity_places": round(capacity, 4),
        "scheduled_vehicle_km": round(vehicle_km, 4),
        "boardings_per_departure": _round_optional(
            _ratio(boardings, departures)
        ),
        "boarding_capacity_intensity_pct": _round_optional(
            None if capacity <= 0 else boardings / capacity * 100
        ),
        "boardings_per_vehicle_km": _round_optional(
            _ratio(boardings, vehicle_km)
        ),
        "demand_without_scheduled_departures": round(unmatched, 4),
    }


def build_supply_demand_summary(
    stage_path: Path,
    crosswalk_path: Path,
    supply_path: Path,
    route_catalog_path: Path,
    reports_dir: Path,
    *,
    route_query: str,
    day_type: str = "LABORAL",
    direction_id: int | None = None,
) -> SupplyDemandSummary:
    """Compara abordajes observados con oferta programada, sin inferir carga."""
    if direction_id not in {None, 0, 1}:
        raise SupplyDemandError("direction_id debe ser 0 o 1.")
    for path, label in (
        (stage_path, "Parquet de etapas"),
        (crosswalk_path, "homologación de servicios"),
        (supply_path, "oferta operacional"),
        (route_catalog_path, "catálogo de recorridos"),
    ):
        if not path.exists():
            raise SupplyDemandError(f"No existe {label}: {path}")

    selected_day_type = _normalise_token(day_type)
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise SupplyDemandError(
            "day_type debe ser LABORAL, SABADO o DOMINGO."
        )
    route_id, period, crosswalk_reference_date, mapping = _load_mapping(
        crosswalk_path,
        route_query,
        direction_id,
    )
    code_mapping = mapping[
        ["technical_service_code", "direction_id"]
    ].drop_duplicates()
    stage = _load_selected_stages(
        stage_path,
        sorted(code_mapping["technical_service_code"].astype(str).unique()),
        selected_day_type,
    )
    if stage.empty:
        raise SupplyDemandError(
            f"No hay etapas de {route_id} para {selected_day_type}."
        )
    stage = stage.merge(
        code_mapping,
        on="technical_service_code",
        how="inner",
        validate="many_to_one",
    )

    supply = pd.read_parquet(supply_path)
    supply = supply.loc[
        supply["route_id"].astype(str).str.casefold().eq(
            route_id.casefold()
        )
        & supply["day_type"].astype(str).eq(selected_day_type)
    ].copy()
    selected_directions = sorted(
        mapping["direction_id"].dropna().astype(int).unique()
    )
    supply = supply.loc[
        supply["direction_id"].astype(int).isin(selected_directions)
    ]
    if supply.empty:
        raise SupplyDemandError(
            f"No hay oferta de {route_id} para {selected_day_type}."
        )
    reference_dates = sorted(
        set(supply["reference_date"].dropna().astype(str))
    )
    if len(reference_dates) != 1:
        raise SupplyDemandError(
            "La oferta debe contener una única fecha de referencia."
        )
    if reference_dates[0] != crosswalk_reference_date:
        raise SupplyDemandError(
            "La fecha de la oferta no coincide con la homologación: "
            f"{reference_dates[0]} != {crosswalk_reference_date}."
        )

    catalog = _period_catalog(supply)
    stage = _assign_periods(stage, catalog)
    service_dates = sorted(stage["service_date"].astype(str).unique())
    number_of_days = len(service_dates)
    if number_of_days == 0:
        raise SupplyDemandError("No hay fechas para calcular el promedio.")
    demand = (
        stage.groupby(
            ["service_date", "direction_id", "period_code", "period_order"],
            as_index=False,
        )["expanded_boardings"]
        .sum()
        .groupby(
            ["direction_id", "period_code", "period_order"],
            as_index=False,
        )["expanded_boardings"]
        .sum()
        .rename(columns={"expanded_boardings": "total_boardings"})
    )
    demand["average_boardings"] = (
        demand["total_boardings"] / number_of_days
    )
    demand = demand.drop(columns="total_boardings")

    scheduled = _aggregate_supply(supply)
    merged = scheduled.merge(
        demand,
        on=["direction_id", "period_code", "period_order"],
        how="left",
        validate="one_to_one",
    )
    merged["average_boardings"] = merged["average_boardings"].fillna(0.0)

    destinations = _destination_lookup(route_catalog_path, route_id)
    directions: list[dict[str, object]] = []
    for current_direction, frame in merged.groupby(
        "direction_id",
        sort=True,
    ):
        current_direction = int(current_direction)
        periods = _period_rows(frame)
        totals = _totals(periods)
        directions.append(
            {
                "direction_id": current_direction,
                "destination": destinations.get(
                    current_direction,
                    "N/D",
                ),
                "service_days": number_of_days,
                **totals,
                "periods": periods,
            }
        )

    overall = _totals(
        [
            period_row
            for direction_row in directions
            for period_row in direction_row["periods"]
        ]
    )
    reports_dir.mkdir(parents=True, exist_ok=True)
    direction_token = (
        f"_sentido_{direction_id}" if direction_id is not None else ""
    )
    report_path = (
        reports_dir
        / (
            f"route_supply_demand_{period.replace('-', '_')}_"
            f"{_safe_report_token(route_id)}{direction_token}_"
            f"{selected_day_type.lower()}.json"
        )
    )
    result = SupplyDemandSummary(
        period=period,
        reference_date=reference_dates[0],
        day_type=selected_day_type,
        route_id=route_id,
        selected_direction_id=direction_id,
        service_dates=service_dates,
        average_boardings=float(overall["average_boardings"]),
        scheduled_departures=float(overall["scheduled_departures"]),
        scheduled_capacity_places=float(
            overall["scheduled_capacity_places"]
        ),
        scheduled_vehicle_km=float(overall["scheduled_vehicle_km"]),
        boardings_per_departure=overall["boardings_per_departure"],
        boarding_capacity_intensity_pct=overall[
            "boarding_capacity_intensity_pct"
        ],
        boardings_per_vehicle_km=overall["boardings_per_vehicle_km"],
        demand_without_scheduled_departures=float(
            overall["demand_without_scheduled_departures"]
        ),
        directions=directions,
        report_path=str(report_path),
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
