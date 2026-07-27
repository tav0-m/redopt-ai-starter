from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from redopt.analysis.route_demand import _normalise_token
from redopt.analysis.supply_demand import (
    _assign_periods,
    _period_catalog,
    _ratio,
)

NETWORK_KPI_SCHEMA = pa.schema(
    [
        ("period", pa.string()),
        ("reference_date", pa.string()),
        ("day_type", pa.string()),
        ("service_days", pa.int16()),
        ("route_id", pa.string()),
        ("direction_id", pa.int8()),
        ("destination", pa.string()),
        ("technical_services", pa.int16()),
        ("period_code", pa.string()),
        ("period_order", pa.int8()),
        ("start_time", pa.string()),
        ("end_time", pa.string()),
        ("scheduled_frequency_buses_per_hour", pa.float64()),
        ("scheduled_departures", pa.float64()),
        ("scheduled_capacity_places", pa.float64()),
        ("scheduled_vehicle_km", pa.float64()),
        ("average_places_per_departure", pa.float64()),
        ("average_distance_km", pa.float64()),
        ("average_boardings", pa.float64()),
        ("high_confidence_average_boardings", pa.float64()),
        ("high_confidence_demand_share_pct", pa.float64()),
        ("mapping_confidence", pa.string()),
        ("observed_service_days", pa.int16()),
        ("boardings_per_departure", pa.float64()),
        ("boarding_capacity_intensity_pct", pa.float64()),
        ("boardings_per_vehicle_km", pa.float64()),
        ("demand_without_scheduled_departures", pa.float64()),
        ("diagnostic_status", pa.string()),
        ("matched_to_current_gtfs", pa.bool_()),
        ("direction_in_current_gtfs", pa.bool_()),
    ]
)

RANKING_METRICS = {
    "intensity": "boarding_capacity_intensity_pct",
    "boardings-per-departure": "boardings_per_departure",
    "boardings-per-km": "boardings_per_vehicle_km",
    "boardings": "average_boardings",
}


class NetworkKpiError(ValueError):
    """Indica que no es posible construir o consultar los KPIs de red."""


@dataclass(frozen=True)
class NetworkKpiResult:
    stage_path: str
    crosswalk_path: str
    supply_path: str
    output_path: str
    report_path: str
    period: str
    reference_date: str
    day_type: str
    service_dates: list[str]
    output_rows: int
    unique_routes: int
    unique_route_directions: int
    bus_zp_average_boardings: float
    mapped_average_boardings: float
    demand_mapping_coverage_pct: float
    high_confidence_mapped_average_boardings: float
    high_confidence_share_of_mapped_demand_pct: float
    scheduled_departures: float
    scheduled_capacity_places: float
    scheduled_vehicle_km: float
    comparable_rows: int
    high_confidence_comparable_rows: int
    demand_without_supply_rows: int
    demand_without_supply_average_boardings: float
    high_confidence_demand_without_supply_rows: int
    high_confidence_demand_without_supply_average_boardings: float
    supply_without_observed_demand_rows: int
    inactive_rows: int
    active_current_gtfs_direction_coverage_pct: float
    top_demand_without_supply: list[dict[str, object]]
    top_supply_without_observed_demand: list[dict[str, object]]


@dataclass(frozen=True)
class NetworkRankingResult:
    source_path: str
    period: str
    reference_date: str
    day_type: str
    metric: str
    metric_column: str
    order: str
    period_code: str | None
    direction_id: int | None
    min_average_boardings: float
    minimum_mapping_confidence: str
    eligible_rows: int
    rows: list[dict[str, object]]
    report_path: str


def _pct(numerator: float, denominator: float) -> float:
    return 100.0 if denominator == 0 else numerator / denominator * 100


def _unique_value(frame: pd.DataFrame, column: str, label: str) -> str:
    values = sorted(set(frame[column].dropna().astype(str)))
    if len(values) != 1:
        raise NetworkKpiError(
            f"{label} debe contener un único valor en {column}."
        )
    return values[0]


def _load_crosswalk(
    crosswalk_path: Path,
) -> tuple[pd.DataFrame, str, str]:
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
    period = _unique_value(crosswalk, "period", "La homologación")
    reference_date = _unique_value(
        crosswalk,
        "reference_date",
        "La homologación",
    )
    mapping = crosswalk.loc[
        crosswalk["matched_to_operations"]
        & crosswalk["technical_service_code"].notna()
        & crosswalk["route_id"].notna()
        & crosswalk["direction_id"].notna(),
        [
            "technical_service_code",
            "route_id",
            "direction_id",
            "mapping_method",
        ],
    ].drop_duplicates()
    if mapping.empty:
        raise NetworkKpiError(
            "La homologación no contiene servicios utilizables."
        )
    duplicates = mapping.duplicated(
        "technical_service_code",
        keep=False,
    )
    if duplicates.any():
        examples = ", ".join(
            sorted(
                mapping.loc[
                    duplicates,
                    "technical_service_code",
                ]
                .astype(str)
                .unique()
            )[:10]
        )
        raise NetworkKpiError(
            "Hay servicios técnicos asignados a más de un recorrido-sentido: "
            f"{examples}"
        )
    mapping["direction_id"] = mapping["direction_id"].astype("int8")
    return mapping, period, reference_date


def _load_bus_stages(
    stage_path: Path,
    day_type: str,
) -> pd.DataFrame:
    dataset = ds.dataset(stage_path, format="parquet")
    table = dataset.to_table(
        columns=[
            "service_date",
            "mode",
            "technical_service_code",
            "half_hour_index",
            "expanded_boardings",
        ],
        filter=(
            (ds.field("day_type") == day_type)
            & ds.field("mode").isin(["BUS", "ZP"])
        ),
    )
    return table.to_pandas()


def _destination_catalog(route_catalog_path: Path) -> pd.DataFrame:
    catalog = pd.read_csv(
        route_catalog_path,
        dtype={"route_id": "string", "direction_id": "Int64"},
        usecols=["route_id", "direction_id", "primary_destination"],
    ).dropna(subset=["route_id", "direction_id"])
    catalog["route_key"] = (
        catalog["route_id"].astype(str).str.strip().str.casefold()
    )
    catalog["direction_id"] = catalog["direction_id"].astype("int8")
    duplicates = catalog.duplicated(
        ["route_key", "direction_id"],
        keep=False,
    )
    if duplicates.any():
        raise NetworkKpiError(
            "El catálogo GTFS tiene destinos duplicados por "
            "recorrido-sentido."
        )
    return catalog[
        ["route_key", "direction_id", "primary_destination"]
    ].rename(columns={"primary_destination": "destination"})


def _aggregate_network_supply(supply: pd.DataFrame) -> pd.DataFrame:
    group_columns = [
        "route_id",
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
            scheduled_departures=("scheduled_departures", "sum"),
            scheduled_capacity_places=(
                "capacity_places_per_period",
                "sum",
            ),
            scheduled_vehicle_km=("scheduled_vehicle_km", "sum"),
            matched_to_current_gtfs=(
                "matched_to_current_gtfs",
                "max",
            ),
            direction_in_current_gtfs=(
                "direction_in_current_gtfs",
                "max",
            ),
        )
        .sort_values(
            ["route_id", "direction_id", "period_order"],
            kind="stable",
        )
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


def _diagnostic_status(frame: pd.DataFrame) -> pd.Series:
    demand = frame["average_boardings"].gt(0)
    supply = frame["scheduled_departures"].gt(0)
    status = pd.Series("INACTIVE", index=frame.index, dtype="string")
    status.loc[demand & supply] = "COMPARABLE"
    status.loc[demand & ~supply] = (
        "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
    )
    status.loc[~demand & supply] = "SUPPLY_WITHOUT_OBSERVED_BOARDINGS"
    return status


def _mapping_confidence(frame: pd.DataFrame) -> pd.Series:
    total = frame["average_boardings"]
    high = frame["high_confidence_average_boardings"]
    confidence = pd.Series(
        "NO_OBSERVED_DEMAND",
        index=frame.index,
        dtype="string",
    )
    has_demand = total.gt(0)
    confidence.loc[has_demand & high.le(0)] = "LOW"
    confidence.loc[has_demand & high.gt(0) & high.lt(total)] = "MIXED"
    confidence.loc[
        has_demand & high.ge(total - 1e-6)
    ] = "HIGH"
    return confidence


def _top_exceptions(
    frame: pd.DataFrame,
    mask: pd.Series,
    *,
    sort_column: str,
) -> list[dict[str, object]]:
    selected = frame.loc[mask].sort_values(
        sort_column,
        ascending=False,
        kind="stable",
    )
    rows = []
    for row in selected.head(25).itertuples(index=False):
        rows.append(
            {
                "route_id": str(row.route_id),
                "direction_id": int(row.direction_id),
                "destination": str(row.destination),
                "period_code": str(row.period_code),
                "time_range": f"{row.start_time}-{row.end_time}",
                "average_boardings": round(
                    float(row.average_boardings),
                    4,
                ),
                "scheduled_departures": round(
                    float(row.scheduled_departures),
                    4,
                ),
                "mapping_confidence": str(row.mapping_confidence),
                "high_confidence_demand_share_pct": (
                    None
                    if pd.isna(row.high_confidence_demand_share_pct)
                    else round(
                        float(row.high_confidence_demand_share_pct),
                        4,
                    )
                ),
            }
        )
    return rows


def build_network_kpis(
    stage_path: Path,
    crosswalk_path: Path,
    supply_path: Path,
    route_catalog_path: Path,
    processed_dir: Path,
    reports_dir: Path,
    *,
    day_type: str = "LABORAL",
) -> NetworkKpiResult:
    """Construye KPIs comparables de toda la red por período operacional."""
    for path, label in (
        (stage_path, "Parquet de etapas"),
        (crosswalk_path, "homologación de servicios"),
        (supply_path, "oferta operacional"),
        (route_catalog_path, "catálogo de recorridos"),
    ):
        if not path.exists():
            raise NetworkKpiError(f"No existe {label}: {path}")
    selected_day_type = _normalise_token(day_type)
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise NetworkKpiError(
            "day_type debe ser LABORAL, SABADO o DOMINGO."
        )

    mapping, period, crosswalk_reference_date = _load_crosswalk(
        crosswalk_path
    )
    stages = _load_bus_stages(stage_path, selected_day_type)
    if stages.empty:
        raise NetworkKpiError(
            f"No hay etapas BUS o ZP para {selected_day_type}."
        )
    service_dates = sorted(stages["service_date"].astype(str).unique())
    number_of_days = len(service_dates)
    if number_of_days == 0:
        raise NetworkKpiError("No hay fechas para calcular el promedio.")
    bus_zp_boardings = float(stages["expanded_boardings"].sum())
    mapped_stages = stages.merge(
        mapping,
        on="technical_service_code",
        how="inner",
        validate="many_to_one",
    )
    if mapped_stages.empty:
        raise NetworkKpiError(
            "Ninguna etapa BUS/ZP coincide con la homologación."
        )
    mapped_boardings = float(mapped_stages["expanded_boardings"].sum())
    mapped_stages["high_confidence_boardings"] = (
        mapped_stages["expanded_boardings"].where(
            mapped_stages["mapping_method"].isin(
                ["PARAMETERS_EXACT", "PARAMETERS_EXTENDED"]
            ),
            0.0,
        )
    )
    high_confidence_mapped_boardings = float(
        mapped_stages["high_confidence_boardings"].sum()
    )

    supply = pd.read_parquet(supply_path)
    supply = supply.loc[
        supply["day_type"].astype(str).eq(selected_day_type)
    ].copy()
    if supply.empty:
        raise NetworkKpiError(
            f"No hay oferta operacional para {selected_day_type}."
        )
    scheduled_departures_total = float(
        supply["scheduled_departures"].sum()
    )
    scheduled_capacity_total = float(
        supply["capacity_places_per_period"].sum()
    )
    scheduled_vehicle_km_total = float(
        supply["scheduled_vehicle_km"].sum()
    )
    supply_reference_date = _unique_value(
        supply,
        "reference_date",
        "La oferta",
    )
    if supply_reference_date != crosswalk_reference_date:
        raise NetworkKpiError(
            "La fecha de la oferta no coincide con la homologación: "
            f"{supply_reference_date} != {crosswalk_reference_date}."
        )

    period_catalog = _period_catalog(supply)
    mapped_stages = _assign_periods(mapped_stages, period_catalog)
    demand = (
        mapped_stages.groupby(
            [
                "route_id",
                "direction_id",
                "period_code",
                "period_order",
            ],
            as_index=False,
        )
        .agg(
            total_boardings=("expanded_boardings", "sum"),
            high_confidence_total_boardings=(
                "high_confidence_boardings",
                "sum",
            ),
            observed_service_days=("service_date", "nunique"),
        )
    )
    demand["average_boardings"] = (
        demand["total_boardings"] / number_of_days
    )
    demand["high_confidence_average_boardings"] = (
        demand["high_confidence_total_boardings"] / number_of_days
    )
    demand = demand.drop(
        columns=["total_boardings", "high_confidence_total_boardings"]
    )

    scheduled = _aggregate_network_supply(supply)
    merged = scheduled.merge(
        demand,
        on=[
            "route_id",
            "direction_id",
            "period_code",
            "period_order",
        ],
        how="left",
        validate="one_to_one",
    )
    demand_keys = demand[
        ["route_id", "direction_id", "period_code", "period_order"]
    ]
    unmatched_demand = demand_keys.merge(
        scheduled[
            ["route_id", "direction_id", "period_code", "period_order"]
        ],
        on=[
            "route_id",
            "direction_id",
            "period_code",
            "period_order",
        ],
        how="left",
        indicator=True,
    )
    if unmatched_demand["_merge"].eq("left_only").any():
        raise NetworkKpiError(
            "Hay demanda homologada sin una clave operacional equivalente."
        )

    merged["average_boardings"] = merged["average_boardings"].fillna(0.0)
    merged["high_confidence_average_boardings"] = (
        merged["high_confidence_average_boardings"].fillna(0.0)
    )
    merged["high_confidence_demand_share_pct"] = (
        merged["high_confidence_average_boardings"]
        .div(merged["average_boardings"].where(
            merged["average_boardings"].gt(0)
        ))
        .mul(100)
    )
    merged["mapping_confidence"] = _mapping_confidence(merged)
    merged["observed_service_days"] = (
        merged["observed_service_days"].fillna(0).astype("int16")
    )
    merged["boardings_per_departure"] = [
        _ratio(boardings, departures)
        for boardings, departures in zip(
            merged["average_boardings"],
            merged["scheduled_departures"],
            strict=True,
        )
    ]
    merged["boarding_capacity_intensity_pct"] = [
        (
            None
            if capacity <= 0
            else boardings / capacity * 100
        )
        for boardings, capacity in zip(
            merged["average_boardings"],
            merged["scheduled_capacity_places"],
            strict=True,
        )
    ]
    merged["boardings_per_vehicle_km"] = [
        _ratio(boardings, vehicle_km)
        for boardings, vehicle_km in zip(
            merged["average_boardings"],
            merged["scheduled_vehicle_km"],
            strict=True,
        )
    ]
    no_departures = merged["scheduled_departures"].le(0)
    merged["demand_without_scheduled_departures"] = (
        merged["average_boardings"].where(no_departures, 0.0)
    )
    merged["diagnostic_status"] = _diagnostic_status(merged)

    destinations = _destination_catalog(route_catalog_path)
    merged["route_key"] = merged["route_id"].str.casefold()
    merged = merged.merge(
        destinations,
        on=["route_key", "direction_id"],
        how="left",
        validate="many_to_one",
    ).drop(columns="route_key")
    merged["destination"] = merged["destination"].fillna("N/D")
    merged.insert(0, "period", period)
    merged.insert(1, "reference_date", supply_reference_date)
    merged.insert(2, "day_type", selected_day_type)
    merged.insert(3, "service_days", number_of_days)
    merged = merged[[field.name for field in NETWORK_KPI_SCHEMA]]
    merged = merged.sort_values(
        ["route_id", "direction_id", "period_order"],
        kind="stable",
    ).reset_index(drop=True)

    for column in (
        "scheduled_frequency_buses_per_hour",
        "scheduled_departures",
        "scheduled_capacity_places",
        "scheduled_vehicle_km",
        "average_places_per_departure",
        "average_distance_km",
        "average_boardings",
        "high_confidence_average_boardings",
        "high_confidence_demand_share_pct",
        "boardings_per_departure",
        "boarding_capacity_intensity_pct",
        "boardings_per_vehicle_km",
        "demand_without_scheduled_departures",
    ):
        merged[column] = merged[column].round(4)

    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    period_token = period.replace("-", "_")
    date_token = supply_reference_date.replace("-", "_")
    day_token = selected_day_type.lower()
    output_path = (
        processed_dir
        / f"network_kpis_{period_token}_{date_token}_{day_token}.parquet"
    )
    report_path = (
        reports_dir
        / f"network_kpis_{period_token}_{date_token}_{day_token}.json"
    )
    table = pa.Table.from_pandas(
        merged,
        schema=NETWORK_KPI_SCHEMA,
        preserve_index=False,
        safe=True,
    )
    pq.write_table(table, output_path, compression="zstd")

    active = merged["scheduled_departures"].gt(0)
    active_directions = merged.loc[
        active, ["route_id", "direction_id"]
    ].drop_duplicates()
    current_directions = merged.loc[
        active & merged["direction_in_current_gtfs"],
        ["route_id", "direction_id"],
    ].drop_duplicates()
    status_counts = merged["diagnostic_status"].value_counts()
    no_supply = merged["diagnostic_status"].eq(
        "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
    )
    high_confidence_no_supply = (
        no_supply & merged["mapping_confidence"].eq("HIGH")
    )
    supply_without_demand = merged["diagnostic_status"].eq(
        "SUPPLY_WITHOUT_OBSERVED_BOARDINGS"
    )
    comparable = merged["diagnostic_status"].eq("COMPARABLE")
    result = NetworkKpiResult(
        stage_path=str(stage_path),
        crosswalk_path=str(crosswalk_path),
        supply_path=str(supply_path),
        output_path=str(output_path),
        report_path=str(report_path),
        period=period,
        reference_date=supply_reference_date,
        day_type=selected_day_type,
        service_dates=service_dates,
        output_rows=int(len(merged)),
        unique_routes=int(merged["route_id"].str.casefold().nunique()),
        unique_route_directions=int(
            merged[["route_id", "direction_id"]]
            .drop_duplicates()
            .shape[0]
        ),
        bus_zp_average_boardings=round(
            bus_zp_boardings / number_of_days,
            4,
        ),
        mapped_average_boardings=round(
            mapped_boardings / number_of_days,
            4,
        ),
        demand_mapping_coverage_pct=round(
            _pct(mapped_boardings, bus_zp_boardings),
            4,
        ),
        high_confidence_mapped_average_boardings=round(
            high_confidence_mapped_boardings / number_of_days,
            4,
        ),
        high_confidence_share_of_mapped_demand_pct=round(
            _pct(
                high_confidence_mapped_boardings,
                mapped_boardings,
            ),
            4,
        ),
        scheduled_departures=round(
            scheduled_departures_total,
            4,
        ),
        scheduled_capacity_places=round(
            scheduled_capacity_total,
            4,
        ),
        scheduled_vehicle_km=round(
            scheduled_vehicle_km_total,
            4,
        ),
        comparable_rows=int(status_counts.get("COMPARABLE", 0)),
        high_confidence_comparable_rows=int(
            (comparable & merged["mapping_confidence"].eq("HIGH")).sum()
        ),
        demand_without_supply_rows=int(no_supply.sum()),
        demand_without_supply_average_boardings=round(
            float(
                merged.loc[
                    no_supply,
                    "demand_without_scheduled_departures",
                ].sum()
            ),
            4,
        ),
        high_confidence_demand_without_supply_rows=int(
            high_confidence_no_supply.sum()
        ),
        high_confidence_demand_without_supply_average_boardings=round(
            float(
                merged.loc[
                    high_confidence_no_supply,
                    "demand_without_scheduled_departures",
                ].sum()
            ),
            4,
        ),
        supply_without_observed_demand_rows=int(
            status_counts.get("SUPPLY_WITHOUT_OBSERVED_BOARDINGS", 0)
        ),
        inactive_rows=int(status_counts.get("INACTIVE", 0)),
        active_current_gtfs_direction_coverage_pct=round(
            _pct(
                float(len(current_directions)),
                float(len(active_directions)),
            ),
            4,
        ),
        top_demand_without_supply=_top_exceptions(
            merged,
            no_supply,
            sort_column="average_boardings",
        ),
        top_supply_without_observed_demand=_top_exceptions(
            merged,
            supply_without_demand,
            sort_column="scheduled_departures",
        ),
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result


def _safe_token(value: str) -> str:
    token = re.sub(r"[^A-Za-z0-9_-]+", "_", value.strip())
    return token.strip("_") or "all"


def rank_network_kpis(
    kpi_path: Path,
    reports_dir: Path,
    *,
    metric: str = "intensity",
    order: str = "high",
    top_n: int = 20,
    period_code: str | None = None,
    direction_id: int | None = None,
    min_average_boardings: float = 100.0,
    minimum_mapping_confidence: str = "high",
) -> NetworkRankingResult:
    """Ordena filas comparables sin convertir el ranking en recomendación."""
    if not kpi_path.exists():
        raise NetworkKpiError(f"No existe el dataset de KPIs: {kpi_path}")
    selected_metric = metric.strip().casefold()
    if selected_metric not in RANKING_METRICS:
        raise NetworkKpiError(
            "metric debe ser: " + ", ".join(RANKING_METRICS)
        )
    selected_order = order.strip().casefold()
    if selected_order not in {"high", "low"}:
        raise NetworkKpiError("order debe ser high o low.")
    if top_n < 1:
        raise NetworkKpiError("top_n debe ser mayor que cero.")
    if direction_id not in {None, 0, 1}:
        raise NetworkKpiError("direction_id debe ser 0 o 1.")
    if min_average_boardings < 0:
        raise NetworkKpiError(
            "min_average_boardings no puede ser negativo."
        )
    selected_confidence = minimum_mapping_confidence.strip().casefold()
    confidence_filters = {
        "high": {"HIGH"},
        "mixed": {"HIGH", "MIXED"},
        "any": {"HIGH", "MIXED", "LOW"},
    }
    if selected_confidence not in confidence_filters:
        raise NetworkKpiError(
            "minimum_mapping_confidence debe ser high, mixed o any."
        )

    frame = pd.read_parquet(kpi_path)
    for column in ("period", "reference_date", "day_type"):
        _unique_value(frame, column, "El dataset de KPIs")
    selected = frame.loc[
        frame["diagnostic_status"].eq("COMPARABLE")
        & frame["average_boardings"].ge(min_average_boardings)
        & frame["mapping_confidence"].isin(
            confidence_filters[selected_confidence]
        )
    ].copy()
    selected_period = None
    if period_code is not None:
        query = _normalise_token(period_code)
        selected = selected.loc[
            selected["period_code"].map(_normalise_token).eq(query)
        ]
        selected_period = query
    if direction_id is not None:
        selected = selected.loc[
            selected["direction_id"].astype(int).eq(direction_id)
        ]
    metric_column = RANKING_METRICS[selected_metric]
    selected = selected.loc[selected[metric_column].notna()]
    if selected.empty:
        raise NetworkKpiError(
            "Ninguna fila cumple los filtros del ranking."
        )
    ascending = selected_order == "low"
    selected = selected.sort_values(
        [metric_column, "average_boardings", "route_id", "direction_id"],
        ascending=[ascending, ascending, True, True],
        kind="stable",
    )
    eligible_rows = len(selected)
    selected = selected.head(top_n)
    rows = []
    for rank, row in enumerate(selected.itertuples(index=False), start=1):
        rows.append(
            {
                "rank": rank,
                "route_id": str(row.route_id),
                "direction_id": int(row.direction_id),
                "destination": str(row.destination),
                "period_code": str(row.period_code),
                "time_range": f"{row.start_time}-{row.end_time}",
                "average_boardings": round(
                    float(row.average_boardings),
                    4,
                ),
                "scheduled_departures": round(
                    float(row.scheduled_departures),
                    4,
                ),
                "boardings_per_departure": round(
                    float(row.boardings_per_departure),
                    4,
                ),
                "boarding_capacity_intensity_pct": round(
                    float(row.boarding_capacity_intensity_pct),
                    4,
                ),
                "boardings_per_vehicle_km": round(
                    float(row.boardings_per_vehicle_km),
                    4,
                ),
                "metric_value": round(
                    float(getattr(row, metric_column)),
                    4,
                ),
            }
        )

    reports_dir.mkdir(parents=True, exist_ok=True)
    period_value = _unique_value(frame, "period", "El dataset de KPIs")
    reference_date = _unique_value(
        frame,
        "reference_date",
        "El dataset de KPIs",
    )
    day_type = _unique_value(
        frame,
        "day_type",
        "El dataset de KPIs",
    )
    filter_token = _safe_token(selected_period or "all")
    report_path = (
        reports_dir
        / (
            f"network_ranking_{period_value.replace('-', '_')}_"
            f"{reference_date.replace('-', '_')}_{day_type.lower()}_"
            f"{selected_metric}_{selected_order}_{filter_token}_"
            f"{selected_confidence}.json"
        )
    )
    result = NetworkRankingResult(
        source_path=str(kpi_path),
        period=period_value,
        reference_date=reference_date,
        day_type=day_type,
        metric=selected_metric,
        metric_column=metric_column,
        order=selected_order,
        period_code=selected_period,
        direction_id=direction_id,
        min_average_boardings=float(min_average_boardings),
        minimum_mapping_confidence=selected_confidence,
        eligible_rows=eligible_rows,
        rows=rows,
        report_path=str(report_path),
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
