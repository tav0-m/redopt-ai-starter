from __future__ import annotations

import json
import math
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from redopt.artifacts import CapacityScope

FEASIBILITY_SCHEMA = pa.schema(
    [
        ("period", pa.string()),
        ("reference_date", pa.string()),
        ("day_type", pa.string()),
        ("route_id", pa.string()),
        ("direction_id", pa.int8()),
        ("profile_model", pa.string()),
        ("period_code", pa.string()),
        ("period_order", pa.int8()),
        ("start_time", pa.string()),
        ("end_time", pa.string()),
        ("period_duration_minutes", pa.float64()),
        ("demand_change_pct", pa.float64()),
        ("baseline_scheduled_departures", pa.float64()),
        ("mean_required_additional_departures", pa.int16()),
        ("required_additional_departures", pa.int16()),
        ("departure_requirement_basis", pa.string()),
        ("projected_departures", pa.float64()),
        ("baseline_frequency_buses_per_hour", pa.float64()),
        ("projected_frequency_buses_per_hour", pa.float64()),
        ("baseline_headway_minutes", pa.float64()),
        ("projected_headway_minutes", pa.float64()),
        ("gtfs_service_id", pa.string()),
        ("gtfs_trip_template_id", pa.string()),
        ("runtime_source", pa.string()),
        ("runtime_minutes", pa.float64()),
        ("recovery_minutes", pa.float64()),
        ("cycle_time_minutes", pa.float64()),
        ("average_distance_km", pa.float64()),
        ("added_departures_per_hour", pa.float64()),
        ("estimated_additional_active_buses", pa.float64()),
        ("estimated_additional_buses_no_reserve", pa.int16()),
        ("reserve_pct", pa.float64()),
        ("estimated_additional_buses_with_reserve", pa.int16()),
        ("added_vehicle_hours", pa.float64()),
        ("added_vehicle_km", pa.float64()),
        ("available_spare_buses", pa.int32()),
        ("fleet_gap_buses", pa.int32()),
        ("fleet_status", pa.string()),
        ("cost_per_bus_hour", pa.float64()),
        ("cost_per_vehicle_km", pa.float64()),
        ("currency", pa.string()),
        ("estimated_incremental_cost_per_service_day", pa.float64()),
        ("cost_status", pa.string()),
        ("schedule_validation_required", pa.bool_()),
        ("proposal_only", pa.bool_()),
        ("human_review_required", pa.bool_()),
        ("automatic_supply_change_allowed", pa.bool_()),
    ]
)


DAY_SERVICE_IDS = {
    "LABORAL": "L",
    "SABADO": "S",
    "DOMINGO": "D",
}


class OperationalFeasibilityError(ValueError):
    """Indica que la factibilidad no puede estimarse con seguridad."""


@dataclass(frozen=True)
class OperationalFeasibilityResult:
    capacity_scenarios_path: str
    operational_supply_path: str
    trip_sequence_path: str
    route_circularity_path: str
    output_path: str
    csv_path: str
    report_path: str
    period: str
    reference_date: str
    day_type: str
    route_id: str
    direction_id: int
    profile_model: str
    gtfs_reference: str
    selected_demand_change_pct: float
    recovery_minutes: float
    reserve_pct: float
    available_spare_buses: int | None
    cost_per_bus_hour: float | None
    cost_per_vehicle_km: float | None
    currency: str | None
    affected_periods: int
    output_rows: int
    runtime_fallback_periods: int
    total_required_additional_departures: int
    total_mean_required_additional_departures: int
    departure_requirement_basis: str
    maximum_estimated_additional_buses: int
    declared_fleet_gap_buses: int | None
    total_added_vehicle_hours_per_service_day: float
    total_added_vehicle_km_per_service_day: float
    estimated_incremental_cost_per_service_day: float | None
    fleet_status: str
    cost_status: str
    schedule_status: str
    empirical_calibration_available: bool
    calibration_status: str
    overall_status: str
    period_assessments: list[dict[str, object]]
    missing_operational_inputs: list[str]
    assumptions: list[str]
    proposal_only: bool
    human_review_required: bool
    automatic_supply_change_allowed: bool


def _round(value: object, decimals: int = 4) -> float:
    return round(float(value), decimals)


def _ceil(value: float) -> int:
    return max(0, math.ceil(value - 1e-12))


def _unique_value(frame: pd.DataFrame, column: str) -> object:
    values = frame[column].dropna().unique()
    if len(values) != 1:
        raise OperationalFeasibilityError(
            f"Los escenarios deben tener un único valor de {column}."
        )
    return values[0]


def _validate_capacity_scenarios(
    frame: pd.DataFrame,
    demand_change_pct: float,
) -> tuple[pd.DataFrame, tuple[str, str, str, str, int, str]]:
    required = {
        "period",
        "reference_date",
        "day_type",
        "route_id",
        "direction_id",
        "profile_model",
        "period_code",
        "period_order",
        "start_time",
        "end_time",
        "baseline_scheduled_departures",
        "demand_change_pct",
        "added_departures",
        "projected_departures",
        "required_additional_departures",
        "uncertainty_adjusted_required_additional_departures",
        "target_met",
        "uncertainty_target_met",
        "sampling_uncertainty_method",
        "empirical_calibration_available",
        "calibration_status",
        "proposal_only",
        "human_review_required",
        "automatic_supply_change_allowed",
    }
    missing = sorted(required - set(frame.columns))
    if missing:
        raise OperationalFeasibilityError(
            "Faltan columnas en los escenarios: " + ", ".join(missing)
        )
    if frame.empty:
        raise OperationalFeasibilityError(
            "El archivo de escenarios de capacidad está vacío."
        )
    dimensions = tuple(
        _unique_value(frame, column)
        for column in (
            "period",
            "reference_date",
            "day_type",
            "route_id",
            "direction_id",
            "profile_model",
        )
    )
    model = str(dimensions[5]).upper()
    if model != "CIRCULAR":
        raise OperationalFeasibilityError(
            "La primera versión de factibilidad sólo admite perfiles "
            "CIRCULAR; los lineales requieren combinar ambos sentidos."
        )
    safety_valid = (
        frame["proposal_only"].eq(True).all()
        and frame["human_review_required"].eq(True).all()
        and frame["automatic_supply_change_allowed"].eq(False).all()
    )
    if not safety_valid:
        raise OperationalFeasibilityError(
            "Los escenarios no conservan los bloqueos de seguridad."
        )
    uncertainty_methods = set(
        frame["sampling_uncertainty_method"].dropna().astype(str)
    )
    if uncertainty_methods != {"STUDENT_T_MEAN_CI_95"}:
        raise OperationalFeasibilityError(
            "Los escenarios no contienen un IC95 t compatible."
        )
    calibration_values = frame[
        "empirical_calibration_available"
    ].dropna().unique()
    calibration_statuses = set(
        frame["calibration_status"].dropna().astype(str)
    )
    if len(calibration_values) != 1 or len(calibration_statuses) != 1:
        raise OperationalFeasibilityError(
            "Los escenarios tienen calibración ambigua."
        )

    demand = pd.to_numeric(frame["demand_change_pct"], errors="coerce")
    selected = frame.loc[
        (demand - float(demand_change_pct)).abs().le(1e-9)
    ].copy()
    if selected.empty:
        available = sorted(demand.dropna().unique())
        raise OperationalFeasibilityError(
            "No existe el cambio de demanda solicitado. Disponibles: "
            + ", ".join(f"{value:g}%" for value in available)
        )

    recommendation_rows: list[pd.Series] = []
    group_columns = ["period_code", "period_order"]
    for _, period_frame in selected.groupby(group_columns, sort=False):
        required_values = pd.to_numeric(
            period_frame[
                "uncertainty_adjusted_required_additional_departures"
            ],
            errors="coerce",
        ).dropna().unique()
        if len(required_values) != 1:
            raise OperationalFeasibilityError(
                "Hay recomendaciones contradictorias en un período."
            )
        required_departures = int(required_values[0])
        mean_required_values = pd.to_numeric(
            period_frame["required_additional_departures"],
            errors="coerce",
        ).dropna().unique()
        if (
            len(mean_required_values) != 1
            or required_departures < int(mean_required_values[0])
        ):
            raise OperationalFeasibilityError(
                "El requerimiento ajustado por incertidumbre es "
                "inconsistente con el requerimiento medio."
            )
        if required_departures <= 0:
            continue
        added = pd.to_numeric(
            period_frame["added_departures"], errors="coerce"
        )
        candidate = period_frame.loc[added.eq(required_departures)]
        if len(candidate) != 1 or not bool(
            candidate.iloc[0]["uncertainty_target_met"]
        ):
            raise OperationalFeasibilityError(
                "La grilla no contiene la recomendación mínima completa. "
                "Vuelve a ejecutar simulate-route-capacity con un "
                "--max-added-departures mayor."
            )
        recommendation_rows.append(candidate.iloc[0])

    recommendations = pd.DataFrame(recommendation_rows)
    if recommendations.empty:
        recommendations = selected.iloc[0:0].copy()
    else:
        recommendations = recommendations.sort_values(
            ["period_order", "period_code"], kind="stable"
        )
    return recommendations, (
        str(dimensions[0]),
        str(dimensions[1]),
        str(dimensions[2]).upper(),
        str(dimensions[3]),
        int(dimensions[4]),
        model,
    )


def _validate_circularity(
    path: Path,
    route_id: str,
    direction_id: int,
) -> None:
    if not path.is_file():
        raise OperationalFeasibilityError(
            f"No existe la auditoría de circularidad: {path}"
        )
    frame = pd.read_csv(
        path,
        dtype={"route_id": "string", "direction_id": "Int64"},
        usecols=["route_id", "direction_id", "circularity_status"],
    )
    selected = frame.loc[
        frame["route_id"].astype(str).str.casefold().eq(route_id.casefold())
        & frame["direction_id"].eq(direction_id)
    ]
    if len(selected) != 1:
        raise OperationalFeasibilityError(
            "No existe una clasificación única de circularidad para el "
            f"recorrido {route_id} sentido {direction_id}."
        )
    if str(selected.iloc[0]["circularity_status"]) != "CONFIRMED_CIRCULAR":
        raise OperationalFeasibilityError(
            "El recorrido-sentido no está confirmado como circular."
        )


def _runtime_catalog(
    path: Path,
    *,
    route_id: str,
    direction_id: int,
    day_type: str,
) -> tuple[pd.DataFrame, str]:
    if not path.is_file():
        raise OperationalFeasibilityError(
            f"No existe la secuencia GTFS: {path}"
        )
    service_id = DAY_SERVICE_IDS.get(day_type)
    if service_id is None:
        raise OperationalFeasibilityError(
            f"Tipo de día no soportado: {day_type}."
        )
    frame = pd.read_parquet(
        path,
        columns=[
            "trip_id",
            "arrival_seconds",
            "departure_seconds",
            "route_id",
            "service_id",
            "direction_id",
        ],
    )
    selected = frame.loc[
        frame["route_id"].astype(str).str.casefold().eq(route_id.casefold())
        & frame["direction_id"].astype(str).eq(str(direction_id))
        & frame["service_id"].astype(str).str.upper().eq(service_id)
    ].copy()
    if selected.empty:
        raise OperationalFeasibilityError(
            f"El GTFS no tiene plantillas {day_type} para {route_id} "
            f"sentido {direction_id}."
        )
    selected["arrival_seconds"] = pd.to_numeric(
        selected["arrival_seconds"], errors="coerce"
    )
    selected["departure_seconds"] = pd.to_numeric(
        selected["departure_seconds"], errors="coerce"
    )
    trips = (
        selected.groupby("trip_id", as_index=False)
        .agg(
            start_seconds=("departure_seconds", "min"),
            end_seconds=("arrival_seconds", "max"),
        )
    )
    trips["runtime_minutes"] = (
        trips["end_seconds"] - trips["start_seconds"]
    ) / 60
    trips["period_order"] = trips["trip_id"].astype(str).str.extract(
        r"-B(\d+)$", expand=False
    )
    trips["period_order"] = pd.to_numeric(
        trips["period_order"], errors="coerce"
    )
    trips = trips.loc[
        trips["period_order"].notna()
        & trips["runtime_minutes"].gt(0)
        & trips["runtime_minutes"].le(360)
    ].copy()
    if trips.empty:
        raise OperationalFeasibilityError(
            "No se pudieron derivar tiempos de ciclo GTFS válidos."
        )
    trips["period_order"] = trips["period_order"].astype(int)
    return trips, service_id


def _supply_catalog(
    path: Path,
    *,
    reference_date: str,
    day_type: str,
    route_id: str,
    direction_id: int,
) -> pd.DataFrame:
    if not path.is_file():
        raise OperationalFeasibilityError(
            f"No existe la oferta operacional: {path}"
        )
    supply = pd.read_parquet(path)
    required = {
        "reference_date",
        "route_id",
        "direction_id",
        "day_type",
        "period_code",
        "period_order",
        "start_time",
        "end_time",
        "duration_hours",
        "scheduled_departures",
        "scheduled_vehicle_km",
    }
    missing = sorted(required - set(supply.columns))
    if missing:
        raise OperationalFeasibilityError(
            "Faltan columnas en la oferta: " + ", ".join(missing)
        )
    selected = supply.loc[
        supply["reference_date"].astype(str).eq(reference_date)
        & supply["route_id"].astype(str).str.casefold().eq(route_id.casefold())
        & supply["direction_id"].astype(str).eq(str(direction_id))
        & supply["day_type"].astype(str).str.upper().eq(day_type)
    ].copy()
    if selected.empty:
        raise OperationalFeasibilityError(
            "La oferta no contiene el recorrido, sentido, fecha y tipo de "
            "día solicitados."
        )
    for column in (
        "duration_hours",
        "scheduled_departures",
        "scheduled_vehicle_km",
    ):
        selected[column] = pd.to_numeric(selected[column], errors="coerce")
    group_columns = [
        "period_code",
        "period_order",
        "start_time",
        "end_time",
    ]
    catalog = (
        selected.groupby(group_columns, as_index=False)
        .agg(
            duration_hours=("duration_hours", "first"),
            duration_variants=("duration_hours", "nunique"),
            scheduled_departures=("scheduled_departures", "sum"),
            scheduled_vehicle_km=("scheduled_vehicle_km", "sum"),
        )
        .sort_values("period_order", kind="stable")
    )
    if catalog["duration_variants"].gt(1).any():
        raise OperationalFeasibilityError(
            "La oferta tiene duraciones contradictorias para un período."
        )
    if (
        catalog["duration_hours"].le(0).any()
        or catalog["scheduled_departures"].le(0).any()
    ):
        raise OperationalFeasibilityError(
            "La oferta seleccionada tiene duraciones o salidas no positivas."
        )
    catalog["average_distance_km"] = (
        catalog["scheduled_vehicle_km"]
        / catalog["scheduled_departures"]
    )
    return catalog.drop(columns="duration_variants")


def evaluate_operational_feasibility(
    *,
    capacity_scenarios_path: Path,
    operational_supply_path: Path,
    trip_sequence_path: Path,
    route_circularity_path: Path,
    processed_dir: Path,
    reports_dir: Path,
    gtfs_reference: str,
    demand_change_pct: float = 0.0,
    recovery_minutes: float = 10.0,
    reserve_pct: float = 15.0,
    available_spare_buses: int | None = None,
    cost_per_bus_hour: float | None = None,
    cost_per_vehicle_km: float | None = None,
    currency: str = "CLP",
) -> OperationalFeasibilityResult:
    """Estima recursos para una propuesta sin alterar la oferta oficial."""
    if not capacity_scenarios_path.is_file():
        raise OperationalFeasibilityError(
            f"No existen los escenarios: {capacity_scenarios_path}"
        )
    if not 0 <= recovery_minutes <= 180:
        raise OperationalFeasibilityError(
            "recovery_minutes debe estar entre 0 y 180."
        )
    if not 0 <= reserve_pct <= 100:
        raise OperationalFeasibilityError(
            "reserve_pct debe estar entre 0 y 100."
        )
    if available_spare_buses is not None and available_spare_buses < 0:
        raise OperationalFeasibilityError(
            "available_spare_buses no puede ser negativo."
        )
    costs = (cost_per_bus_hour, cost_per_vehicle_km)
    if (costs[0] is None) != (costs[1] is None):
        raise OperationalFeasibilityError(
            "Debes informar conjuntamente cost_per_bus_hour y "
            "cost_per_vehicle_km."
        )
    if any(value is not None and value < 0 for value in costs):
        raise OperationalFeasibilityError(
            "Los costos unitarios no pueden ser negativos."
        )
    selected_currency = currency.strip().upper()
    if costs[0] is not None and not selected_currency:
        raise OperationalFeasibilityError(
            "currency no puede estar vacío cuando se estiman costos."
        )

    scenarios = pd.read_parquet(capacity_scenarios_path)
    recommendations, dimensions = _validate_capacity_scenarios(
        scenarios, demand_change_pct
    )
    period, reference_date, day_type, route_id, direction_id, model = (
        dimensions
    )
    empirical_calibration_available = bool(
        _unique_value(scenarios, "empirical_calibration_available")
    )
    calibration_status = str(
        _unique_value(scenarios, "calibration_status")
    )
    _validate_circularity(
        route_circularity_path, route_id, direction_id
    )
    runtimes, service_id = _runtime_catalog(
        trip_sequence_path,
        route_id=route_id,
        direction_id=direction_id,
        day_type=day_type,
    )
    supply = _supply_catalog(
        operational_supply_path,
        reference_date=reference_date,
        day_type=day_type,
        route_id=route_id,
        direction_id=direction_id,
    )

    runtime_by_period = {
        int(period_order): group
        for period_order, group in runtimes.groupby("period_order")
    }
    day_median_runtime = float(runtimes["runtime_minutes"].median())
    rows: list[dict[str, object]] = []
    fallback_periods = 0
    for scenario in recommendations.itertuples(index=False):
        period_supply = supply.loc[
            supply["period_code"].astype(str).eq(str(scenario.period_code))
            & supply["period_order"].astype(int).eq(
                int(scenario.period_order)
            )
        ]
        if len(period_supply) != 1:
            raise OperationalFeasibilityError(
                f"La oferta no tiene una fila única para {scenario.period_code}."
            )
        supply_row = period_supply.iloc[0]
        baseline_departures = float(scenario.baseline_scheduled_departures)
        supply_departures = float(supply_row["scheduled_departures"])
        if not math.isclose(
            baseline_departures, supply_departures, abs_tol=1e-6
        ):
            raise OperationalFeasibilityError(
                f"Las salidas de {scenario.period_code} no coinciden entre "
                "el escenario y la oferta operacional."
            )
        runtime_group = runtime_by_period.get(int(scenario.period_order))
        if runtime_group is None:
            runtime_minutes = day_median_runtime
            trip_template = "DAY_MEDIAN"
            runtime_source = "GTFS_DAY_MEDIAN_FALLBACK"
            fallback_periods += 1
        else:
            runtime_minutes = float(
                runtime_group["runtime_minutes"].median()
            )
            trip_template = "|".join(
                sorted(runtime_group["trip_id"].astype(str).unique())
            )
            runtime_source = "GTFS_PERIOD_TEMPLATE"

        period_duration_minutes = float(supply_row["duration_hours"]) * 60
        required_departures = int(
            scenario.uncertainty_adjusted_required_additional_departures
        )
        mean_required_departures = int(
            scenario.required_additional_departures
        )
        projected_departures = float(scenario.projected_departures)
        baseline_frequency = baseline_departures / (
            period_duration_minutes / 60
        )
        projected_frequency = projected_departures / (
            period_duration_minutes / 60
        )
        cycle_minutes = runtime_minutes + recovery_minutes
        added_frequency = required_departures / (
            period_duration_minutes / 60
        )
        active_buses = (
            required_departures * cycle_minutes / period_duration_minutes
        )
        buses_no_reserve = _ceil(active_buses)
        buses_with_reserve = _ceil(
            active_buses * (1 + reserve_pct / 100)
        )
        average_distance_km = float(supply_row["average_distance_km"])
        added_vehicle_hours = required_departures * cycle_minutes / 60
        added_vehicle_km = required_departures * average_distance_km

        fleet_gap: int | None
        if available_spare_buses is None:
            fleet_status = "REQUIRES_FLEET_DATA"
            fleet_gap = None
        else:
            fleet_gap = max(0, buses_with_reserve - available_spare_buses)
            fleet_status = (
                "WITHIN_DECLARED_SPARE_FLEET"
                if fleet_gap == 0
                else "INSUFFICIENT_DECLARED_SPARE_FLEET"
            )

        estimated_cost: float | None
        if cost_per_bus_hour is None:
            estimated_cost = None
            cost_status = "REQUIRES_UNIT_COSTS"
        else:
            assert cost_per_vehicle_km is not None
            estimated_cost = (
                added_vehicle_hours * cost_per_bus_hour
                + added_vehicle_km * cost_per_vehicle_km
            )
            cost_status = "PARAMETRIC_ESTIMATE"

        rows.append(
            {
                "period": period,
                "reference_date": reference_date,
                "day_type": day_type,
                "route_id": route_id,
                "direction_id": direction_id,
                "profile_model": model,
                "period_code": str(scenario.period_code),
                "period_order": int(scenario.period_order),
                "start_time": str(scenario.start_time),
                "end_time": str(scenario.end_time),
                "period_duration_minutes": _round(
                    period_duration_minutes
                ),
                "demand_change_pct": _round(demand_change_pct),
                "baseline_scheduled_departures": _round(
                    baseline_departures
                ),
                "mean_required_additional_departures": (
                    mean_required_departures
                ),
                "required_additional_departures": required_departures,
                "departure_requirement_basis": "CI95_UPPER_BOUND",
                "projected_departures": _round(projected_departures),
                "baseline_frequency_buses_per_hour": _round(
                    baseline_frequency
                ),
                "projected_frequency_buses_per_hour": _round(
                    projected_frequency
                ),
                "baseline_headway_minutes": _round(
                    60 / baseline_frequency
                ),
                "projected_headway_minutes": _round(
                    60 / projected_frequency
                ),
                "gtfs_service_id": service_id,
                "gtfs_trip_template_id": trip_template,
                "runtime_source": runtime_source,
                "runtime_minutes": _round(runtime_minutes),
                "recovery_minutes": _round(recovery_minutes),
                "cycle_time_minutes": _round(cycle_minutes),
                "average_distance_km": _round(average_distance_km),
                "added_departures_per_hour": _round(added_frequency),
                "estimated_additional_active_buses": _round(active_buses),
                "estimated_additional_buses_no_reserve": buses_no_reserve,
                "reserve_pct": _round(reserve_pct),
                "estimated_additional_buses_with_reserve": (
                    buses_with_reserve
                ),
                "added_vehicle_hours": _round(added_vehicle_hours),
                "added_vehicle_km": _round(added_vehicle_km),
                "available_spare_buses": available_spare_buses,
                "fleet_gap_buses": fleet_gap,
                "fleet_status": fleet_status,
                "cost_per_bus_hour": cost_per_bus_hour,
                "cost_per_vehicle_km": cost_per_vehicle_km,
                "currency": (
                    selected_currency if cost_per_bus_hour is not None else None
                ),
                "estimated_incremental_cost_per_service_day": (
                    None if estimated_cost is None else _round(estimated_cost)
                ),
                "cost_status": cost_status,
                "schedule_validation_required": True,
                "proposal_only": True,
                "human_review_required": True,
                "automatic_supply_change_allowed": False,
            }
        )

    output = pd.DataFrame(rows, columns=[
        field.name for field in FEASIBILITY_SCHEMA
    ])
    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    scope = CapacityScope(
        period=period,
        route_id=route_id,
        direction_id=direction_id,
        profile_model=model,
        day_type=day_type,
        demand_change_pct=float(demand_change_pct),
    )
    output_path = scope.path(processed_dir, "capacity_feasibility", ".parquet")
    csv_path = scope.path(reports_dir, "capacity_feasibility", ".csv")
    report_path = scope.path(reports_dir, "capacity_feasibility", ".json")
    pq.write_table(
        pa.Table.from_pandas(
            output,
            schema=FEASIBILITY_SCHEMA,
            preserve_index=False,
            safe=True,
        ),
        output_path,
        compression="zstd",
    )
    output.to_csv(csv_path, index=False, encoding="utf-8-sig")

    total_departures = int(
        output["required_additional_departures"].sum()
    )
    total_mean_departures = int(
        output["mean_required_additional_departures"].sum()
    )
    maximum_buses = (
        int(output["estimated_additional_buses_with_reserve"].max())
        if not output.empty
        else 0
    )
    total_hours = float(output["added_vehicle_hours"].sum())
    total_km = float(output["added_vehicle_km"].sum())
    total_cost = (
        None
        if cost_per_bus_hour is None
        else float(
            output["estimated_incremental_cost_per_service_day"].sum()
        )
    )
    if available_spare_buses is None:
        declared_gap = None
        overall_fleet_status = "REQUIRES_FLEET_DATA"
    else:
        declared_gap = max(0, maximum_buses - available_spare_buses)
        overall_fleet_status = (
            "WITHIN_DECLARED_SPARE_FLEET"
            if declared_gap == 0
            else "INSUFFICIENT_DECLARED_SPARE_FLEET"
        )
    overall_cost_status = (
        "REQUIRES_UNIT_COSTS"
        if cost_per_bus_hour is None
        else "PARAMETRIC_ESTIMATE"
    )
    missing_inputs: list[str] = []
    if available_spare_buses is None:
        missing_inputs.append("available_spare_buses")
    if cost_per_bus_hour is None:
        missing_inputs.extend(
            ["cost_per_bus_hour", "cost_per_vehicle_km"]
        )

    if total_departures == 0:
        overall_status = "NO_ADDITIONAL_SUPPLY_REQUIRED"
    elif available_spare_buses is None and cost_per_bus_hour is None:
        overall_status = "REQUIRES_FLEET_AND_COST_INPUTS"
    elif available_spare_buses is None:
        overall_status = "REQUIRES_FLEET_INPUT"
    elif declared_gap and declared_gap > 0:
        overall_status = "INSUFFICIENT_DECLARED_FLEET"
    elif cost_per_bus_hour is None:
        overall_status = "REQUIRES_COST_INPUTS"
    else:
        overall_status = (
            "CONDITIONALLY_FEASIBLE_PENDING_TIMETABLE_VALIDATION"
        )

    assessments = [
        {
            "period_code": str(row.period_code),
            "time_range": f"{row.start_time}-{row.end_time}",
            "required_additional_departures": int(
                row.required_additional_departures
            ),
            "mean_required_additional_departures": int(
                row.mean_required_additional_departures
            ),
            "departure_requirement_basis": str(
                row.departure_requirement_basis
            ),
            "baseline_headway_minutes": _round(
                row.baseline_headway_minutes
            ),
            "projected_headway_minutes": _round(
                row.projected_headway_minutes
            ),
            "runtime_minutes": _round(row.runtime_minutes),
            "cycle_time_minutes": _round(row.cycle_time_minutes),
            "estimated_additional_buses_with_reserve": int(
                row.estimated_additional_buses_with_reserve
            ),
            "added_vehicle_hours": _round(row.added_vehicle_hours),
            "added_vehicle_km": _round(row.added_vehicle_km),
            "fleet_status": str(row.fleet_status),
            "estimated_incremental_cost_per_service_day": (
                None
                if pd.isna(
                    row.estimated_incremental_cost_per_service_day
                )
                else _round(
                    row.estimated_incremental_cost_per_service_day
                )
            ),
        }
        for row in output.itertuples(index=False)
    ]
    result = OperationalFeasibilityResult(
        capacity_scenarios_path=str(capacity_scenarios_path),
        operational_supply_path=str(operational_supply_path),
        trip_sequence_path=str(trip_sequence_path),
        route_circularity_path=str(route_circularity_path),
        output_path=str(output_path),
        csv_path=str(csv_path),
        report_path=str(report_path),
        period=period,
        reference_date=reference_date,
        day_type=day_type,
        route_id=route_id,
        direction_id=direction_id,
        profile_model=model,
        gtfs_reference=str(gtfs_reference),
        selected_demand_change_pct=_round(demand_change_pct),
        recovery_minutes=_round(recovery_minutes),
        reserve_pct=_round(reserve_pct),
        available_spare_buses=available_spare_buses,
        cost_per_bus_hour=(
            None
            if cost_per_bus_hour is None
            else _round(cost_per_bus_hour)
        ),
        cost_per_vehicle_km=(
            None
            if cost_per_vehicle_km is None
            else _round(cost_per_vehicle_km)
        ),
        currency=(
            selected_currency if cost_per_bus_hour is not None else None
        ),
        affected_periods=len(output),
        output_rows=len(output),
        runtime_fallback_periods=fallback_periods,
        total_required_additional_departures=total_departures,
        total_mean_required_additional_departures=(
            total_mean_departures
        ),
        departure_requirement_basis="CI95_UPPER_BOUND",
        maximum_estimated_additional_buses=maximum_buses,
        declared_fleet_gap_buses=declared_gap,
        total_added_vehicle_hours_per_service_day=_round(total_hours),
        total_added_vehicle_km_per_service_day=_round(total_km),
        estimated_incremental_cost_per_service_day=(
            None if total_cost is None else _round(total_cost)
        ),
        fleet_status=overall_fleet_status,
        cost_status=overall_cost_status,
        schedule_status="REQUIRES_TIMETABLE_SIMULATION",
        empirical_calibration_available=(
            empirical_calibration_available
        ),
        calibration_status=calibration_status,
        overall_status=overall_status,
        period_assessments=assessments,
        missing_operational_inputs=missing_inputs,
        assumptions=[
            "El tiempo de ciclo usa duración GTFS más recuperación.",
            "Las salidas adicionales se distribuyen dentro del período.",
            "El requerimiento usa el límite superior del IC95 de carga.",
            "El IC95 aún no posee calibración empírica futura.",
            "La flota es una aproximación continua redondeada hacia arriba.",
            "El máximo entre períodos no reemplaza un nuevo horario.",
            "El costo suma horas de ciclo y kilómetros adicionales.",
            "La propuesta requiere validación de terminal, tráfico y flota.",
        ],
        proposal_only=True,
        human_review_required=True,
        automatic_supply_change_allowed=False,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
