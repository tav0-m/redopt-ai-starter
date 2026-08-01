from __future__ import annotations

import json
import math
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from redopt.analysis.route_demand import _safe_report_token


SCENARIO_SCHEMA = pa.schema(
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
        ("peak_from_stop_id", pa.string()),
        ("peak_from_stop_name", pa.string()),
        ("peak_to_stop_id", pa.string()),
        ("peak_to_stop_name", pa.string()),
        ("baseline_peak_passenger_crossings_per_day", pa.float64()),
        ("baseline_scheduled_departures", pa.float64()),
        ("average_places_per_departure", pa.float64()),
        ("baseline_peak_load_factor_pct", pa.float64()),
        ("demand_change_pct", pa.float64()),
        ("demand_multiplier", pa.float64()),
        ("added_departures", pa.int16()),
        ("projected_departures", pa.float64()),
        ("added_capacity_places", pa.float64()),
        ("projected_capacity_places", pa.float64()),
        ("projected_peak_passenger_crossings_per_day", pa.float64()),
        ("projected_peak_load_factor_pct", pa.float64()),
        ("load_factor_change_pct_points", pa.float64()),
        ("target_load_factor_pct", pa.float64()),
        ("required_additional_departures", pa.int16()),
        ("target_met", pa.bool_()),
        ("is_minimum_target_scenario", pa.bool_()),
        ("scenario_status", pa.string()),
        ("proposal_only", pa.bool_()),
        ("human_review_required", pa.bool_()),
        ("automatic_supply_change_allowed", pa.bool_()),
    ]
)


class CapacityScenarioError(ValueError):
    """Indica que no puede construirse una simulación de capacidad."""


@dataclass(frozen=True)
class CapacityScenarioResult:
    profile_path: str
    output_path: str
    csv_path: str
    report_path: str
    period: str
    reference_date: str
    day_type: str
    route_id: str
    direction_id: int
    profile_model: str
    target_load_factor_pct: float
    demand_changes_pct: list[float]
    maximum_added_departures: int
    operating_periods: int
    scenario_rows: int
    baseline_peak_period_code: str
    baseline_peak_time_range: str
    baseline_peak_from_stop_id: str
    baseline_peak_to_stop_id: str
    baseline_peak_load_factor_pct: float
    baseline_required_additional_departures: int
    conservative_required_additional_departures: int
    period_recommendations: list[dict[str, object]]
    assumptions: list[str]
    overall_status: str
    proposal_only: bool
    human_review_required: bool
    automatic_supply_change_allowed: bool


def _round(value: object, decimals: int = 4) -> float:
    return round(float(value), decimals)


def _required_departures(
    demand: float,
    scheduled_departures: float,
    places_per_departure: float,
    target_load_factor_pct: float,
) -> int:
    target_ratio = target_load_factor_pct / 100
    required_total = demand / (target_ratio * places_per_departure)
    return max(
        0,
        math.ceil(required_total - scheduled_departures - 1e-12),
    )


def _validate_profile(frame: pd.DataFrame) -> tuple[str, str, str, str, int, str]:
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
        "from_stop_id",
        "from_stop_name",
        "to_stop_id",
        "to_stop_name",
        "average_passenger_crossings_per_day",
        "scheduled_departures",
        "average_places_per_departure",
        "estimated_load_factor_pct",
    }
    missing = sorted(required - set(frame.columns))
    if missing:
        raise CapacityScenarioError(
            "Faltan columnas en el perfil: " + ", ".join(missing)
        )
    if frame.empty:
        raise CapacityScenarioError("El perfil de carga está vacío.")
    dimensions = []
    for column in (
        "period",
        "reference_date",
        "day_type",
        "route_id",
        "direction_id",
        "profile_model",
    ):
        values = frame[column].dropna().unique()
        if len(values) != 1:
            raise CapacityScenarioError(
                f"El perfil debe tener un único valor de {column}."
            )
        dimensions.append(values[0])
    return (
        str(dimensions[0]),
        str(dimensions[1]),
        str(dimensions[2]),
        str(dimensions[3]),
        int(dimensions[4]),
        str(dimensions[5]),
    )


def _peak_periods(frame: pd.DataFrame) -> pd.DataFrame:
    selected = frame.copy()
    for column in (
        "average_passenger_crossings_per_day",
        "scheduled_departures",
        "average_places_per_departure",
        "estimated_load_factor_pct",
    ):
        selected[column] = pd.to_numeric(selected[column], errors="coerce")
    selected = selected.loc[
        selected["scheduled_departures"].gt(0)
        & selected["average_places_per_departure"].gt(0)
        & selected["average_passenger_crossings_per_day"].ge(0)
        & selected["estimated_load_factor_pct"].notna()
    ]
    if selected.empty:
        raise CapacityScenarioError(
            "El perfil no tiene períodos con demanda y capacidad comparables."
        )
    peak_indices = selected.groupby("period_code")[
        "estimated_load_factor_pct"
    ].idxmax()
    return selected.loc[peak_indices].sort_values(
        ["period_order", "period_code"],
        kind="stable",
    )


def _recommendations(
    output: pd.DataFrame,
) -> list[dict[str, object]]:
    selected = output.loc[
        output["added_departures"].eq(
            output["required_additional_departures"]
        )
    ].sort_values(
        ["period_order", "demand_change_pct"],
        kind="stable",
    )
    return [
        {
            "period_code": str(row.period_code),
            "time_range": f"{row.start_time}-{row.end_time}",
            "peak_segment": (
                f"{row.peak_from_stop_id}->{row.peak_to_stop_id}"
            ),
            "demand_change_pct": _round(row.demand_change_pct),
            "baseline_peak_load_factor_pct": _round(
                row.baseline_peak_load_factor_pct
            ),
            "required_additional_departures": int(
                row.required_additional_departures
            ),
            "projected_departures": _round(row.projected_departures),
            "projected_peak_load_factor_pct": _round(
                row.projected_peak_load_factor_pct
            ),
        }
        for row in selected.itertuples(index=False)
        if int(row.required_additional_departures) > 0
    ]


def simulate_capacity_scenarios(
    *,
    profile_path: Path,
    processed_dir: Path,
    reports_dir: Path,
    target_load_factor_pct: float = 85.0,
    demand_changes_pct: tuple[float, ...] = (-10.0, 0.0, 10.0),
    maximum_added_departures: int = 4,
) -> CapacityScenarioResult:
    """Simula demanda y salidas sin modificar la oferta programada."""
    if not profile_path.exists():
        raise CapacityScenarioError(f"No existe el perfil: {profile_path}")
    if not 1 <= target_load_factor_pct <= 100:
        raise CapacityScenarioError(
            "target_load_factor_pct debe estar entre 1 y 100."
        )
    if maximum_added_departures < 0 or maximum_added_departures > 50:
        raise CapacityScenarioError(
            "maximum_added_departures debe estar entre 0 y 50."
        )
    changes = tuple(sorted(set(float(value) for value in demand_changes_pct)))
    if not changes or min(changes) <= -100 or max(changes) > 200:
        raise CapacityScenarioError(
            "Los cambios de demanda deben estar entre -100 y 200."
        )

    profile = pd.read_parquet(profile_path)
    period, reference_date, day_type, route_id, direction_id, model = (
        _validate_profile(profile)
    )
    peaks = _peak_periods(profile)
    rows: list[dict[str, object]] = []
    for peak in peaks.itertuples(index=False):
        baseline_demand = float(
            peak.average_passenger_crossings_per_day
        )
        scheduled_departures = float(peak.scheduled_departures)
        places_per_departure = float(peak.average_places_per_departure)
        baseline_load_factor = float(peak.estimated_load_factor_pct)
        for demand_change in changes:
            multiplier = 1 + demand_change / 100
            projected_demand = baseline_demand * multiplier
            required = _required_departures(
                projected_demand,
                scheduled_departures,
                places_per_departure,
                target_load_factor_pct,
            )
            for added_departures in range(maximum_added_departures + 1):
                projected_departures = (
                    scheduled_departures + added_departures
                )
                added_capacity = added_departures * places_per_departure
                projected_capacity = (
                    projected_departures * places_per_departure
                )
                projected_load_factor = (
                    projected_demand / projected_capacity * 100
                )
                target_met = (
                    projected_load_factor <= target_load_factor_pct + 1e-9
                )
                rows.append(
                    {
                        "period": period,
                        "reference_date": reference_date,
                        "day_type": day_type,
                        "route_id": route_id,
                        "direction_id": direction_id,
                        "profile_model": model,
                        "period_code": str(peak.period_code),
                        "period_order": int(peak.period_order),
                        "start_time": str(peak.start_time),
                        "end_time": str(peak.end_time),
                        "peak_from_stop_id": str(peak.from_stop_id),
                        "peak_from_stop_name": str(peak.from_stop_name),
                        "peak_to_stop_id": str(peak.to_stop_id),
                        "peak_to_stop_name": str(peak.to_stop_name),
                        "baseline_peak_passenger_crossings_per_day": _round(
                            baseline_demand
                        ),
                        "baseline_scheduled_departures": _round(
                            scheduled_departures
                        ),
                        "average_places_per_departure": _round(
                            places_per_departure
                        ),
                        "baseline_peak_load_factor_pct": _round(
                            baseline_load_factor
                        ),
                        "demand_change_pct": _round(demand_change),
                        "demand_multiplier": _round(multiplier),
                        "added_departures": added_departures,
                        "projected_departures": _round(
                            projected_departures
                        ),
                        "added_capacity_places": _round(added_capacity),
                        "projected_capacity_places": _round(
                            projected_capacity
                        ),
                        "projected_peak_passenger_crossings_per_day": (
                            _round(projected_demand)
                        ),
                        "projected_peak_load_factor_pct": _round(
                            projected_load_factor
                        ),
                        "load_factor_change_pct_points": _round(
                            projected_load_factor - baseline_load_factor
                        ),
                        "target_load_factor_pct": _round(
                            target_load_factor_pct
                        ),
                        "required_additional_departures": required,
                        "target_met": target_met,
                        "is_minimum_target_scenario": (
                            added_departures == required
                        ),
                        "scenario_status": (
                            "TARGET_MET" if target_met else "ABOVE_TARGET"
                        ),
                        "proposal_only": True,
                        "human_review_required": True,
                        "automatic_supply_change_allowed": False,
                    }
                )

    output = pd.DataFrame(rows)
    output = output[[field.name for field in SCENARIO_SCHEMA]]
    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    period_token = period.replace("-", "_")
    day_token = day_type.lower()
    route_token = _safe_report_token(route_id)
    model_token = model.lower()
    stem = (
        f"capacity_scenarios_{period_token}_{route_token}_"
        f"sentido_{direction_id}_{model_token}_{day_token}"
    )
    output_path = processed_dir / f"{stem}.parquet"
    csv_path = reports_dir / f"{stem}.csv"
    report_path = reports_dir / f"{stem}.json"
    pq.write_table(
        pa.Table.from_pandas(
            output,
            schema=SCENARIO_SCHEMA,
            preserve_index=False,
            safe=True,
        ),
        output_path,
        compression="zstd",
    )
    output.to_csv(csv_path, index=False, encoding="utf-8-sig")

    baseline_peak = peaks.sort_values(
        "estimated_load_factor_pct",
        ascending=False,
        kind="stable",
    ).iloc[0]
    baseline_period = str(baseline_peak.period_code)
    baseline_rows = output.loc[
        output["period_code"].eq(baseline_period)
    ]
    baseline_required = int(
        baseline_rows.loc[
            baseline_rows["demand_change_pct"].eq(0),
            "required_additional_departures",
        ].iloc[0]
    )
    conservative_change = max(changes)
    conservative_required = int(
        baseline_rows.loc[
            baseline_rows["demand_change_pct"].eq(conservative_change),
            "required_additional_departures",
        ].iloc[0]
    )
    result = CapacityScenarioResult(
        profile_path=str(profile_path),
        output_path=str(output_path),
        csv_path=str(csv_path),
        report_path=str(report_path),
        period=period,
        reference_date=reference_date,
        day_type=day_type,
        route_id=route_id,
        direction_id=direction_id,
        profile_model=model,
        target_load_factor_pct=_round(target_load_factor_pct),
        demand_changes_pct=[_round(value) for value in changes],
        maximum_added_departures=maximum_added_departures,
        operating_periods=int(len(peaks)),
        scenario_rows=int(len(output)),
        baseline_peak_period_code=baseline_period,
        baseline_peak_time_range=(
            f"{baseline_peak.start_time}-{baseline_peak.end_time}"
        ),
        baseline_peak_from_stop_id=str(baseline_peak.from_stop_id),
        baseline_peak_to_stop_id=str(baseline_peak.to_stop_id),
        baseline_peak_load_factor_pct=_round(
            baseline_peak.estimated_load_factor_pct
        ),
        baseline_required_additional_departures=baseline_required,
        conservative_required_additional_departures=(
            conservative_required
        ),
        period_recommendations=_recommendations(output),
        assumptions=[
            "La demanda escala uniformemente en todos los tramos.",
            "Cada salida agregada conserva las plazas promedio actuales.",
            "No se modelan flota disponible, regularidad, costos ni tráfico.",
            "Los resultados son escenarios de planificación, no oferta aprobada.",
        ],
        overall_status="PROPOSAL_FOR_OPERATIONAL_REVIEW",
        proposal_only=True,
        human_review_required=True,
        automatic_supply_change_allowed=False,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
