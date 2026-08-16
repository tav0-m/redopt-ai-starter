from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.analysis.operational_feasibility import (
    OperationalFeasibilityError,
    evaluate_operational_feasibility,
)


def _write_inputs(root: Path) -> tuple[Path, Path, Path, Path]:
    scenario_path = root / "capacity.parquet"
    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "day_type": "LABORAL",
                "route_id": "C02",
                "direction_id": 0,
                "profile_model": "CIRCULAR",
                "period_code": "PMA",
                "period_order": 3,
                "start_time": "06:30",
                "end_time": "07:59",
                "baseline_scheduled_departures": 12.0,
                "demand_change_pct": 0.0,
                "added_departures": 4,
                "projected_departures": 16.0,
                "required_additional_departures": 3,
                "uncertainty_adjusted_required_additional_departures": 4,
                "target_met": True,
                "uncertainty_target_met": True,
                "sampling_uncertainty_method": "STUDENT_T_MEAN_CI_95",
                "empirical_calibration_available": False,
                "calibration_status": "NOT_EMPIRICALLY_CALIBRATED",
                "proposal_only": True,
                "human_review_required": True,
                "automatic_supply_change_allowed": False,
            }
        ]
    ).to_parquet(scenario_path, index=False)

    supply_path = root / "supply.parquet"
    pd.DataFrame(
        [
            {
                "reference_date": "2026-04-13",
                "route_id": "C02",
                "direction_id": 0,
                "day_type": "LABORAL",
                "period_code": "PMA",
                "period_order": 3,
                "start_time": "06:30",
                "end_time": "07:59",
                "duration_hours": 1.5,
                "scheduled_departures": 12.0,
                "scheduled_vehicle_km": 216.0,
            }
        ]
    ).to_parquet(supply_path, index=False)

    trip_path = root / "trip_sequence.parquet"
    pd.DataFrame(
        [
            {
                "trip_id": "C02-I-L-B03",
                "arrival_seconds": 0.0,
                "departure_seconds": 0.0,
                "route_id": "C02",
                "service_id": "L",
                "direction_id": 0,
            },
            {
                "trip_id": "C02-I-L-B03",
                "arrival_seconds": 4800.0,
                "departure_seconds": 4800.0,
                "route_id": "C02",
                "service_id": "L",
                "direction_id": 0,
            },
        ]
    ).to_parquet(trip_path, index=False)

    circularity_path = root / "route_circularity.csv"
    circularity_path.write_text(
        (
            "route_id,direction_id,circularity_status\n"
            "C02,0,CONFIRMED_CIRCULAR\n"
        ),
        encoding="utf-8",
    )
    return scenario_path, supply_path, trip_path, circularity_path


def test_operational_feasibility_estimates_fleet_and_headway(
    workspace_tmp_path: Path,
) -> None:
    scenario, supply, trips, circularity = _write_inputs(
        workspace_tmp_path
    )
    result = evaluate_operational_feasibility(
        capacity_scenarios_path=scenario,
        operational_supply_path=supply,
        trip_sequence_path=trips,
        route_circularity_path=circularity,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        gtfs_reference="2026-03-21",
        demand_change_pct=0.0,
        recovery_minutes=10.0,
        reserve_pct=15.0,
    )

    assert result.affected_periods == 1
    assert result.total_required_additional_departures == 4
    assert result.total_mean_required_additional_departures == 3
    assert result.departure_requirement_basis == "CI95_UPPER_BOUND"
    assert result.maximum_estimated_additional_buses == 5
    assert result.total_added_vehicle_hours_per_service_day == 6.0
    assert result.total_added_vehicle_km_per_service_day == 72.0
    assert result.overall_status == "REQUIRES_FLEET_AND_COST_INPUTS"
    assert result.missing_operational_inputs == [
        "available_spare_buses",
        "cost_per_bus_hour",
        "cost_per_vehicle_km",
    ]

    output = pd.read_parquet(result.output_path)
    row = output.iloc[0]
    assert row["runtime_minutes"] == 80.0
    assert row["cycle_time_minutes"] == 90.0
    assert row["baseline_headway_minutes"] == 7.5
    assert row["projected_headway_minutes"] == 5.625
    assert row["mean_required_additional_departures"] == 3
    assert row["departure_requirement_basis"] == "CI95_UPPER_BOUND"
    assert row["estimated_additional_buses_no_reserve"] == 4
    assert row["estimated_additional_buses_with_reserve"] == 5
    assert row["fleet_status"] == "REQUIRES_FLEET_DATA"
    assert pd.isna(row["estimated_incremental_cost_per_service_day"])

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["proposal_only"]
    assert report["human_review_required"]
    assert not report["automatic_supply_change_allowed"]
    assert report["schedule_status"] == "REQUIRES_TIMETABLE_SIMULATION"


def test_operational_feasibility_uses_declared_costs_and_fleet(
    workspace_tmp_path: Path,
) -> None:
    scenario, supply, trips, circularity = _write_inputs(
        workspace_tmp_path
    )
    result = evaluate_operational_feasibility(
        capacity_scenarios_path=scenario,
        operational_supply_path=supply,
        trip_sequence_path=trips,
        route_circularity_path=circularity,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        gtfs_reference="2026-03-21",
        available_spare_buses=5,
        cost_per_bus_hour=50_000.0,
        cost_per_vehicle_km=100.0,
        currency="CLP",
    )

    assert result.declared_fleet_gap_buses == 0
    assert result.fleet_status == "WITHIN_DECLARED_SPARE_FLEET"
    assert result.cost_status == "PARAMETRIC_ESTIMATE"
    assert result.estimated_incremental_cost_per_service_day == 307_200.0
    assert result.overall_status == (
        "CONDITIONALLY_FEASIBLE_PENDING_TIMETABLE_VALIDATION"
    )


def test_operational_feasibility_requires_both_unit_costs(
    workspace_tmp_path: Path,
) -> None:
    scenario, supply, trips, circularity = _write_inputs(
        workspace_tmp_path
    )
    with pytest.raises(
        OperationalFeasibilityError,
        match="informar conjuntamente",
    ):
        evaluate_operational_feasibility(
            capacity_scenarios_path=scenario,
            operational_supply_path=supply,
            trip_sequence_path=trips,
            route_circularity_path=circularity,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
            gtfs_reference="2026-03-21",
            cost_per_bus_hour=50_000.0,
        )
