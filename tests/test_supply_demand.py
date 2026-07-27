from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from redopt.analysis.supply_demand import build_supply_demand_summary


def _write_inputs(path: Path) -> tuple[Path, Path, Path, Path]:
    stage_path = path / "stages.parquet"
    crosswalk_path = path / "crosswalk.parquet"
    supply_path = path / "supply.parquet"
    catalog_path = path / "route_catalog.csv"

    pd.DataFrame(
        [
            {
                "service_date": "2026-04-13",
                "day_type": "LABORAL",
                "technical_service_code": "T100 C0 00I",
                "stop_id": "P1",
                "commune": "CENTRO",
                "time_slot": "07:00:00",
                "half_hour_index": 14,
                "observed_stage_records": 100,
                "expanded_boardings": 120.0,
            },
            {
                "service_date": "2026-04-14",
                "day_type": "LABORAL",
                "technical_service_code": "T100 C0 00I",
                "stop_id": "P1",
                "commune": "CENTRO",
                "time_slot": "07:00:00",
                "half_hour_index": 14,
                "observed_stage_records": 70,
                "expanded_boardings": 80.0,
            },
        ]
    ).to_parquet(stage_path, index=False)
    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "technical_service_code": "T100 C0 00I",
                "route_id": "100",
                "direction_id": 0,
                "matched_to_operations": True,
            }
        ]
    ).to_parquet(crosswalk_path, index=False)
    pd.DataFrame(
        [
            {
                "reference_date": "2026-04-13",
                "route_id": "100",
                "direction_id": 0,
                "day_type": "LABORAL",
                "period_code": "DIA",
                "period_order": 0,
                "start_time": "00:00",
                "end_time": "23:59",
                "start_minute": 0,
                "end_minute_exclusive": 1440,
                "ts_code": "100",
                "scheduled_frequency_buses_per_hour": 10 / 24,
                "scheduled_capacity_places_per_hour": 1000 / 24,
                "scheduled_departures": 10.0,
                "capacity_places_per_period": 1000.0,
                "scheduled_vehicle_km": 100.0,
            }
        ]
    ).to_parquet(supply_path, index=False)
    pd.DataFrame(
        [
            {
                "route_id": "100",
                "direction_id": 0,
                "primary_destination": "Terminal Norte",
            }
        ]
    ).to_csv(catalog_path, index=False)
    return stage_path, crosswalk_path, supply_path, catalog_path


def test_build_supply_demand_summary_uses_daily_average(
    workspace_tmp_path: Path,
) -> None:
    stage, crosswalk, supply, catalog = _write_inputs(
        workspace_tmp_path
    )

    result = build_supply_demand_summary(
        stage_path=stage,
        crosswalk_path=crosswalk,
        supply_path=supply,
        route_catalog_path=catalog,
        reports_dir=workspace_tmp_path / "reports",
        route_query="100",
        day_type="laboral",
    )

    assert result.route_id == "100"
    assert result.service_dates == ["2026-04-13", "2026-04-14"]
    assert result.average_boardings == 100.0
    assert result.scheduled_departures == 10.0
    assert result.scheduled_capacity_places == 1000.0
    assert result.boardings_per_departure == 10.0
    assert result.boarding_capacity_intensity_pct == 10.0
    assert result.boardings_per_vehicle_km == 1.0
    assert result.demand_without_scheduled_departures == 0.0
    assert result.directions[0]["destination"] == "Terminal Norte"

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["directions"][0]["periods"][0][
        "average_boardings"
    ] == 100.0
