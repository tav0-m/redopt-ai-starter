from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.analysis.route_demand import (
    RouteDemandError,
    build_route_demand_summary,
)


def _write_sources(
    stage_path: Path,
    crosswalk_path: Path,
    catalog_path: Path,
) -> None:
    pd.DataFrame(
        [
            {
                "service_date": "2026-04-13",
                "day_type": "LABORAL",
                "technical_service_code": "T100 00I",
                "stop_id": "P1",
                "commune": "SANTIAGO",
                "time_slot": "07:00:00",
                "half_hour_index": 14,
                "observed_stage_records": 10,
                "expanded_boardings": 100.0,
            },
            {
                "service_date": "2026-04-14",
                "day_type": "LABORAL",
                "technical_service_code": "T100 00I",
                "stop_id": "P1",
                "commune": "SANTIAGO",
                "time_slot": "07:00:00",
                "half_hour_index": 14,
                "observed_stage_records": 12,
                "expanded_boardings": 120.0,
            },
            {
                "service_date": "2026-04-13",
                "day_type": "LABORAL",
                "technical_service_code": "T100 00R",
                "stop_id": "P2",
                "commune": "PROVIDENCIA",
                "time_slot": "18:00:00",
                "half_hour_index": 36,
                "observed_stage_records": 8,
                "expanded_boardings": 80.0,
            },
            {
                "service_date": "2026-04-14",
                "day_type": "LABORAL",
                "technical_service_code": "T100 00R",
                "stop_id": "P2",
                "commune": "PROVIDENCIA",
                "time_slot": "18:00:00",
                "half_hour_index": 36,
                "observed_stage_records": 9,
                "expanded_boardings": 90.0,
            },
            {
                "service_date": "2026-04-13",
                "day_type": "LABORAL",
                "technical_service_code": "T200 00I",
                "stop_id": "P3",
                "commune": "MAIPU",
                "time_slot": "08:00:00",
                "half_hour_index": 16,
                "observed_stage_records": 50,
                "expanded_boardings": 500.0,
            },
        ]
    ).to_parquet(stage_path, index=False)
    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "technical_service_code": "T100 00I",
                "route_id": "100",
                "direction_id": 0,
                "matched_to_operations": True,
            },
            {
                "period": "2026-04",
                "technical_service_code": "T100 00R",
                "route_id": "100",
                "direction_id": 1,
                "matched_to_operations": True,
            },
            {
                "period": "2026-04",
                "technical_service_code": "T200 00I",
                "route_id": "200",
                "direction_id": 0,
                "matched_to_operations": True,
            },
        ]
    ).to_parquet(crosswalk_path, index=False)
    pd.DataFrame(
        [
            {
                "route_id": "100",
                "direction_id": 0,
                "primary_destination": "Destino ida",
            },
            {
                "route_id": "100",
                "direction_id": 1,
                "primary_destination": "Destino retorno",
            },
        ]
    ).to_csv(catalog_path, index=False)


def test_build_route_demand_summary_calculates_directions_and_peaks(
    workspace_tmp_path: Path,
) -> None:
    stage_path = workspace_tmp_path / "stage.parquet"
    crosswalk_path = workspace_tmp_path / "crosswalk.parquet"
    catalog_path = workspace_tmp_path / "catalog.csv"
    _write_sources(stage_path, crosswalk_path, catalog_path)

    result = build_route_demand_summary(
        stage_path,
        crosswalk_path,
        catalog_path,
        workspace_tmp_path / "reports",
        route_query="100",
        day_type="laboral",
        top_n=2,
    )

    assert result.route_id == "100"
    assert result.service_dates == ["2026-04-13", "2026-04-14"]
    assert result.average_boardings == 195.0
    assert len(result.directions) == 2
    direction_zero = result.directions[0]
    assert direction_zero["destination"] == "Destino ida"
    assert direction_zero["average_boardings"] == 110.0
    assert direction_zero["peak_time_slot"] == "07:00:00"
    assert direction_zero["top_stops"][0]["stop_id"] == "P1"

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["average_boardings"] == 195.0


def test_build_route_demand_summary_rejects_unknown_route(
    workspace_tmp_path: Path,
) -> None:
    stage_path = workspace_tmp_path / "stage.parquet"
    crosswalk_path = workspace_tmp_path / "crosswalk.parquet"
    catalog_path = workspace_tmp_path / "catalog.csv"
    _write_sources(stage_path, crosswalk_path, catalog_path)

    with pytest.raises(RouteDemandError, match="No se encontró"):
        build_route_demand_summary(
            stage_path,
            crosswalk_path,
            catalog_path,
            workspace_tmp_path / "reports",
            route_query="999",
        )
