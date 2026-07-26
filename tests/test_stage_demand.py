from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.analysis.stage_demand import (
    StageDemandComparisonError,
    compare_stage_to_reference_demand,
)


def _write_sources(
    stage_path: Path,
    demand_path: Path,
) -> None:
    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "service_date": "2026-04-13",
                "day_type": "LABORAL",
                "mode": "BUS",
                "expanded_boardings": 70.0,
            },
            {
                "period": "2026-04",
                "service_date": "2026-04-13",
                "day_type": "LABORAL",
                "mode": "ZP",
                "expanded_boardings": 30.0,
            },
            {
                "period": "2026-04",
                "service_date": "2026-04-13",
                "day_type": "LABORAL",
                "mode": "METRO",
                "expanded_boardings": 200.0,
            },
            {
                "period": "2026-04",
                "service_date": "2026-04-14",
                "day_type": "LABORAL",
                "mode": "BUS",
                "expanded_boardings": 110.0,
            },
            {
                "period": "2026-04",
                "service_date": "2026-04-14",
                "day_type": "LABORAL",
                "mode": "METRO",
                "expanded_boardings": 190.0,
            },
        ]
    ).to_parquet(stage_path, index=False)
    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "day_type": "LABORAL",
                "mode": "BUS",
                "average_boardings": 105.0,
            },
            {
                "period": "2026-04",
                "day_type": "LABORAL",
                "mode": "METRO",
                "average_boardings": 200.0,
            },
        ]
    ).to_parquet(demand_path, index=False)


def test_compare_stage_to_reference_averages_days_and_maps_modes(
    workspace_tmp_path: Path,
) -> None:
    stage_path = workspace_tmp_path / "stage.parquet"
    demand_path = workspace_tmp_path / "demand.parquet"
    _write_sources(stage_path, demand_path)

    result = compare_stage_to_reference_demand(
        stage_path,
        demand_path,
        workspace_tmp_path / "reports",
        tolerance_pct=5.0,
    )

    assert result.stage_dates == ["2026-04-13", "2026-04-14"]
    assert result.total_stage_daily_average == 300.0
    assert result.total_reference_average == 305.0
    assert result.total_difference_pct == pytest.approx(-1.6393)
    assert result.total_within_tolerance is True
    bus = next(row for row in result.by_mode if row["mode"] == "BUS")
    assert bus["stage_daily_average"] == 105.0
    assert bus["reference_average"] == 105.0
    assert bus["within_tolerance"] is True

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["total_within_tolerance"] is True


def test_compare_stage_to_reference_rejects_different_periods(
    workspace_tmp_path: Path,
) -> None:
    stage_path = workspace_tmp_path / "stage.parquet"
    demand_path = workspace_tmp_path / "demand.parquet"
    _write_sources(stage_path, demand_path)
    demand = pd.read_parquet(demand_path)
    demand["period"] = "2026-05"
    demand.to_parquet(demand_path, index=False)

    with pytest.raises(StageDemandComparisonError, match="no coinciden"):
        compare_stage_to_reference_demand(
            stage_path,
            demand_path,
            workspace_tmp_path / "reports",
        )
