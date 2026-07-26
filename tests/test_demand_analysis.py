from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.analysis.demand import (
    DemandSummaryError,
    build_demand_summary,
)


def _write_demand_parquet(path: Path) -> None:
    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "day_type": "LABORAL",
                "mode": "BUS",
                "stop_internal_id": "INT-1",
                "stop_id": "PB1",
                "commune": "SANTIAGO",
                "time_slot": "07:00:00",
                "half_hour_index": 14,
                "average_boardings": 100.0,
                "matched_to_gtfs": True,
            },
            {
                "period": "2026-04",
                "day_type": "LABORAL",
                "mode": "BUS",
                "stop_internal_id": "INT-1",
                "stop_id": "PB1",
                "commune": "SANTIAGO",
                "time_slot": "07:30:00",
                "half_hour_index": 15,
                "average_boardings": 50.0,
                "matched_to_gtfs": True,
            },
            {
                "period": "2026-04",
                "day_type": "LABORAL",
                "mode": "BUS",
                "stop_internal_id": "INT-X",
                "stop_id": "PX",
                "commune": "SANTIAGO",
                "time_slot": "07:30:00",
                "half_hour_index": 15,
                "average_boardings": 10.0,
                "matched_to_gtfs": False,
            },
            {
                "period": "2026-04",
                "day_type": "LABORAL",
                "mode": "METRO",
                "stop_internal_id": "M1",
                "stop_id": "Baquedano",
                "commune": "PROVIDENCIA",
                "time_slot": "07:30:00",
                "half_hour_index": 15,
                "average_boardings": 200.0,
                "matched_to_gtfs": False,
            },
            {
                "period": "2026-04",
                "day_type": "SABADO",
                "mode": "BUS",
                "stop_internal_id": "INT-1",
                "stop_id": "PB1",
                "commune": "SANTIAGO",
                "time_slot": "12:00:00",
                "half_hour_index": 24,
                "average_boardings": 500.0,
                "matched_to_gtfs": True,
            },
        ]
    ).to_parquet(path, index=False)


def test_build_demand_summary_filters_day_and_calculates_kpis(
    workspace_tmp_path: Path,
) -> None:
    source_path = workspace_tmp_path / "demand.parquet"
    _write_demand_parquet(source_path)

    summary = build_demand_summary(
        source_path,
        workspace_tmp_path / "reports",
        day_type="laboral",
        top_n=2,
    )

    assert summary.period == "2026-04"
    assert summary.day_type == "LABORAL"
    assert summary.total_average_boardings == 360.0
    assert summary.peak_time_slot == "07:30:00"
    assert summary.peak_average_boardings == 260.0
    assert summary.bus_row_coverage_pct == pytest.approx(66.6667)
    assert summary.bus_demand_coverage_pct == 93.75
    assert summary.unmatched_bus_rows == 1
    assert summary.unmatched_bus_average_boardings == 10.0
    assert summary.by_mode[0]["mode"] == "METRO"
    assert summary.top_communes[0]["commune"] == "PROVIDENCIA"
    assert summary.top_bus_stops[0]["stop_id"] == "PB1"
    assert summary.unmatched_bus_stops[0]["stop_id"] == "PX"

    report = json.loads(
        Path(summary.report_path).read_text(encoding="utf-8")
    )
    assert report["day_type"] == "LABORAL"
    assert report["peak_time_slot"] == "07:30:00"


def test_build_demand_summary_lists_available_day_types(
    workspace_tmp_path: Path,
) -> None:
    source_path = workspace_tmp_path / "demand.parquet"
    _write_demand_parquet(source_path)

    with pytest.raises(DemandSummaryError, match="Disponibles"):
        build_demand_summary(
            source_path,
            workspace_tmp_path / "reports",
            day_type="FESTIVO",
        )
