from __future__ import annotations

import json
from datetime import time
from pathlib import Path

import pandas as pd
import pytest
from openpyxl import Workbook

from redopt.ingestion.demand import (
    SOURCE_COLUMNS,
    DemandValidationError,
    ingest_demand_workbook,
)


def _write_gtfs_stops(
    path: Path,
    stop_ids: tuple[str, ...] = ("PB1",),
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        [
            {
                "stop_id": stop_id,
                "stop_name": f"Parada {stop_id}",
                "stop_lat": "-33.45",
                "stop_lon": "-70.66",
            }
            for stop_id in stop_ids
        ]
    ).to_csv(path, index=False)


def _write_demand_workbook(
    path: Path,
    data_rows: list[list[object]],
    headers: list[str] | None = None,
) -> None:
    workbook = Workbook()
    worksheet = workbook.active
    worksheet.title = "SUBIDAS_2026_04"
    worksheet.append(headers or SOURCE_COLUMNS)
    for row in data_rows:
        worksheet.append(row)
    workbook.save(path)


def test_ingest_demand_workbook_validates_matches_and_writes_parquet(
    workspace_tmp_path: Path,
) -> None:
    source_path = workspace_tmp_path / "demand.xlsx"
    gtfs_stops_path = workspace_tmp_path / "stops.txt"
    historical_stops_path = (
        workspace_tmp_path / "2025-12-06" / "stops.txt"
    )
    _write_gtfs_stops(gtfs_stops_path)
    _write_gtfs_stops(historical_stops_path, ("PX",))
    _write_demand_workbook(
        source_path,
        [
            [
                "LABORAL",
                "BUS",
                "INT-1",
                "PB1",
                "SANTIAGO",
                time(6, 0),
                2.5,
            ],
            [
                "SÁBADO",
                "BUS",
                "INT-2",
                "PX",
                "SANTIAGO",
                "06:30:00",
                1,
            ],
            [
                "DOMINGO",
                "Metro",
                "M1",
                "Baquedano",
                "PROVIDENCIA",
                time(7, 0),
                3,
            ],
            [
                "LABORAL",
                "BUS",
                "SIN_PARADERO",
                "SIN_SIMIT",
                "SIN_COMUNA",
                time(7, 30),
                0.5,
            ],
        ],
    )

    result = ingest_demand_workbook(
        source_path=source_path,
        gtfs_stops_path=gtfs_stops_path,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        historical_gtfs_stops_paths=[historical_stops_path],
        chunk_size=2,
    )

    assert result.period == "2026-04"
    assert result.rows == 4
    assert len(result.source_sha256) == 64
    assert result.source_size_bytes == source_path.stat().st_size
    assert result.total_average_boardings == 7.0
    assert result.bus_row_coverage_pct == pytest.approx(66.6667)
    assert result.bus_demand_coverage_pct == 87.5
    assert result.bus_current_row_coverage_pct == pytest.approx(33.3333)
    assert result.bus_current_demand_coverage_pct == 62.5
    assert result.bus_historical_rows == 1
    assert result.bus_unassigned_rows == 1
    assert result.bus_unmatched_rows == 0
    assert result.historical_gtfs_references == ["2025-12-06"]

    output = pd.read_parquet(result.output_path)
    assert list(output["day_type"]) == [
        "LABORAL",
        "SABADO",
        "DOMINGO",
        "LABORAL",
    ]
    assert list(output["mode"]) == ["BUS", "BUS", "METRO", "BUS"]
    assert list(output["half_hour_index"]) == [12, 13, 14, 15]
    assert list(output["matched_to_gtfs"]) == [
        True,
        True,
        False,
        False,
    ]
    assert list(output["matched_to_current_gtfs"]) == [
        True,
        False,
        False,
        False,
    ]
    assert list(output["gtfs_match_status"]) == [
        "CURRENT",
        "HISTORICAL",
        "NOT_APPLICABLE",
        "UNASSIGNED",
    ]
    assert list(output["gtfs_reference"])[:2] == [
        "CURRENT",
        "2025-12-06",
    ]

    report = json.loads(Path(result.report_path).read_text(encoding="utf-8"))
    assert report["duplicate_natural_keys"] == 0
    assert report["mode_rows"] == {"BUS": 3, "METRO": 1}
    assert report["bus_match_status_rows"] == {
        "CURRENT": 1,
        "HISTORICAL": 1,
        "UNASSIGNED": 1,
    }


def test_ingest_demand_rejects_unexpected_columns(
    workspace_tmp_path: Path,
) -> None:
    source_path = workspace_tmp_path / "invalid-columns.xlsx"
    gtfs_stops_path = workspace_tmp_path / "stops.txt"
    _write_gtfs_stops(gtfs_stops_path)
    _write_demand_workbook(
        source_path,
        [],
        headers=[*SOURCE_COLUMNS[:-1], "Subidas"],
    )

    with pytest.raises(DemandValidationError, match="Columnas inesperadas"):
        ingest_demand_workbook(
            source_path=source_path,
            gtfs_stops_path=gtfs_stops_path,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
        )


def test_ingest_demand_rejects_negative_boardings(
    workspace_tmp_path: Path,
) -> None:
    source_path = workspace_tmp_path / "negative.xlsx"
    gtfs_stops_path = workspace_tmp_path / "stops.txt"
    _write_gtfs_stops(gtfs_stops_path)
    _write_demand_workbook(
        source_path,
        [
            [
                "LABORAL",
                "BUS",
                "INT-1",
                "PB1",
                "SANTIAGO",
                time(6, 0),
                -1,
            ]
        ],
    )

    with pytest.raises(DemandValidationError, match="negativo"):
        ingest_demand_workbook(
            source_path=source_path,
            gtfs_stops_path=gtfs_stops_path,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
        )
