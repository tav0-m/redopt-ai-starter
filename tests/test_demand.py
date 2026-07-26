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


def _write_gtfs_stops(path: Path) -> None:
    pd.DataFrame(
        [
            {
                "stop_id": "PB1",
                "stop_name": "Parada coincidente",
                "stop_lat": "-33.45",
                "stop_lon": "-70.66",
            }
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
        ],
    )

    result = ingest_demand_workbook(
        source_path=source_path,
        gtfs_stops_path=gtfs_stops_path,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        chunk_size=2,
    )

    assert result.period == "2026-04"
    assert result.rows == 3
    assert len(result.source_sha256) == 64
    assert result.source_size_bytes == source_path.stat().st_size
    assert result.total_average_boardings == 6.5
    assert result.bus_row_coverage_pct == 50.0
    assert result.bus_demand_coverage_pct == pytest.approx(71.4286)

    output = pd.read_parquet(result.output_path)
    assert list(output["day_type"]) == ["LABORAL", "SABADO", "DOMINGO"]
    assert list(output["mode"]) == ["BUS", "BUS", "METRO"]
    assert list(output["half_hour_index"]) == [12, 13, 14]
    assert list(output["matched_to_gtfs"]) == [True, False, False]

    report = json.loads(Path(result.report_path).read_text(encoding="utf-8"))
    assert report["duplicate_natural_keys"] == 0
    assert report["mode_rows"] == {"BUS": 2, "METRO": 1}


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
