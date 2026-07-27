from __future__ import annotations

import json
from datetime import date, time
from pathlib import Path

import pandas as pd
import pytest
from openpyxl import Workbook

from redopt.processing.operations_supply import (
    OperationalSupplyError,
    build_operational_supply,
)


def _add_metric_sheet(
    workbook: Workbook,
    name: str,
    values: list[float],
) -> None:
    sheet = workbook.create_sheet(name)
    sheet.cell(row=2, column=6, value="Laboral")
    periods = [
        ("PRE", time(0, 0), time(6, 29)),
        ("PMA", time(6, 30), time(7, 59)),
        ("POST", time(8, 0), time(23, 59)),
    ]
    for column, (period, start, end) in enumerate(periods, start=6):
        sheet.cell(row=3, column=column, value=period)
        sheet.cell(row=4, column=column, value=start)
        sheet.cell(row=5, column=column, value=end)
    headers = [
        "Unidad de Negocio",
        "Código TS",
        "Código Usuario",
        "Sentido",
        "Tipo",
    ]
    for column, value in enumerate(headers, start=1):
        sheet.cell(row=5, column=column, value=value)
    rows = [
        ["1", "100", "100", "Ida", ""],
        ["1", "100", "100", "Ret", ""],
    ]
    for row_index, (keys, metric) in enumerate(
        zip(rows, values, strict=True),
        start=6,
    ):
        for column, value in enumerate(keys, start=1):
            sheet.cell(row=row_index, column=column, value=value)
        sheet.cell(row=row_index, column=6, value=0.0)
        sheet.cell(row=row_index, column=7, value=metric)
        sheet.cell(row=row_index, column=8, value=0.0)


def _write_workbook(
    path: Path,
    *,
    negative_distance: bool = False,
) -> None:
    workbook = Workbook()
    workbook.remove(workbook.active)
    _add_metric_sheet(
        workbook,
        "Frec(21Mar al 31Dic)",
        [4.0, 2.0],
    )
    _add_metric_sheet(
        workbook,
        "Cap(21Mar al 31Dic)",
        [400.0, 180.0],
    )
    _add_metric_sheet(
        workbook,
        "Sal(21Mar al 31Dic)",
        [6.0, 3.0],
    )
    _add_metric_sheet(
        workbook,
        "Dist(21Mar al 31Dic)",
        [10.0, -8.0 if negative_distance else 8.0],
    )
    _add_metric_sheet(
        workbook,
        "Frec(18Abr al 31Dic)",
        [5.0, 5.0],
    )
    workbook.save(path)


def _write_route_catalog(path: Path) -> None:
    pd.DataFrame(
        [
            {"route_id": "100", "direction_id": 0},
            {"route_id": "100", "direction_id": 1},
        ]
    ).to_csv(path, index=False)


def test_build_operational_supply_derives_auditable_metrics(
    workspace_tmp_path: Path,
) -> None:
    operations_path = workspace_tmp_path / "operations.xlsx"
    catalog_path = workspace_tmp_path / "route_catalog.csv"
    _write_workbook(operations_path)
    _write_route_catalog(catalog_path)

    result = build_operational_supply(
        operations_path=operations_path,
        route_catalog_path=catalog_path,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        reference_date=date(2026, 4, 13),
    )

    assert result.snapshot_sheet == "Frec(21Mar al 31Dic)"
    assert result.snapshot_valid_to == "2026-04-17"
    assert result.output_rows == 6
    assert result.active_rows == 2
    assert result.by_day_type == [
        {
            "day_type": "LABORAL",
            "scheduled_departures": 9.0,
            "scheduled_capacity_places": 870.0,
            "scheduled_vehicle_km": 84.0,
        }
    ]
    assert result.departure_balance_mismatches == 0
    assert result.active_gtfs_direction_coverage_pct == 100.0

    supply = pd.read_parquet(result.output_path)
    ida = supply.loc[
        supply["direction_id"].eq(0)
        & supply["period_code"].eq("PMA")
    ].iloc[0]
    assert ida["duration_hours"] == 1.5
    assert ida["capacity_places_per_period"] == 600.0
    assert ida["estimated_bus_capacity_places"] == 100.0
    assert ida["scheduled_vehicle_km"] == 60.0
    assert ida["start_minute"] == 390
    assert ida["end_minute_exclusive"] == 480

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["source_sha256"]


def test_build_operational_supply_rejects_negative_metrics(
    workspace_tmp_path: Path,
) -> None:
    operations_path = workspace_tmp_path / "operations.xlsx"
    catalog_path = workspace_tmp_path / "route_catalog.csv"
    _write_workbook(operations_path, negative_distance=True)
    _write_route_catalog(catalog_path)

    with pytest.raises(OperationalSupplyError, match="negativos"):
        build_operational_supply(
            operations_path=operations_path,
            route_catalog_path=catalog_path,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
            reference_date=date(2026, 4, 13),
        )
