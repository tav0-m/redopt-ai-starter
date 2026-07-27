from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pandas as pd
import pytest
from openpyxl import Workbook

from redopt.processing.service_crosswalk import (
    ServiceCrosswalkError,
    build_stage_service_crosswalk,
)


def _write_operations_workbook(path: Path) -> None:
    workbook = Workbook()
    dictionary = workbook.active
    dictionary.title = "diccio"
    active_headers = [
        "ROUTE_NAME",
        "CODU",
        "COD-TS",
        "UN",
        "CODU",
        "Fecha ingreso",
    ]
    deleted_headers = [
        "ROUTE_NAME",
        "CODU",
        "COD-TS",
        "UN",
        "CODU",
        "Fecha ingreso",
        "Fecha eliminacion",
    ]
    for column, value in enumerate(active_headers, start=5):
        dictionary.cell(row=2, column=column, value=value)
    for column, value in enumerate(deleted_headers, start=12):
        dictionary.cell(row=2, column=column, value=value)
    active_row = ["506eR", "506e", "506e", "5", "506e", None]
    for column, value in enumerate(active_row, start=5):
        dictionary.cell(row=3, column=column, value=value)

    for sheet_name in (
        "Frec(21Mar al 31Dic)",
        "Frec(18Abr al 31Dic)",
    ):
        sheet = workbook.create_sheet(sheet_name)
        headers = [
            "Unidad de Negocio",
            "Codigo TS",
            "Codigo Usuario",
            "Sentido",
            "Tipo",
        ]
        for column, value in enumerate(headers, start=1):
            sheet.cell(row=5, column=column, value=value)
        sheet.append(["12", "1217", "D17", "Ida", ""])
        sheet.append(["12", "1217", "D17", "Ret", ""])
    workbook.save(path)


def _write_stage_parquet(path: Path, service_date: str) -> None:
    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "service_date": service_date,
                "mode": "BUS",
                "technical_service_code": "T1217 C0 00I",
                "observed_stage_records": 100,
                "expanded_boardings": 110.0,
            },
            {
                "period": "2026-04",
                "service_date": service_date,
                "mode": "BUS",
                "technical_service_code": "T506 E1 00R",
                "observed_stage_records": 50,
                "expanded_boardings": 60.0,
            },
            {
                "period": "2026-04",
                "service_date": service_date,
                "mode": "ZP",
                "technical_service_code": "FORMATO_INVALIDO",
                "observed_stage_records": 2,
                "expanded_boardings": 0.0,
            },
            {
                "period": "2026-04",
                "service_date": service_date,
                "mode": "METRO",
                "technical_service_code": "L1",
                "observed_stage_records": 1_000,
                "expanded_boardings": 1_000.0,
            },
        ]
    ).to_parquet(path, index=False)


def _write_route_catalog(path: Path) -> None:
    pd.DataFrame(
        [
            {"route_id": "D17", "direction_id": 0},
            {"route_id": "D17", "direction_id": 1},
            {"route_id": "506e", "direction_id": 0},
            {"route_id": "506e", "direction_id": 1},
        ]
    ).to_csv(path, index=False)


def test_build_stage_service_crosswalk_uses_temporal_hierarchy(
    workspace_tmp_path: Path,
) -> None:
    operations_path = workspace_tmp_path / "operations.xlsx"
    stage_path = workspace_tmp_path / "stages.parquet"
    catalog_path = workspace_tmp_path / "route_catalog.csv"
    _write_operations_workbook(operations_path)
    _write_stage_parquet(stage_path, "2026-04-13")
    _write_route_catalog(catalog_path)

    result = build_stage_service_crosswalk(
        stage_path=stage_path,
        operations_path=operations_path,
        route_catalog_path=catalog_path,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        reference_date=date(2026, 4, 13),
    )

    assert result.snapshot_sheet == "Frec(21Mar al 31Dic)"
    assert result.snapshot_valid_from == "2026-03-21"
    assert result.snapshot_valid_to == "2026-04-17"
    assert result.bus_zp_records == 152
    assert result.matched_records == 150
    assert result.operations_demand_coverage_pct == 100.0
    assert result.gtfs_demand_coverage_pct == 100.0
    assert result.matched_unique_service_codes == 2
    assert result.unmatched_unique_service_codes == 1

    crosswalk = pd.read_parquet(result.output_path)
    d17 = crosswalk.loc[
        crosswalk["technical_service_code"].eq("T1217 C0 00I")
    ].iloc[0]
    assert d17["route_id"] == "D17"
    assert d17["direction_id"] == 0
    assert d17["mapping_method"] == "PARAMETERS_BASE_FALLBACK"
    route_506e = crosswalk.loc[
        crosswalk["technical_service_code"].eq("T506 E1 00R")
    ].iloc[0]
    assert route_506e["route_id"] == "506e"
    assert route_506e["direction_id"] == 1
    assert route_506e["mapping_method"] == "DICTIONARY_EXTENDED"

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["unmatched_services"][0][
        "technical_service_code"
    ] == "FORMATO_INVALIDO"


def test_build_stage_service_crosswalk_rejects_dates_outside_snapshot(
    workspace_tmp_path: Path,
) -> None:
    operations_path = workspace_tmp_path / "operations.xlsx"
    stage_path = workspace_tmp_path / "stages.parquet"
    catalog_path = workspace_tmp_path / "route_catalog.csv"
    _write_operations_workbook(operations_path)
    _write_stage_parquet(stage_path, "2026-04-18")
    _write_route_catalog(catalog_path)

    with pytest.raises(ServiceCrosswalkError, match="no cubre"):
        build_stage_service_crosswalk(
            stage_path=stage_path,
            operations_path=operations_path,
            route_catalog_path=catalog_path,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
            reference_date=date(2026, 4, 13),
        )
