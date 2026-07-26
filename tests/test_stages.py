from __future__ import annotations

import gzip
import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.ingestion.stages import (
    SOURCE_COLUMNS,
    StageValidationError,
    _validate_requested_dates,
    aggregate_stage_files,
)


def _write_stage_file(
    path: Path,
    rows: list[dict[str, object]],
) -> None:
    source_columns = [
        "id_etapa",
        *SOURCE_COLUMNS,
        "campo_no_utilizado",
    ]
    frame = pd.DataFrame(rows).reindex(columns=source_columns)
    with gzip.open(path, "wt", encoding="utf-8", newline="") as output:
        frame.to_csv(output, sep="|", index=False)


def _valid_row(**updates: object) -> dict[str, object]:
    row: dict[str, object] = {
        "id_etapa": "tarjeta-cifrada-1",
        "operador": "5",
        "tipo_dia": "LABORAL",
        "tipo_transporte": "BUS",
        "fExpansionServicioPeriodoTS": "1.25",
        "tiempo_subida": "2026-04-13 07:04:00",
        "media_hora_subida": "07:00:00",
        "servicio_subida": "T576 00R",
        "parada_subida": "T-17-136-OP-50",
        "comuna_subida": "LAS CONDES",
        "periodoSubida": "04 - PUNTA MANANA",
        "contrato": "171",
        "campo_no_utilizado": "ignorar",
    }
    row.update(updates)
    return row


def test_aggregate_stage_files_is_weighted_aggregated_and_private(
    workspace_tmp_path: Path,
) -> None:
    source_path = workspace_tmp_path / "2026-04-13.etapas.csv.gz"
    _write_stage_file(
        source_path,
        [
            _valid_row(),
            _valid_row(
                id_etapa="tarjeta-cifrada-2",
                fExpansionServicioPeriodoTS="0.75",
                tiempo_subida="2026-04-13 07:08:00",
            ),
            _valid_row(
                id_etapa="tarjeta-cifrada-3",
                tipo_transporte="METROTREN",
                operador="1",
                servicio_subida="METROTREN",
                parada_subida="ESTACION CENTRAL",
                fExpansionServicioPeriodoTS="1.0",
            ),
        ],
    )

    result = aggregate_stage_files(
        source_paths=[source_path, source_path],
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        chunk_size=2,
    )

    assert result.period == "2026-04"
    assert result.service_dates == ["2026-04-13"]
    assert result.input_records == 3
    assert result.output_rows == 2
    assert result.total_expanded_boardings == 3.0
    assert result.sensitive_columns_persisted == []

    output = pd.read_parquet(result.output_path)
    assert "id_etapa" not in output.columns
    assert "correlativo_viajes" not in output.columns
    bus = output.loc[output["mode"].eq("BUS")].iloc[0]
    assert bus["observed_stage_records"] == 2
    assert bus["expanded_boardings"] == 2.0
    assert bool(bus["usable_for_route_assignment"]) is True
    assert bus["technical_service_code"] == "T576 00R"
    assert bus["half_hour_index"] == 14

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["mode_records"] == {"BUS": 2, "METROTREN": 1}
    assert report["sensitive_columns_persisted"] == []


def test_aggregate_stage_files_rejects_negative_expansion(
    workspace_tmp_path: Path,
) -> None:
    source_path = workspace_tmp_path / "2026-04-13.etapas.csv.gz"
    _write_stage_file(
        source_path,
        [_valid_row(fExpansionServicioPeriodoTS="-0.1")],
    )

    with pytest.raises(StageValidationError, match="negativos"):
        aggregate_stage_files(
            source_paths=[source_path],
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
        )


def test_aggregate_stage_files_rejects_invalid_half_hour(
    workspace_tmp_path: Path,
) -> None:
    source_path = workspace_tmp_path / "2026-04-13.etapas.csv.gz"
    _write_stage_file(
        source_path,
        [_valid_row(media_hora_subida="07:15:00")],
    )

    with pytest.raises(StageValidationError, match="media hora válida"):
        aggregate_stage_files(
            source_paths=[source_path],
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
        )


def test_validate_requested_dates_rejects_missing_date() -> None:
    with pytest.raises(StageValidationError, match="no contiene"):
        _validate_requested_dates(
            ["2026-04-10"],
            ["2026-04-11", "2026-04-12"],
        )
