from __future__ import annotations

import gzip
import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.ingestion.stage_od import (
    OD_SOURCE_COLUMNS,
    StageOdValidationError,
    aggregate_stage_od_files,
)


def _valid_row(**updates: object) -> dict[str, object]:
    row: dict[str, object] = {
        "id_etapa": "identificador-no-leido",
        "tipo_dia": "LABORAL",
        "tipo_transporte": "BUS",
        "fExpansionServicioPeriodoTS": "1.25",
        "tiene_bajada": "1",
        "tiempo_subida": "2026-04-13 07:04:00",
        "tiempo_bajada": "2026-04-13 07:34:00",
        "media_hora_subida": "07:00:00",
        "media_hora_bajada": "07:30:00",
        "servicio_subida": "T100 00I",
        "servicio_bajada": "T100 00I",
        "parada_subida": "P1",
        "parada_bajada": "P3",
    }
    row.update(updates)
    return row


def _write_source(
    path: Path,
    rows: list[dict[str, object]],
) -> None:
    columns = ["id_etapa", *OD_SOURCE_COLUMNS]
    frame = pd.DataFrame(rows).reindex(columns=columns)
    with gzip.open(path, "wt", encoding="utf-8", newline="") as output:
        frame.to_csv(output, sep="|", index=False)


def test_aggregate_stage_od_files_is_strict_weighted_and_private(
    workspace_tmp_path: Path,
) -> None:
    source_path = workspace_tmp_path / "2026-04-13.etapas.csv.gz"
    _write_source(
        source_path,
        [
            _valid_row(),
            _valid_row(
                id_etapa="otro-identificador",
                fExpansionServicioPeriodoTS="0.75",
                tiempo_subida="2026-04-13 07:08:00",
            ),
            _valid_row(
                id_etapa="cambio-servicio",
                servicio_bajada="T200 00I",
                fExpansionServicioPeriodoTS="2.0",
            ),
            _valid_row(
                id_etapa="sin-bajada",
                tiene_bajada="0",
                tiempo_bajada="-",
                media_hora_bajada="-",
                servicio_bajada="-",
                parada_bajada="-",
                fExpansionServicioPeriodoTS="1.0",
            ),
        ],
    )

    result = aggregate_stage_od_files(
        source_paths=[source_path, source_path],
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        chunk_size=2,
    )

    assert result.input_records == 4
    assert result.bus_zp_expanded_boardings == 5.0
    assert result.complete_alighting_expanded_boardings == 4.0
    assert result.same_service_expanded_boardings == 2.0
    assert result.strict_usable_expanded_passenger_trips == 2.0
    assert result.complete_alighting_demand_coverage_pct == 80.0
    assert result.strict_demand_coverage_pct == 40.0
    assert result.different_service_records == 1
    assert result.incomplete_flagged_alighting_records == 0
    assert result.output_rows == 1
    assert result.sensitive_columns_persisted == []

    output = pd.read_parquet(result.output_path)
    assert "id_etapa" not in output.columns
    assert output.iloc[0]["observed_stage_records"] == 2
    assert output.iloc[0]["expanded_passenger_trips"] == 2.0
    assert output.iloc[0]["boarding_half_hour_index"] == 14
    assert output.iloc[0]["boarding_stop_id"] == "P1"
    assert output.iloc[0]["alighting_stop_id"] == "P3"

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["sensitive_columns_persisted"] == []


def test_aggregate_stage_od_files_rejects_negative_travel_time(
    workspace_tmp_path: Path,
) -> None:
    source_path = workspace_tmp_path / "2026-04-13.etapas.csv.gz"
    _write_source(
        source_path,
        [
            _valid_row(
                tiempo_bajada="2026-04-13 06:59:00",
            )
        ],
    )

    with pytest.raises(StageOdValidationError, match="anteriores"):
        aggregate_stage_od_files(
            source_paths=[source_path],
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
        )


def test_aggregate_stage_od_files_audits_incomplete_flagged_alighting(
    workspace_tmp_path: Path,
) -> None:
    source_path = workspace_tmp_path / "2026-04-13.etapas.csv.gz"
    _write_source(
        source_path,
        [
            _valid_row(),
            _valid_row(
                tiene_bajada="1",
                tiempo_bajada="-",
                media_hora_bajada="-",
                servicio_bajada="-",
                parada_bajada="-",
            ),
        ],
    )

    result = aggregate_stage_od_files(
        source_paths=[source_path],
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
    )

    assert result.incomplete_flagged_alighting_records == 1
    assert result.strict_usable_records == 1
    assert result.output_rows == 1
