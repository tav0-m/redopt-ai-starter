from __future__ import annotations

from pathlib import Path

import pytest
from openpyxl import Workbook

from redopt.ingestion.operations import (
    OperationsDownloadError,
    _source_filename,
    download_operations_workbook,
)


def test_download_operations_reuses_valid_existing_workbook(
    workspace_tmp_path: Path,
) -> None:
    output_dir = workspace_tmp_path / "operations"
    output_dir.mkdir()
    workbook_path = output_dir / "Parametros 2026.xlsx"
    workbook = Workbook()
    workbook.save(workbook_path)

    result = download_operations_workbook(
        source_url="https://example.test/Parametros%202026.xlsx",
        output_dir=output_dir,
        reports_dir=workspace_tmp_path / "reports",
    )

    assert result.reused_existing_file is True
    assert result.output_path == str(workbook_path)
    assert result.size_bytes == workbook_path.stat().st_size
    assert len(result.sha256) == 64
    assert Path(result.report_path).exists()


def test_source_filename_requires_xlsx() -> None:
    with pytest.raises(OperationsDownloadError, match="XLSX"):
        _source_filename("https://example.test/operations.zip")
