from __future__ import annotations

from pathlib import Path

from redopt.config import Settings


def test_settings_resolves_relative_directories_from_project_root(
    workspace_tmp_path: Path,
    monkeypatch,
) -> None:
    project_root = workspace_tmp_path / "project"
    project_root.mkdir()
    monkeypatch.setenv("REDOPT_DATA_DIR", "custom-data")
    monkeypatch.setenv("REDOPT_REPORTS_DIR", "custom-reports")

    settings = Settings.load(project_root)

    assert settings.data_dir == (project_root / "custom-data").resolve()
    assert settings.reports_dir == (project_root / "custom-reports").resolve()


def test_settings_expands_environment_variables_in_absolute_data_path(
    workspace_tmp_path: Path,
    monkeypatch,
) -> None:
    project_root = workspace_tmp_path / "project"
    project_root.mkdir()
    external_root = workspace_tmp_path / "external"
    monkeypatch.setenv("REDOPT_TEST_STORAGE", str(external_root))
    monkeypatch.setenv(
        "REDOPT_DATA_DIR",
        "%REDOPT_TEST_STORAGE%/redopt-data",
    )
    monkeypatch.delenv("REDOPT_REPORTS_DIR", raising=False)

    settings = Settings.load(project_root)

    assert settings.data_dir == (external_root / "redopt-data").resolve()
    assert settings.reports_dir == (project_root / "reports").resolve()
