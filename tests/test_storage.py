from __future__ import annotations

from pathlib import Path

import pytest

from redopt.config import Settings
from redopt.storage import (
    MANIFEST_FILENAME,
    StorageMigrationError,
    activate_migrated_data,
    migrate_data_directory,
    verify_migrated_data,
)


def _source_data(root: Path) -> Path:
    source = root / "source-data"
    (source / "raw" / "gtfs").mkdir(parents=True)
    (source / "processed").mkdir()
    (source / "interim" / "pytest_cache").mkdir(parents=True)
    (source / "raw" / "gtfs_extracted").mkdir()
    (source / "raw" / "gtfs" / "routes.txt").write_text(
        "route_id\nA\n",
        encoding="utf-8",
    )
    (source / "processed" / "routes.csv").write_text(
        "route_id\nA\n",
        encoding="utf-8",
    )
    (source / "interim" / "pytest_cache" / "temporary.txt").write_text(
        "temporal",
        encoding="utf-8",
    )
    (source / "raw" / "gtfs_extracted" / "routes.txt").write_text(
        "duplicado",
        encoding="utf-8",
    )
    return source


def test_migration_dry_run_does_not_write_and_excludes_redundant_data(
    workspace_tmp_path: Path,
) -> None:
    source = _source_data(workspace_tmp_path)
    destination = workspace_tmp_path / "external-data"

    result = migrate_data_directory(
        source_dir=source,
        destination_dir=destination,
    )

    assert result.applied is False
    assert result.verified is False
    assert result.file_count == 2
    assert result.total_bytes > 0
    assert not destination.exists()


def test_migration_copies_verifies_and_writes_manifest(
    workspace_tmp_path: Path,
) -> None:
    source = _source_data(workspace_tmp_path)
    destination = workspace_tmp_path / "external-data"

    result = migrate_data_directory(
        source_dir=source,
        destination_dir=destination,
        apply=True,
    )
    manifest = verify_migrated_data(destination)

    assert result.applied is True
    assert result.verified is True
    assert result.file_count == 2
    assert (destination / MANIFEST_FILENAME).is_file()
    assert manifest["file_count"] == 2
    assert (destination / "raw" / "gtfs" / "routes.txt").is_file()
    assert (destination / "processed" / "routes.csv").is_file()
    assert not (destination / "raw" / "gtfs_extracted").exists()
    assert not (destination / "interim" / "pytest_cache").exists()


def test_migration_refuses_existing_or_nested_destination(
    workspace_tmp_path: Path,
) -> None:
    source = _source_data(workspace_tmp_path)
    existing = workspace_tmp_path / "existing"
    existing.mkdir()

    with pytest.raises(StorageMigrationError, match="ya existe"):
        migrate_data_directory(
            source_dir=source,
            destination_dir=existing,
            apply=True,
        )
    with pytest.raises(StorageMigrationError, match="dentro del directorio"):
        migrate_data_directory(
            source_dir=source,
            destination_dir=source / "nested",
        )


def test_activation_verifies_data_and_preserves_other_env_settings(
    workspace_tmp_path: Path,
    monkeypatch,
) -> None:
    project_root = workspace_tmp_path / "project"
    project_root.mkdir()
    env_path = project_root / ".env"
    env_path.write_text(
        "DTPM_GTFS_URL=https://example.com/gtfs.zip\n"
        "REDOPT_DATA_DIR=old-data\n",
        encoding="utf-8",
    )
    source = _source_data(workspace_tmp_path)
    destination = workspace_tmp_path / "external-data"
    migrate_data_directory(
        source_dir=source,
        destination_dir=destination,
        apply=True,
    )
    monkeypatch.delenv("REDOPT_DATA_DIR", raising=False)

    activated_path = activate_migrated_data(
        project_root=project_root,
        destination_dir=destination,
    )
    content = activated_path.read_text(encoding="utf-8")
    settings = Settings.load(project_root)

    assert "DTPM_GTFS_URL=https://example.com/gtfs.zip" in content
    assert content.count("REDOPT_DATA_DIR=") == 1
    assert settings.data_dir == destination.resolve()


def test_activation_rejects_corruption_without_changing_env(
    workspace_tmp_path: Path,
) -> None:
    project_root = workspace_tmp_path / "project"
    project_root.mkdir()
    env_path = project_root / ".env"
    env_path.write_text("REDOPT_DATA_DIR=old-data\n", encoding="utf-8")
    source = _source_data(workspace_tmp_path)
    destination = workspace_tmp_path / "external-data"
    migrate_data_directory(
        source_dir=source,
        destination_dir=destination,
        apply=True,
    )
    (destination / "processed" / "routes.csv").write_text(
        "alterado",
        encoding="utf-8",
    )

    with pytest.raises(StorageMigrationError, match="tamaño no coincide"):
        activate_migrated_data(
            project_root=project_root,
            destination_dir=destination,
        )

    assert env_path.read_text(encoding="utf-8") == "REDOPT_DATA_DIR=old-data\n"
