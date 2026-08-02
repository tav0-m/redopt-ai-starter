from __future__ import annotations

import hashlib
import json
import os
import shutil
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4


MANIFEST_FILENAME = ".redopt-storage-manifest.json"
MANIFEST_SCHEMA_VERSION = 1
COPY_BUFFER_BYTES = 4 * 1024 * 1024
MIN_FREE_SPACE_MARGIN_BYTES = 64 * 1024 * 1024


class StorageMigrationError(RuntimeError):
    """Error controlado al preparar o verificar el almacenamiento local."""


@dataclass(frozen=True)
class StorageMigrationResult:
    source_dir: Path
    destination_dir: Path
    file_count: int
    total_bytes: int
    excluded_paths: tuple[str, ...]
    applied: bool
    verified: bool
    manifest_path: Path | None


def _is_excluded(relative_path: Path) -> bool:
    parts = tuple(part.casefold() for part in relative_path.parts)
    if len(parts) >= 2 and parts[:2] == ("raw", "gtfs_extracted"):
        return True
    return (
        len(parts) >= 2
        and parts[0] == "interim"
        and parts[1].startswith("pytest")
    )


def _walk_error(error: OSError) -> None:
    raise StorageMigrationError(
        f"No se pudo leer el almacenamiento de origen: {error}."
    ) from error


def _iter_data_files(root: Path) -> list[tuple[Path, Path]]:
    files: list[tuple[Path, Path]] = []
    for current_root, directories, filenames in os.walk(
        root,
        topdown=True,
        followlinks=False,
        onerror=_walk_error,
    ):
        current = Path(current_root)
        relative_root = current.relative_to(root)
        directories[:] = sorted(
            directory
            for directory in directories
            if not _is_excluded(relative_root / directory)
        )
        for filename in sorted(filenames):
            source_path = current / filename
            relative_path = source_path.relative_to(root)
            if relative_path.as_posix() == MANIFEST_FILENAME:
                continue
            if _is_excluded(relative_path):
                continue
            if source_path.is_symlink():
                raise StorageMigrationError(
                    "La migración no admite enlaces simbólicos: "
                    f"{source_path}."
                )
            files.append((relative_path, source_path))
    files.sort(key=lambda item: item[0].as_posix().casefold())
    return files


def _normalized_path(path: Path) -> str:
    return os.path.normcase(str(path.resolve()))


def _validate_paths(source_dir: Path, destination_dir: Path) -> tuple[Path, Path]:
    source = source_dir.expanduser().resolve()
    destination = destination_dir.expanduser().resolve()
    if not source.is_dir():
        raise StorageMigrationError(
            f"El directorio de datos de origen no existe: {source}."
        )

    source_key = _normalized_path(source)
    destination_key = _normalized_path(destination)
    if source_key == destination_key:
        raise StorageMigrationError("El origen y el destino son el mismo directorio.")
    if destination.is_relative_to(source):
        raise StorageMigrationError(
            "El destino no puede estar dentro del directorio de origen."
        )
    if source.is_relative_to(destination):
        raise StorageMigrationError(
            "El origen no puede estar dentro del directorio de destino."
        )
    return source, destination


def _nearest_existing_directory(path: Path) -> Path:
    candidate = path
    while not candidate.exists() and candidate.parent != candidate:
        candidate = candidate.parent
    if not candidate.is_dir():
        raise StorageMigrationError(
            f"No se pudo determinar el volumen de destino para {path}."
        )
    return candidate


def _copy_with_sha256(source: Path, destination: Path) -> str:
    digest = hashlib.sha256()
    destination.parent.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as input_file, destination.open("xb") as output_file:
        while chunk := input_file.read(COPY_BUFFER_BYTES):
            output_file.write(chunk)
            digest.update(chunk)
    shutil.copystat(source, destination, follow_symlinks=False)
    return digest.hexdigest()


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        while chunk := file.read(COPY_BUFFER_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def _manifest_content(
    *,
    source_dir: Path,
    destination_dir: Path,
    entries: list[dict[str, object]],
) -> dict[str, object]:
    return {
        "schema_version": MANIFEST_SCHEMA_VERSION,
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "source_dir": str(source_dir),
        "destination_dir": str(destination_dir),
        "excluded_paths": ["raw/gtfs_extracted", "interim/pytest*"],
        "file_count": len(entries),
        "total_bytes": sum(int(entry["size_bytes"]) for entry in entries),
        "files": entries,
    }


def _load_manifest(destination_dir: Path) -> dict[str, object]:
    manifest_path = destination_dir / MANIFEST_FILENAME
    try:
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise StorageMigrationError(
            f"No existe un manifiesto de migración válido en {destination_dir}."
        ) from exc
    if payload.get("schema_version") != MANIFEST_SCHEMA_VERSION:
        raise StorageMigrationError(
            "La versión del manifiesto de migración no es compatible."
        )
    if not isinstance(payload.get("files"), list):
        raise StorageMigrationError("El manifiesto no contiene una lista de archivos.")
    return payload


def verify_migrated_data(destination_dir: Path) -> dict[str, object]:
    destination = destination_dir.expanduser().resolve()
    manifest = _load_manifest(destination)
    entries = manifest["files"]
    assert isinstance(entries, list)

    expected_paths: set[str] = set()
    for raw_entry in entries:
        if not isinstance(raw_entry, dict):
            raise StorageMigrationError("El manifiesto contiene una entrada inválida.")
        relative_text = str(raw_entry.get("path", ""))
        relative_path = Path(relative_text)
        if (
            not relative_text
            or relative_path.is_absolute()
            or ".." in relative_path.parts
        ):
            raise StorageMigrationError(
                f"El manifiesto contiene una ruta insegura: {relative_text!r}."
            )
        normalized = relative_path.as_posix().casefold()
        if normalized in expected_paths:
            raise StorageMigrationError(
                f"El manifiesto contiene una ruta duplicada: {relative_text}."
            )
        expected_paths.add(normalized)

        target = destination / relative_path
        if not target.is_file():
            raise StorageMigrationError(f"Falta el archivo migrado: {relative_text}.")
        expected_size = int(raw_entry.get("size_bytes", -1))
        if target.stat().st_size != expected_size:
            raise StorageMigrationError(
                f"El tamaño no coincide para {relative_text}."
            )
        expected_sha = str(raw_entry.get("sha256", "")).lower()
        if _sha256(target) != expected_sha:
            raise StorageMigrationError(
                f"La huella SHA-256 no coincide para {relative_text}."
            )

    actual_paths = {
        relative.as_posix().casefold()
        for relative, _ in _iter_data_files(destination)
    }
    if actual_paths != expected_paths:
        missing = sorted(expected_paths - actual_paths)
        unexpected = sorted(actual_paths - expected_paths)
        raise StorageMigrationError(
            "El contenido migrado no coincide con el manifiesto. "
            f"Faltantes: {missing}; inesperados: {unexpected}."
        )
    return manifest


def migrate_data_directory(
    *,
    source_dir: Path,
    destination_dir: Path,
    apply: bool = False,
) -> StorageMigrationResult:
    source, destination = _validate_paths(source_dir, destination_dir)
    files = _iter_data_files(source)
    total_bytes = sum(path.stat().st_size for _, path in files)
    excluded_paths = ("raw/gtfs_extracted", "interim/pytest*")

    if not apply:
        return StorageMigrationResult(
            source_dir=source,
            destination_dir=destination,
            file_count=len(files),
            total_bytes=total_bytes,
            excluded_paths=excluded_paths,
            applied=False,
            verified=False,
            manifest_path=None,
        )

    if destination.exists():
        raise StorageMigrationError(
            f"El destino ya existe y no será sobrescrito: {destination}."
        )

    disk_root = _nearest_existing_directory(destination.parent)
    free_bytes = shutil.disk_usage(disk_root).free
    margin = max(MIN_FREE_SPACE_MARGIN_BYTES, total_bytes // 20)
    if free_bytes < total_bytes + margin:
        raise StorageMigrationError(
            "No hay espacio suficiente en el destino. "
            f"Se requieren al menos {total_bytes + margin} bytes y hay "
            f"{free_bytes} disponibles."
        )

    destination.parent.mkdir(parents=True, exist_ok=True)
    staging_dir = destination.parent / (
        f".{destination.name}.redopt-staging-{uuid4().hex}"
    )
    staging_dir.mkdir()
    try:
        entries: list[dict[str, object]] = []
        for relative_path, source_path in files:
            destination_path = staging_dir / relative_path
            sha256 = _copy_with_sha256(source_path, destination_path)
            entries.append(
                {
                    "path": relative_path.as_posix(),
                    "size_bytes": source_path.stat().st_size,
                    "sha256": sha256,
                }
            )

        manifest = _manifest_content(
            source_dir=source,
            destination_dir=destination,
            entries=entries,
        )
        (staging_dir / MANIFEST_FILENAME).write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        verify_migrated_data(staging_dir)
        staging_dir.replace(destination)
    except Exception:
        shutil.rmtree(staging_dir, ignore_errors=True)
        raise

    return StorageMigrationResult(
        source_dir=source,
        destination_dir=destination,
        file_count=len(files),
        total_bytes=total_bytes,
        excluded_paths=excluded_paths,
        applied=True,
        verified=True,
        manifest_path=destination / MANIFEST_FILENAME,
    )


def activate_migrated_data(
    *,
    project_root: Path,
    destination_dir: Path,
) -> Path:
    destination = destination_dir.expanduser().resolve()
    verify_migrated_data(destination)

    root = project_root.expanduser().resolve()
    env_path = root / ".env"
    try:
        existing_lines = (
            env_path.read_text(encoding="utf-8").splitlines()
            if env_path.exists()
            else []
        )
    except (OSError, UnicodeError) as exc:
        raise StorageMigrationError(f"No se pudo leer {env_path}.") from exc

    destination_text = destination.as_posix().replace('"', '\\"')
    setting_line = f'REDOPT_DATA_DIR="{destination_text}"'
    updated_lines: list[str] = []
    replaced = False
    for line in existing_lines:
        if line.strip().startswith("REDOPT_DATA_DIR="):
            if not replaced:
                updated_lines.append(setting_line)
                replaced = True
            continue
        updated_lines.append(line)
    if not replaced:
        if updated_lines and updated_lines[-1]:
            updated_lines.append("")
        updated_lines.append(setting_line)

    temporary_path = root / f".env.{uuid4().hex}.part"
    try:
        temporary_path.write_text(
            "\n".join(updated_lines) + "\n",
            encoding="utf-8",
        )
        temporary_path.replace(env_path)
    except OSError as exc:
        raise StorageMigrationError(f"No se pudo actualizar {env_path}.") from exc
    finally:
        temporary_path.unlink(missing_ok=True)
    return env_path
