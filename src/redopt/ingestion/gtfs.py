from __future__ import annotations

import hashlib
import shutil
from pathlib import Path
from zipfile import BadZipFile, ZipFile

import requests


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _find_gtfs_root(extract_dir: Path) -> Path:
    candidates = [extract_dir]
    candidates.extend(path for path in extract_dir.rglob("*") if path.is_dir())
    for candidate in candidates:
        if (candidate / "routes.txt").exists() and (candidate / "stops.txt").exists():
            return candidate
    raise RuntimeError("El ZIP no contiene una carpeta GTFS reconocible.")


def download_and_extract_gtfs(
    url: str,
    raw_dir: Path,
    force: bool = False,
) -> Path:
    raw_dir.mkdir(parents=True, exist_ok=True)
    archive_path = raw_dir / "gtfs_latest.zip"
    extract_dir = raw_dir / "gtfs_extracted"
    canonical_dir = raw_dir / "gtfs"

    if force:
        archive_path.unlink(missing_ok=True)
        for path in (extract_dir, canonical_dir):
            if path.exists():
                shutil.rmtree(path)

    if not archive_path.exists():
        temporary_path = archive_path.with_suffix(".zip.part")
        try:
            with requests.get(url, stream=True, timeout=(20, 180)) as response:
                response.raise_for_status()
                with temporary_path.open("wb") as output:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            output.write(chunk)
            temporary_path.replace(archive_path)
        except requests.RequestException as exc:
            temporary_path.unlink(missing_ok=True)
            raise RuntimeError(
                "No se pudo descargar el GTFS. Revisa internet y la URL en .env."
            ) from exc

    if not canonical_dir.exists():
        if extract_dir.exists():
            shutil.rmtree(extract_dir)
        extract_dir.mkdir(parents=True)
        try:
            with ZipFile(archive_path) as archive:
                archive.extractall(extract_dir)
        except BadZipFile as exc:
            archive_path.unlink(missing_ok=True)
            raise RuntimeError("El archivo descargado no es un ZIP válido.") from exc

        detected_root = _find_gtfs_root(extract_dir)
        shutil.copytree(detected_root, canonical_dir)

    (raw_dir / "gtfs_download_metadata.txt").write_text(
        f"url={url}\nsha256={_sha256(archive_path)}\n",
        encoding="utf-8",
    )
    return canonical_dir
