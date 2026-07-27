from __future__ import annotations

import hashlib
import json
import zipfile
from dataclasses import asdict, dataclass
from pathlib import Path
from urllib.parse import unquote, urlparse

import requests


class OperationsDownloadError(OSError):
    """Indica que el consolidado operacional no se descargó correctamente."""


@dataclass(frozen=True)
class OperationsDownloadResult:
    source_url: str
    output_path: str
    size_bytes: int
    sha256: str
    reused_existing_file: bool
    report_path: str


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _source_filename(url: str) -> str:
    filename = Path(unquote(urlparse(url).path)).name
    if not filename.casefold().endswith(".xlsx"):
        raise OperationsDownloadError(
            "La URL operacional no apunta a un archivo XLSX."
        )
    return filename


def download_operations_workbook(
    source_url: str,
    output_dir: Path,
    reports_dir: Path,
    *,
    force: bool = False,
    timeout_seconds: int = 120,
) -> OperationsDownloadResult:
    """Descarga y verifica el Consolidado de Parámetros de Operación."""
    filename = _source_filename(source_url)
    output_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / filename
    report_path = reports_dir / "operations_download_manifest.json"

    reused = (
        output_path.exists()
        and not force
        and zipfile.is_zipfile(output_path)
    )
    if not reused:
        temporary_path = output_path.with_suffix(".xlsx.part")
        temporary_path.unlink(missing_ok=True)
        digest = hashlib.sha256()
        size_bytes = 0
        try:
            with requests.get(
                source_url,
                stream=True,
                timeout=timeout_seconds,
            ) as response:
                response.raise_for_status()
                expected_size = response.headers.get("Content-Length")
                with temporary_path.open("wb") as output:
                    for block in response.iter_content(
                        chunk_size=1024 * 1024
                    ):
                        if not block:
                            continue
                        output.write(block)
                        digest.update(block)
                        size_bytes += len(block)
            if expected_size is not None and size_bytes != int(expected_size):
                raise OperationsDownloadError(
                    "La descarga quedó incompleta: "
                    f"{size_bytes} de {expected_size} bytes."
                )
            if not zipfile.is_zipfile(temporary_path):
                raise OperationsDownloadError(
                    "El archivo descargado no es un XLSX válido."
                )
            temporary_path.replace(output_path)
        except Exception:
            temporary_path.unlink(missing_ok=True)
            raise
        sha256 = digest.hexdigest()
    else:
        size_bytes = output_path.stat().st_size
        sha256 = _sha256_file(output_path)

    result = OperationsDownloadResult(
        source_url=source_url,
        output_path=str(output_path),
        size_bytes=size_bytes,
        sha256=sha256,
        reused_existing_file=reused,
        report_path=str(report_path),
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
