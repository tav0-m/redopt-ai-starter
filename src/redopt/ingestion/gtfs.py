from __future__ import annotations

import hashlib
import shutil
import stat
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from tempfile import mkdtemp
from uuid import uuid4
from zipfile import BadZipFile, ZipFile, ZipInfo

import requests


REQUIRED_GTFS_FILES = frozenset(
    {
        "feed_info.txt",
        "routes.txt",
        "stop_times.txt",
        "stops.txt",
        "trips.txt",
    }
)
MAX_ARCHIVE_MEMBERS = 50_000
MAX_UNCOMPRESSED_BYTES = 5 * 1024**3
METADATA_FILENAME = "gtfs_download_metadata.txt"


class GtfsIngestionError(RuntimeError):
    """Error controlado al descargar o instalar el GTFS actual."""


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _read_metadata(path: Path) -> dict[str, str]:
    if not path.is_file():
        return {}

    metadata: dict[str, str] = {}
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            key, separator, value = line.partition("=")
            if separator and key.strip():
                metadata[key.strip()] = value.strip()
    except (OSError, UnicodeError):
        return {}
    return metadata


def _metadata_text(
    *,
    url: str,
    sha256: str,
    archive_size_bytes: int,
    downloaded_at_utc: str,
) -> str:
    return (
        f"url={url}\n"
        f"sha256={sha256}\n"
        f"archive_size_bytes={archive_size_bytes}\n"
        f"downloaded_at_utc={downloaded_at_utc}\n"
    )


def _write_text_atomically(path: Path, content: str) -> None:
    temporary_path = path.with_name(f".{path.name}.{uuid4().hex}.part")
    try:
        temporary_path.write_text(content, encoding="utf-8")
        temporary_path.replace(path)
    finally:
        temporary_path.unlink(missing_ok=True)


def _cached_archive_sha256(
    *,
    archive_path: Path,
    metadata_path: Path,
    requested_url: str,
) -> str | None:
    if not archive_path.is_file():
        return None

    metadata = _read_metadata(metadata_path)
    recorded_sha = metadata.get("sha256", "").lower()
    if metadata.get("url") != requested_url:
        return None
    if len(recorded_sha) != 64 or any(
        character not in "0123456789abcdef" for character in recorded_sha
    ):
        return None
    if _sha256(archive_path) != recorded_sha:
        return None
    return recorded_sha


def _canonical_is_valid(
    *,
    canonical_dir: Path,
    requested_url: str,
    archive_sha256: str,
) -> bool:
    if not canonical_dir.is_dir():
        return False
    if not all(
        (canonical_dir / filename).is_file() for filename in REQUIRED_GTFS_FILES
    ):
        return False

    metadata = _read_metadata(canonical_dir / METADATA_FILENAME)
    return (
        metadata.get("url") == requested_url
        and metadata.get("sha256", "").lower() == archive_sha256
    )


def _download_to_temporary_file(url: str, raw_dir: Path) -> Path:
    temporary_path = raw_dir / f".gtfs-download-{uuid4().hex}.zip.part"
    try:
        with requests.get(url, stream=True, timeout=(20, 180)) as response:
            response.raise_for_status()
            with temporary_path.open("wb") as output:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        output.write(chunk)
    except requests.RequestException as exc:
        temporary_path.unlink(missing_ok=True)
        raise GtfsIngestionError(
            "No se pudo descargar el GTFS. Revisa internet y la URL en .env."
        ) from exc
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise
    return temporary_path


def _safe_member_path(member: ZipInfo) -> PurePosixPath:
    normalized_name = member.filename.replace("\\", "/")
    member_path = PurePosixPath(normalized_name)
    parts = member_path.parts

    if (
        not normalized_name
        or member_path.is_absolute()
        or any(part in {"", ".", ".."} for part in parts)
        or (parts and parts[0].endswith(":"))
    ):
        raise GtfsIngestionError(
            f"El ZIP contiene una ruta insegura: {member.filename!r}."
        )

    unix_mode = member.external_attr >> 16
    if stat.S_ISLNK(unix_mode):
        raise GtfsIngestionError(
            f"El ZIP contiene un enlace simbólico no permitido: {member.filename!r}."
        )
    if member.flag_bits & 0x1:
        raise GtfsIngestionError(
            f"El ZIP contiene un archivo cifrado no permitido: {member.filename!r}."
        )
    return member_path


def _safe_extract(archive_path: Path, destination: Path) -> None:
    try:
        with ZipFile(archive_path) as archive:
            members = archive.infolist()
            if len(members) > MAX_ARCHIVE_MEMBERS:
                raise GtfsIngestionError(
                    "El ZIP excede el límite de archivos permitido."
                )
            if sum(member.file_size for member in members) > MAX_UNCOMPRESSED_BYTES:
                raise GtfsIngestionError(
                    "El ZIP excede el tamaño descomprimido permitido."
                )

            validated_members: list[tuple[ZipInfo, PurePosixPath]] = []
            normalized_paths: set[str] = set()
            for member in members:
                member_path = _safe_member_path(member)
                normalized = member_path.as_posix().casefold().rstrip("/")
                if normalized in normalized_paths:
                    raise GtfsIngestionError(
                        "El ZIP contiene una ruta duplicada: "
                        f"{member.filename!r}."
                    )
                normalized_paths.add(normalized)
                validated_members.append((member, member_path))

            destination.mkdir(parents=True)
            destination_root = destination.resolve()
            for member, member_path in validated_members:
                target = destination.joinpath(*member_path.parts)
                if not target.resolve().is_relative_to(destination_root):
                    raise GtfsIngestionError(
                        "El ZIP intenta escribir fuera del destino: "
                        f"{member.filename!r}."
                    )
                if member.is_dir():
                    target.mkdir(parents=True, exist_ok=True)
                    continue

                target.parent.mkdir(parents=True, exist_ok=True)
                with archive.open(member) as source, target.open("wb") as output:
                    shutil.copyfileobj(source, output, length=1024 * 1024)
    except BadZipFile as exc:
        raise GtfsIngestionError(
            "El archivo descargado no es un ZIP válido."
        ) from exc


def _find_gtfs_root(extract_dir: Path) -> Path:
    candidates = [extract_dir]
    candidates.extend(sorted(path for path in extract_dir.rglob("*") if path.is_dir()))
    for candidate in candidates:
        if all((candidate / filename).is_file() for filename in REQUIRED_GTFS_FILES):
            return candidate
    missing = ", ".join(sorted(REQUIRED_GTFS_FILES))
    raise GtfsIngestionError(
        "El ZIP no contiene un GTFS completo. "
        f"Se requieren estos archivos: {missing}."
    )


def _promote_installation(
    *,
    staged_canonical_dir: Path,
    canonical_dir: Path,
    downloaded_archive: Path | None,
    archive_path: Path,
) -> None:
    suffix = uuid4().hex
    canonical_backup = canonical_dir.with_name(f".{canonical_dir.name}.backup-{suffix}")
    archive_backup = archive_path.with_name(f".{archive_path.name}.backup-{suffix}")
    canonical_was_backed_up = False
    archive_was_backed_up = False
    canonical_install_started = False
    new_archive_installed = False

    try:
        if downloaded_archive is not None:
            if archive_path.exists():
                archive_path.replace(archive_backup)
                archive_was_backed_up = True
            downloaded_archive.replace(archive_path)
            new_archive_installed = True

        if canonical_dir.exists():
            canonical_dir.replace(canonical_backup)
            canonical_was_backed_up = True
        canonical_install_started = True
        # Copiar en el nombre final permite que Windows herede los permisos
        # del directorio raw. Un rename desde un temporal conserva la ACL del
        # creador y puede dejar el feed inaccesible para el usuario normal.
        shutil.copytree(staged_canonical_dir, canonical_dir)
    except OSError as exc:
        if canonical_install_started and canonical_dir.exists():
            shutil.rmtree(canonical_dir)
        if canonical_was_backed_up and canonical_backup.exists():
            canonical_backup.replace(canonical_dir)

        if new_archive_installed:
            archive_path.unlink(missing_ok=True)
        if archive_was_backed_up and archive_backup.exists():
            archive_backup.replace(archive_path)
        raise GtfsIngestionError(
            "No se pudo instalar el nuevo GTFS; se restauró la versión anterior."
        ) from exc

    if canonical_backup.exists():
        shutil.rmtree(canonical_backup)
    archive_backup.unlink(missing_ok=True)


def download_and_extract_gtfs(
    url: str,
    raw_dir: Path,
    force: bool = False,
) -> Path:
    requested_url = url.strip()
    if not requested_url:
        raise ValueError("La URL del GTFS no puede estar vacía.")

    raw_dir.mkdir(parents=True, exist_ok=True)
    archive_path = raw_dir / "gtfs_latest.zip"
    canonical_dir = raw_dir / "gtfs"
    metadata_path = raw_dir / METADATA_FILENAME

    cached_sha = None
    if not force:
        cached_sha = _cached_archive_sha256(
            archive_path=archive_path,
            metadata_path=metadata_path,
            requested_url=requested_url,
        )

    downloaded_archive: Path | None = None
    if cached_sha is None:
        downloaded_archive = _download_to_temporary_file(requested_url, raw_dir)
        candidate_archive = downloaded_archive
        archive_sha = _sha256(candidate_archive)
        downloaded_at_utc = datetime.now(UTC).isoformat()
    else:
        candidate_archive = archive_path
        archive_sha = cached_sha
        previous_metadata = _read_metadata(metadata_path)
        downloaded_at_utc = previous_metadata.get(
            "downloaded_at_utc",
            datetime.fromtimestamp(archive_path.stat().st_mtime, tz=UTC).isoformat(),
        )

    metadata_content = _metadata_text(
        url=requested_url,
        sha256=archive_sha,
        archive_size_bytes=candidate_archive.stat().st_size,
        downloaded_at_utc=downloaded_at_utc,
    )

    if cached_sha is not None and _canonical_is_valid(
        canonical_dir=canonical_dir,
        requested_url=requested_url,
        archive_sha256=archive_sha,
    ):
        _write_text_atomically(metadata_path, metadata_content)
        return canonical_dir

    staging_root = Path(mkdtemp(prefix=".gtfs-current-", dir=raw_dir))
    try:
        extracted_dir = staging_root / "extracted"
        staged_canonical_dir = staging_root / "gtfs"
        _safe_extract(candidate_archive, extracted_dir)
        detected_root = _find_gtfs_root(extracted_dir)
        shutil.copytree(detected_root, staged_canonical_dir)
        (staged_canonical_dir / METADATA_FILENAME).write_text(
            metadata_content,
            encoding="utf-8",
        )
        _promote_installation(
            staged_canonical_dir=staged_canonical_dir,
            canonical_dir=canonical_dir,
            downloaded_archive=downloaded_archive,
            archive_path=archive_path,
        )
        downloaded_archive = None
        _write_text_atomically(metadata_path, metadata_content)
    finally:
        if downloaded_archive is not None:
            downloaded_archive.unlink(missing_ok=True)
        shutil.rmtree(staging_root, ignore_errors=True)

    return canonical_dir
