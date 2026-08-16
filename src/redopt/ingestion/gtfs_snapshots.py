from __future__ import annotations

import csv
import hashlib
import json
import re
import shutil
import stat
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from urllib.parse import urlparse
from zipfile import BadZipFile, ZipFile

import requests

from redopt.artifacts import DateScope

REQUIRED_GTFS_FILES = {
    "routes.txt",
    "trips.txt",
    "stops.txt",
    "stop_times.txt",
    "feed_info.txt",
}
REGISTRY_COLUMNS = {
    "snapshot_id",
    "source_url",
    "expected_sha256",
    "expected_feed_version",
    "expected_feed_start_date",
    "expected_feed_end_date",
    "purpose",
}


class GtfsSnapshotError(ValueError):
    """Indica que un snapshot GTFS no es íntegro o no es seleccionable."""


@dataclass(frozen=True)
class GtfsSnapshotSpec:
    snapshot_id: str
    source_url: str
    expected_sha256: str
    expected_feed_version: str
    expected_feed_start_date: date
    expected_feed_end_date: date
    purpose: str


@dataclass(frozen=True)
class GtfsSnapshot:
    path: str
    storage: str
    feed_version: str
    feed_start_date: str
    feed_end_date: str
    source_url: str | None
    sha256: str | None
    directory_date_matches_feed_start: bool | None

    def covers(self, reference_date: date) -> bool:
        return (
            date.fromisoformat(self.feed_start_date)
            <= reference_date
            <= date.fromisoformat(self.feed_end_date)
        )

    def temporal_gap_days(self, reference_date: date) -> int:
        start = date.fromisoformat(self.feed_start_date)
        end = date.fromisoformat(self.feed_end_date)
        if reference_date < start:
            return (start - reference_date).days
        if reference_date > end:
            return (reference_date - end).days
        return 0


@dataclass(frozen=True)
class GtfsSnapshotInventoryResult:
    generated_at_utc: str
    reference_date: str
    snapshot_count: int
    covering_snapshot_count: int
    selected_snapshot: dict[str, object] | None
    snapshots: list[dict[str, object]]
    report_path: str


@dataclass(frozen=True)
class GtfsSnapshotSyncResult:
    snapshot_id: str
    snapshot_path: str
    feed_version: str
    feed_start_date: str
    feed_end_date: str
    sha256: str
    reused_existing_snapshot: bool


def _parse_iso_date(value: str, field: str) -> date:
    try:
        return date.fromisoformat(value.strip())
    except ValueError:
        raise GtfsSnapshotError(
            f"{field} debe usar el formato AAAA-MM-DD."
        ) from None


def _parse_gtfs_date(value: str, field: str) -> date:
    try:
        return datetime.strptime(value.strip(), "%Y%m%d").date()
    except ValueError:
        raise GtfsSnapshotError(
            f"{field} debe usar el formato AAAAMMDD."
        ) from None


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _read_feed_info(gtfs_dir: Path) -> tuple[str, date, date]:
    path = gtfs_dir / "feed_info.txt"
    if not path.is_file():
        raise GtfsSnapshotError(f"No existe feed_info.txt en {gtfs_dir}.")
    with path.open("r", encoding="utf-8-sig", newline="") as source:
        rows = list(csv.DictReader(source))
    if len(rows) != 1:
        raise GtfsSnapshotError(
            f"{path} debe contener exactamente una fila."
        )
    row = rows[0]
    required = {
        "feed_version",
        "feed_start_date",
        "feed_end_date",
    }
    missing = sorted(required - set(row))
    if missing:
        raise GtfsSnapshotError(
            f"{path} no contiene: {', '.join(missing)}."
        )
    version = str(row["feed_version"]).strip()
    start = _parse_gtfs_date(
        str(row["feed_start_date"]),
        "feed_start_date",
    )
    end = _parse_gtfs_date(
        str(row["feed_end_date"]),
        "feed_end_date",
    )
    if end < start:
        raise GtfsSnapshotError(
            f"{path}: feed_end_date es anterior a feed_start_date."
        )
    return version, start, end


def _read_download_metadata(
    gtfs_dir: Path,
) -> tuple[str | None, str | None]:
    path = gtfs_dir / "gtfs_download_metadata.txt"
    if not path.is_file():
        return None, None
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        key, separator, value = line.partition("=")
        if separator:
            values[key.strip()] = value.strip()
    return values.get("url") or None, values.get("sha256") or None


def _snapshot_from_dir(
    gtfs_dir: Path,
    *,
    storage: str,
) -> GtfsSnapshot:
    missing = sorted(
        filename
        for filename in REQUIRED_GTFS_FILES
        if not (gtfs_dir / filename).is_file()
    )
    if missing:
        raise GtfsSnapshotError(
            f"{gtfs_dir} no contiene: {', '.join(missing)}."
        )
    version, start, end = _read_feed_info(gtfs_dir)
    source_url, sha256 = _read_download_metadata(gtfs_dir)
    directory_match: bool | None = None
    if storage == "HISTORICAL":
        try:
            directory_match = date.fromisoformat(gtfs_dir.name) == start
        except ValueError:
            directory_match = False
    return GtfsSnapshot(
        path=str(gtfs_dir.resolve()),
        storage=storage,
        feed_version=version,
        feed_start_date=start.isoformat(),
        feed_end_date=end.isoformat(),
        source_url=source_url,
        sha256=sha256,
        directory_date_matches_feed_start=directory_match,
    )


def discover_gtfs_snapshots(raw_dir: Path) -> list[GtfsSnapshot]:
    candidates: list[tuple[Path, str]] = []
    current = raw_dir / "gtfs"
    if (current / "feed_info.txt").is_file():
        candidates.append((current, "CURRENT"))

    history = raw_dir / "gtfs_history"
    if history.is_dir():
        for child in sorted(history.iterdir()):
            if not child.is_dir():
                continue
            if (child / "feed_info.txt").is_file():
                candidates.append((child, "HISTORICAL"))
            elif (child / "gtfs" / "feed_info.txt").is_file():
                candidates.append((child / "gtfs", "HISTORICAL"))

    snapshots = [
        _snapshot_from_dir(path, storage=storage)
        for path, storage in candidates
    ]
    return sorted(
        snapshots,
        key=lambda item: (
            item.feed_start_date,
            item.feed_end_date,
            item.feed_version,
            item.path,
        ),
    )


def select_gtfs_snapshot(
    raw_dir: Path,
    reference_date: date,
) -> GtfsSnapshot:
    snapshots = discover_gtfs_snapshots(raw_dir)
    covering = [
        snapshot
        for snapshot in snapshots
        if snapshot.covers(reference_date)
    ]
    if not covering:
        if not snapshots:
            raise GtfsSnapshotError(
                "No hay snapshots GTFS con feed_info.txt."
            )
        closest = min(
            snapshots,
            key=lambda item: item.temporal_gap_days(reference_date),
        )
        raise GtfsSnapshotError(
            "Ningún snapshot GTFS cubre "
            f"{reference_date.isoformat()}. El más cercano es "
            f"{closest.feed_version} con una brecha de "
            f"{closest.temporal_gap_days(reference_date)} días."
        )
    return max(
        covering,
        key=lambda item: (
            item.feed_start_date,
            item.feed_end_date,
            item.storage == "HISTORICAL",
        ),
    )


def snapshot_network_dir(
    processed_dir: Path,
    snapshot: GtfsSnapshot,
) -> Path:
    return (
        processed_dir
        / "gtfs_snapshots"
        / snapshot.feed_start_date
    )


def build_gtfs_snapshot_inventory(
    *,
    raw_dir: Path,
    reports_dir: Path,
    reference_date: date,
) -> GtfsSnapshotInventoryResult:
    snapshots = discover_gtfs_snapshots(raw_dir)
    covering = [
        snapshot
        for snapshot in snapshots
        if snapshot.covers(reference_date)
    ]
    selected = (
        max(
            covering,
            key=lambda item: (
                item.feed_start_date,
                item.feed_end_date,
                item.storage == "HISTORICAL",
            ),
        )
        if covering
        else None
    )
    rows: list[dict[str, object]] = []
    for snapshot in snapshots:
        row = asdict(snapshot)
        row["covers_reference_date"] = snapshot.covers(reference_date)
        row["temporal_gap_days"] = snapshot.temporal_gap_days(
            reference_date
        )
        row["selected"] = snapshot == selected
        rows.append(row)

    reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = DateScope(reference_date).path(
        reports_dir, "gtfs_snapshot_inventory", ".json"
    )
    result = GtfsSnapshotInventoryResult(
        generated_at_utc=datetime.now(UTC).isoformat(),
        reference_date=reference_date.isoformat(),
        snapshot_count=len(snapshots),
        covering_snapshot_count=len(covering),
        selected_snapshot=asdict(selected) if selected else None,
        snapshots=rows,
        report_path=str(report_path),
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result


def load_gtfs_snapshot_registry(
    registry_path: Path,
) -> dict[str, GtfsSnapshotSpec]:
    if not registry_path.is_file():
        raise GtfsSnapshotError(
            f"No existe el registro de snapshots: {registry_path}"
        )
    with registry_path.open(
        "r",
        encoding="utf-8-sig",
        newline="",
    ) as source:
        reader = csv.DictReader(source)
        columns = set(reader.fieldnames or [])
        missing = sorted(REGISTRY_COLUMNS - columns)
        if missing:
            raise GtfsSnapshotError(
                "El registro de snapshots no contiene: "
                + ", ".join(missing)
            )
        rows = list(reader)
    if not rows:
        raise GtfsSnapshotError("El registro de snapshots está vacío.")

    registry: dict[str, GtfsSnapshotSpec] = {}
    for row in rows:
        snapshot_id = str(row["snapshot_id"]).strip()
        if not snapshot_id:
            raise GtfsSnapshotError(
                "snapshot_id no puede estar vacío."
            )
        if snapshot_id in registry:
            raise GtfsSnapshotError(
                f"snapshot_id duplicado: {snapshot_id}."
            )
        source_url = str(row["source_url"]).strip()
        parsed = urlparse(source_url)
        if (
            parsed.scheme != "https"
            or parsed.hostname not in {"dtpm.cl", "www.dtpm.cl"}
            or not parsed.path.casefold().endswith(".zip")
        ):
            raise GtfsSnapshotError(
                f"{snapshot_id}: source_url debe ser un ZIP HTTPS de DTPM."
            )
        expected_sha256 = str(row["expected_sha256"]).strip().casefold()
        if not re.fullmatch(r"[0-9a-f]{64}", expected_sha256):
            raise GtfsSnapshotError(
                f"{snapshot_id}: expected_sha256 no es válido."
            )
        start = _parse_iso_date(
            str(row["expected_feed_start_date"]),
            "expected_feed_start_date",
        )
        end = _parse_iso_date(
            str(row["expected_feed_end_date"]),
            "expected_feed_end_date",
        )
        if end < start:
            raise GtfsSnapshotError(
                f"{snapshot_id}: la vigencia está invertida."
            )
        registry[snapshot_id] = GtfsSnapshotSpec(
            snapshot_id=snapshot_id,
            source_url=source_url,
            expected_sha256=expected_sha256,
            expected_feed_version=str(
                row["expected_feed_version"]
            ).strip(),
            expected_feed_start_date=start,
            expected_feed_end_date=end,
            purpose=str(row["purpose"]).strip(),
        )
    return registry


def _validate_zip_members(archive: ZipFile) -> None:
    for member in archive.infolist():
        path = PurePosixPath(member.filename.replace("\\", "/"))
        unix_mode = (member.external_attr >> 16) & 0o170000
        has_drive_prefix = bool(
            path.parts and str(path.parts[0]).endswith(":")
        )
        if (
            path.is_absolute()
            or ".." in path.parts
            or has_drive_prefix
            or unix_mode == stat.S_IFLNK
        ):
            raise GtfsSnapshotError(
                f"El ZIP contiene una ruta insegura: {member.filename}"
            )


def _find_gtfs_root(extract_dir: Path) -> Path:
    candidates = [extract_dir]
    candidates.extend(
        path for path in extract_dir.rglob("*") if path.is_dir()
    )
    for candidate in candidates:
        if REQUIRED_GTFS_FILES.issubset(
            {path.name for path in candidate.iterdir() if path.is_file()}
        ):
            return candidate
    raise GtfsSnapshotError(
        "El ZIP no contiene una carpeta GTFS completa."
    )


def _validate_snapshot_against_spec(
    gtfs_dir: Path,
    spec: GtfsSnapshotSpec,
    archive_sha256: str,
) -> None:
    if archive_sha256.casefold() != spec.expected_sha256:
        raise GtfsSnapshotError(
            f"{spec.snapshot_id}: SHA-256 inesperado. "
            f"Esperado {spec.expected_sha256}; obtenido {archive_sha256}."
        )
    version, start, end = _read_feed_info(gtfs_dir)
    actual = (version, start, end)
    expected = (
        spec.expected_feed_version,
        spec.expected_feed_start_date,
        spec.expected_feed_end_date,
    )
    if actual != expected:
        raise GtfsSnapshotError(
            f"{spec.snapshot_id}: feed_info.txt no coincide con el "
            f"registro. Esperado {expected}; obtenido {actual}."
        )


def _validate_installed_snapshot(
    target: Path,
    spec: GtfsSnapshotSpec,
) -> GtfsSnapshotSyncResult:
    snapshot = _snapshot_from_dir(target, storage="HISTORICAL")
    if (
        snapshot.feed_version != spec.expected_feed_version
        or snapshot.feed_start_date
        != spec.expected_feed_start_date.isoformat()
        or snapshot.feed_end_date
        != spec.expected_feed_end_date.isoformat()
        or (snapshot.sha256 or "").casefold() != spec.expected_sha256
        or snapshot.source_url != spec.source_url
    ):
        raise GtfsSnapshotError(
            f"El snapshot existente {target} no coincide con el registro."
        )
    return GtfsSnapshotSyncResult(
        snapshot_id=spec.snapshot_id,
        snapshot_path=str(target.resolve()),
        feed_version=snapshot.feed_version,
        feed_start_date=snapshot.feed_start_date,
        feed_end_date=snapshot.feed_end_date,
        sha256=spec.expected_sha256,
        reused_existing_snapshot=True,
    )


def sync_registered_gtfs_snapshot(
    *,
    spec: GtfsSnapshotSpec,
    history_dir: Path,
    force: bool = False,
) -> GtfsSnapshotSyncResult:
    history_dir.mkdir(parents=True, exist_ok=True)
    target = history_dir / spec.expected_feed_start_date.isoformat()
    if target.exists() and not force:
        return _validate_installed_snapshot(target, spec)

    with TemporaryDirectory(
        prefix=".gtfs-download-",
        dir=history_dir,
    ) as temporary_directory:
        temporary = Path(temporary_directory)
        archive_path = temporary / "snapshot.zip"
        try:
            with requests.get(
                spec.source_url,
                stream=True,
                timeout=(20, 180),
            ) as response:
                response.raise_for_status()
                with archive_path.open("wb") as output:
                    for chunk in response.iter_content(1024 * 1024):
                        if chunk:
                            output.write(chunk)
        except requests.RequestException as exc:
            raise GtfsSnapshotError(
                f"No se pudo descargar {spec.snapshot_id} desde DTPM."
            ) from exc

        archive_sha256 = _sha256(archive_path)
        extract_dir = temporary / "extracted"
        extract_dir.mkdir()
        try:
            with ZipFile(archive_path) as archive:
                _validate_zip_members(archive)
                archive.extractall(extract_dir)
        except BadZipFile as exc:
            raise GtfsSnapshotError(
                f"{spec.snapshot_id}: el archivo no es un ZIP válido."
            ) from exc
        gtfs_root = _find_gtfs_root(extract_dir)
        _validate_snapshot_against_spec(
            gtfs_root,
            spec,
            archive_sha256,
        )

        staged = history_dir / f".{target.name}.staged"
        if staged.exists():
            shutil.rmtree(staged)
        shutil.copytree(gtfs_root, staged)
        (staged / "gtfs_download_metadata.txt").write_text(
            (
                f"snapshot_id={spec.snapshot_id}\n"
                f"url={spec.source_url}\n"
                f"sha256={archive_sha256}\n"
                f"downloaded_at_utc={datetime.now(UTC).isoformat()}\n"
            ),
            encoding="utf-8",
        )
        if target.exists():
            shutil.rmtree(target)
        staged.replace(target)

    return GtfsSnapshotSyncResult(
        snapshot_id=spec.snapshot_id,
        snapshot_path=str(target.resolve()),
        feed_version=spec.expected_feed_version,
        feed_start_date=spec.expected_feed_start_date.isoformat(),
        feed_end_date=spec.expected_feed_end_date.isoformat(),
        sha256=spec.expected_sha256,
        reused_existing_snapshot=False,
    )
