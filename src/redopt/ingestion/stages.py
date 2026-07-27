from __future__ import annotations

import hashlib
import io
import json
import re
import sqlite3
import struct
import unicodedata
import zipfile
import zlib
from collections.abc import Callable
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterable, Sequence
from uuid import uuid4

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests

SOURCE_COLUMNS = [
    "operador",
    "tipo_dia",
    "tipo_transporte",
    "fExpansionServicioPeriodoTS",
    "tiempo_subida",
    "media_hora_subida",
    "servicio_subida",
    "parada_subida",
    "comuna_subida",
    "periodoSubida",
    "contrato",
]
VALID_DAY_TYPES = {"LABORAL", "SABADO", "DOMINGO", "FESTIVO"}
VALID_MODES = {"BUS", "ZP", "METRO", "TREN", "METROTREN"}
STAGE_FILENAME_PATTERN = re.compile(
    r"(?P<date>\d{4}-\d{2}-\d{2})\.etapas\.csv\.gz$"
)
HALF_HOUR_PATTERN = re.compile(r"^(?:[01]\d|2[0-3]):(?:00|30):00$")

OUTPUT_SCHEMA = pa.schema(
    [
        ("period", pa.string()),
        ("service_date", pa.string()),
        ("day_type", pa.string()),
        ("mode", pa.string()),
        ("operator_id", pa.string()),
        ("contract_id", pa.string()),
        ("technical_service_code", pa.string()),
        ("stop_id", pa.string()),
        ("commune", pa.string()),
        ("time_slot", pa.string()),
        ("half_hour_index", pa.int8()),
        ("operating_period", pa.string()),
        ("usable_for_route_assignment", pa.bool_()),
        ("observed_stage_records", pa.int64()),
        ("expanded_boardings", pa.float64()),
    ]
)

SQL_DIMENSIONS = [
    "period",
    "service_date",
    "day_type",
    "mode",
    "operator_id",
    "contract_id",
    "technical_service_code",
    "stop_id",
    "commune",
    "time_slot",
    "half_hour_index",
    "operating_period",
]


class StageValidationError(ValueError):
    """Indica que una Tabla de Etapas no cumple el contrato esperado."""


@dataclass(frozen=True)
class StageDownloadResult:
    source_archive_url: str
    archive_size_bytes: int
    service_date: str
    member_name: str
    member_size_bytes: int
    output_path: str
    sha256: str
    reused_existing_file: bool


@dataclass(frozen=True)
class StageIngestionResult:
    source_paths: list[str]
    source_sha256: dict[str, str]
    output_path: str
    report_path: str
    period: str
    service_dates: list[str]
    input_records: int
    output_rows: int
    total_expanded_boardings: float
    missing_service_records: int
    missing_stop_records: int
    unusable_route_assignment_records: int
    mode_records: dict[str, int]
    day_type_records: dict[str, int]
    sensitive_columns_persisted: list[str]


@dataclass(frozen=True)
class _RemoteZipMember:
    name: str
    service_date: str
    data_offset: int
    size_bytes: int
    crc32: int


class _HttpRangeReader(io.RawIOBase):
    def __init__(
        self,
        url: str,
        length: int,
        session: requests.Session,
        timeout_seconds: int,
    ) -> None:
        self.url = url
        self.length = length
        self.session = session
        self.timeout_seconds = timeout_seconds
        self.position = 0

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self.position

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        if whence == io.SEEK_SET:
            position = offset
        elif whence == io.SEEK_CUR:
            position = self.position + offset
        elif whence == io.SEEK_END:
            position = self.length + offset
        else:
            raise ValueError(f"whence inválido: {whence}")
        if position < 0:
            raise ValueError("No se puede buscar antes del inicio.")
        self.position = min(position, self.length)
        return self.position

    def read(self, size: int = -1) -> bytes:
        if self.position >= self.length:
            return b""
        end = (
            self.length - 1
            if size is None or size < 0
            else min(self.position + size, self.length) - 1
        )
        response = self.session.get(
            self.url,
            headers={"Range": f"bytes={self.position}-{end}"},
            timeout=self.timeout_seconds,
        )
        response.raise_for_status()
        if response.status_code != 206:
            raise OSError(
                "El servidor no respetó la descarga por rangos. "
                "Se canceló para evitar descargar el ZIP completo."
            )
        content = response.content
        expected = end - self.position + 1
        if len(content) != expected:
            raise OSError(
                "La respuesta parcial del servidor tiene un tamaño inesperado."
            )
        self.position += len(content)
        return content


def _normalise_token(value: object) -> str:
    token = "" if pd.isna(value) else str(value).strip()
    return "".join(
        character
        for character in unicodedata.normalize("NFKD", token)
        if not unicodedata.combining(character)
    ).upper()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _file_hash_and_crc32(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    checksum = 0
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
            checksum = zlib.crc32(block, checksum)
    return digest.hexdigest(), checksum & 0xFFFFFFFF


def _remote_file_size(
    url: str,
    session: requests.Session,
    timeout_seconds: int,
) -> int:
    with session.get(
        url,
        headers={"Range": "bytes=0-0"},
        stream=True,
        timeout=timeout_seconds,
    ) as response:
        response.raise_for_status()
        if response.status_code != 206:
            raise OSError(
                "La fuente no permite descargas parciales; "
                "se evita descargar el archivo completo."
            )
        content_range = response.headers.get("Content-Range", "")
        match = re.fullmatch(r"bytes 0-0/(?P<size>\d+)", content_range)
        if match is None:
            raise OSError(
                "La fuente no informó un tamaño válido para el ZIP remoto."
            )
        return int(match.group("size"))


def _remote_stage_members(
    url: str,
    session: requests.Session,
    archive_size: int,
    timeout_seconds: int,
) -> list[_RemoteZipMember]:
    reader = _HttpRangeReader(
        url=url,
        length=archive_size,
        session=session,
        timeout_seconds=timeout_seconds,
    )
    members: list[_RemoteZipMember] = []
    with zipfile.ZipFile(reader) as archive:
        for info in archive.infolist():
            filename_match = STAGE_FILENAME_PATTERN.search(info.filename)
            if filename_match is None:
                continue
            if info.compress_type != zipfile.ZIP_STORED:
                raise OSError(
                    "El ZIP cambió su estructura: los CSV.GZ ya no están "
                    "almacenados sin compresión ZIP."
                )
            reader.seek(info.header_offset)
            local_header = reader.read(30)
            (
                signature,
                _version,
                _flags,
                _compression,
                _modified_time,
                _modified_date,
                _crc32,
                _compressed_size,
                _uncompressed_size,
                filename_length,
                extra_length,
            ) = struct.unpack("<4s5H3I2H", local_header)
            if signature != b"PK\x03\x04":
                raise OSError("La cabecera local del ZIP es inválida.")
            data_offset = (
                info.header_offset + 30 + filename_length + extra_length
            )
            members.append(
                _RemoteZipMember(
                    name=info.filename,
                    service_date=filename_match.group("date"),
                    data_offset=data_offset,
                    size_bytes=info.file_size,
                    crc32=info.CRC,
                )
            )
    if not members:
        raise OSError("El ZIP remoto no contiene archivos de Tabla de Etapas.")
    return members


def _validate_requested_dates(
    requested_dates: Sequence[str],
    available_dates: Iterable[str],
) -> list[str]:
    dates = list(dict.fromkeys(date.strip() for date in requested_dates))
    if not dates:
        raise StageValidationError(
            "Indica al menos un día con --date AAAA-MM-DD."
        )
    invalid = [
        date
        for date in dates
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", date) is None
    ]
    if invalid:
        raise StageValidationError(
            "Fechas inválidas; usa AAAA-MM-DD: " + ", ".join(invalid)
        )
    available = set(available_dates)
    unavailable = [date for date in dates if date not in available]
    if unavailable:
        raise StageValidationError(
            "La fuente no contiene estas fechas: " + ", ".join(unavailable)
        )
    return dates


def _download_remote_member(
    url: str,
    member: _RemoteZipMember,
    destination: Path,
    session: requests.Session,
    timeout_seconds: int,
    force: bool,
) -> tuple[str, bool]:
    if destination.exists() and not force:
        if destination.stat().st_size == member.size_bytes:
            sha256, checksum = _file_hash_and_crc32(destination)
            if checksum == member.crc32:
                return sha256, True

    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = destination.with_suffix(destination.suffix + ".part")
    temporary_path.unlink(missing_ok=True)
    end = member.data_offset + member.size_bytes - 1
    digest = hashlib.sha256()
    checksum = 0
    bytes_written = 0
    try:
        with session.get(
            url,
            headers={
                "Range": f"bytes={member.data_offset}-{end}",
                "Accept-Encoding": "identity",
            },
            stream=True,
            timeout=timeout_seconds,
        ) as response:
            response.raise_for_status()
            if response.status_code != 206:
                raise OSError(
                    "El servidor ignoró la descarga parcial solicitada."
                )
            with temporary_path.open("wb") as output:
                for block in response.iter_content(chunk_size=1024 * 1024):
                    if not block:
                        continue
                    output.write(block)
                    digest.update(block)
                    checksum = zlib.crc32(block, checksum)
                    bytes_written += len(block)
        if bytes_written != member.size_bytes:
            raise OSError(
                "La descarga quedó incompleta: "
                f"{bytes_written} de {member.size_bytes} bytes."
            )
        if checksum & 0xFFFFFFFF != member.crc32:
            raise OSError("La descarga no superó la verificación CRC32.")
        temporary_path.replace(destination)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise
    return digest.hexdigest(), False


def download_stage_days(
    archive_url: str,
    dates: Sequence[str],
    output_dir: Path,
    reports_dir: Path,
    *,
    force: bool = False,
    timeout_seconds: int = 120,
) -> list[StageDownloadResult]:
    """Descarga sólo los CSV.GZ diarios pedidos dentro del ZIP oficial."""
    with requests.Session() as session:
        archive_size = _remote_file_size(
            archive_url,
            session,
            timeout_seconds,
        )
        members = _remote_stage_members(
            archive_url,
            session,
            archive_size,
            timeout_seconds,
        )
        selected_dates = _validate_requested_dates(
            dates,
            (member.service_date for member in members),
        )
        by_date = {member.service_date: member for member in members}
        results: list[StageDownloadResult] = []
        for service_date in selected_dates:
            member = by_date[service_date]
            destination = output_dir / Path(member.name).name
            sha256, reused = _download_remote_member(
                archive_url,
                member,
                destination,
                session,
                timeout_seconds,
                force,
            )
            results.append(
                StageDownloadResult(
                    source_archive_url=archive_url,
                    archive_size_bytes=archive_size,
                    service_date=service_date,
                    member_name=member.name,
                    member_size_bytes=member.size_bytes,
                    output_path=str(destination),
                    sha256=sha256,
                    reused_existing_file=reused,
                )
            )

    reports_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = reports_dir / "stage_download_manifest.json"
    manifest_path.write_text(
        json.dumps(
            [asdict(result) for result in results],
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    return results


def _create_aggregation_database(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(path)
    connection.execute("PRAGMA journal_mode=OFF")
    connection.execute("PRAGMA synchronous=OFF")
    connection.execute("PRAGMA temp_store=FILE")
    connection.execute("PRAGMA cache_size=-262144")
    connection.execute("PRAGMA locking_mode=EXCLUSIVE")
    dimension_sql = ",\n".join(
        (
            f"{column} INTEGER NOT NULL"
            if column == "half_hour_index"
            else f"{column} TEXT NOT NULL"
        )
        for column in SQL_DIMENSIONS
    )
    connection.execute(
        f"""
        CREATE TABLE stage_aggregation (
            {dimension_sql},
            observed_stage_records INTEGER NOT NULL,
            expanded_boardings REAL NOT NULL,
            PRIMARY KEY ({", ".join(SQL_DIMENSIONS)})
        ) WITHOUT ROWID
        """
    )
    return connection


def _aggregate_chunk(
    chunk: pd.DataFrame,
    *,
    source_name: str,
) -> tuple[pd.DataFrame, dict[str, object]]:
    frame = chunk.copy()
    frame["day_type"] = frame["tipo_dia"].map(_normalise_token)
    frame["mode"] = frame["tipo_transporte"].map(_normalise_token)

    invalid_days = sorted(set(frame["day_type"]) - VALID_DAY_TYPES)
    if invalid_days:
        raise StageValidationError(
            f"{source_name}: tipos de día inesperados: "
            + ", ".join(invalid_days)
        )
    invalid_modes = sorted(set(frame["mode"]) - VALID_MODES)
    if invalid_modes:
        raise StageValidationError(
            f"{source_name}: modos inesperados: " + ", ".join(invalid_modes)
        )

    expansion = pd.to_numeric(
        frame["fExpansionServicioPeriodoTS"],
        errors="coerce",
    )
    invalid_expansion = expansion.isna()
    if invalid_expansion.any():
        raise StageValidationError(
            f"{source_name}: hay {int(invalid_expansion.sum())} factores "
            "de expansión no numéricos."
        )
    negative_expansion = expansion.lt(0)
    if negative_expansion.any():
        raise StageValidationError(
            f"{source_name}: hay {int(negative_expansion.sum())} factores "
            "de expansión negativos."
        )

    boarding_time = pd.to_datetime(
        frame["tiempo_subida"],
        format="%Y-%m-%d %H:%M:%S",
        errors="coerce",
    )
    invalid_boarding_time = boarding_time.isna()
    if invalid_boarding_time.any():
        raise StageValidationError(
            f"{source_name}: hay {int(invalid_boarding_time.sum())} fechas "
            "de subida inválidas."
        )

    time_slot = frame["media_hora_subida"].astype("string").str.strip()
    valid_time_slot = time_slot.str.fullmatch(HALF_HOUR_PATTERN, na=False)
    if not valid_time_slot.all():
        raise StageValidationError(
            f"{source_name}: hay {int((~valid_time_slot).sum())} bloques "
            "que no comienzan en una media hora válida."
        )

    service_date = boarding_time.dt.strftime("%Y-%m-%d")
    filename_match = STAGE_FILENAME_PATTERN.search(source_name)
    if filename_match is not None:
        expected_date = filename_match.group("date")
        unexpected_dates = sorted(
            set(service_date.loc[service_date.ne(expected_date)])
        )
        if unexpected_dates:
            raise StageValidationError(
                f"{source_name}: contiene fechas distintas de "
                f"{expected_date}: {', '.join(unexpected_dates)}"
            )

    service_code = frame["servicio_subida"].astype("string").str.strip()
    stop_id = frame["parada_subida"].astype("string").str.strip()
    service_code = service_code.mask(service_code.isin({"", "-"}))
    stop_id = stop_id.mask(stop_id.isin({"", "-"}))
    missing_service = service_code.isna()
    missing_stop = stop_id.isna()

    prepared = pd.DataFrame(
        {
            "period": service_date.str.slice(0, 7),
            "service_date": service_date,
            "day_type": frame["day_type"],
            "mode": frame["mode"],
            "operator_id": frame["operador"].astype("string").str.strip(),
            "contract_id": frame["contrato"].astype("string").str.strip(),
            "technical_service_code": service_code,
            "stop_id": stop_id,
            "commune": (
                frame["comuna_subida"].astype("string").str.strip()
            ),
            "time_slot": time_slot,
            "half_hour_index": (
                time_slot.str.slice(0, 2).astype("int16") * 2
                + time_slot.str.slice(3, 5).astype("int16").floordiv(30)
            ),
            "operating_period": (
                frame["periodoSubida"].astype("string").str.strip()
            ),
            "expanded_boardings": expansion.astype("float64"),
        }
    )
    for column in SQL_DIMENSIONS:
        if column == "half_hour_index":
            continue
        prepared[column] = prepared[column].fillna("").astype(str)

    grouped = (
        prepared.groupby(SQL_DIMENSIONS, as_index=False, dropna=False)
        .agg(
            observed_stage_records=("expanded_boardings", "size"),
            expanded_boardings=("expanded_boardings", "sum"),
        )
        .reset_index(drop=True)
    )
    stats: dict[str, object] = {
        "input_records": len(frame),
        "expanded_boardings": float(expansion.sum()),
        "missing_service_records": int(missing_service.sum()),
        "missing_stop_records": int(missing_stop.sum()),
        "unusable_route_assignment_records": int(
            (missing_service | missing_stop).sum()
        ),
        "mode_records": Counter(frame["mode"]),
        "day_type_records": Counter(frame["day_type"]),
        "service_dates": set(service_date),
        "periods": set(service_date.str.slice(0, 7)),
    }
    return grouped, stats


def _upsert_aggregation(
    connection: sqlite3.Connection,
    frame: pd.DataFrame,
) -> None:
    columns = [
        *SQL_DIMENSIONS,
        "observed_stage_records",
        "expanded_boardings",
    ]
    placeholders = ", ".join("?" for _ in columns)
    connection.executemany(
        f"""
        INSERT INTO stage_aggregation ({", ".join(columns)})
        VALUES ({placeholders})
        ON CONFLICT ({", ".join(SQL_DIMENSIONS)}) DO UPDATE SET
            observed_stage_records =
                observed_stage_records + excluded.observed_stage_records,
            expanded_boardings =
                expanded_boardings + excluded.expanded_boardings
        """,
        frame.loc[:, columns].itertuples(index=False, name=None),
    )
    connection.commit()


def _write_aggregation_parquet(
    connection: sqlite3.Connection,
    output_path: Path,
) -> int:
    temporary_path = output_path.with_suffix(".parquet.part")
    temporary_path.unlink(missing_ok=True)
    query_columns = [
        *SQL_DIMENSIONS,
        "observed_stage_records",
        "expanded_boardings",
    ]
    cursor = connection.execute(
        f"""
        SELECT {", ".join(query_columns)}
        FROM stage_aggregation
        ORDER BY service_date, mode, technical_service_code, stop_id,
                 half_hour_index
        """
    )
    writer: pq.ParquetWriter | None = None
    output_rows = 0
    try:
        while True:
            rows = cursor.fetchmany(100_000)
            if not rows:
                break
            records = []
            for row in rows:
                record = dict(zip(query_columns, row))
                for column in (
                    "operator_id",
                    "contract_id",
                    "technical_service_code",
                    "stop_id",
                    "commune",
                    "operating_period",
                ):
                    record[column] = record[column] or None
                record["usable_for_route_assignment"] = bool(
                    record["technical_service_code"] and record["stop_id"]
                )
                records.append(record)
            table = pa.Table.from_pylist(records, schema=OUTPUT_SCHEMA)
            if writer is None:
                writer = pq.ParquetWriter(
                    temporary_path,
                    OUTPUT_SCHEMA,
                    compression="zstd",
                )
            writer.write_table(table)
            output_rows += len(records)
    finally:
        if writer is not None:
            writer.close()
    if output_rows == 0:
        temporary_path.unlink(missing_ok=True)
        raise StageValidationError("La fuente no contiene etapas para agregar.")
    temporary_path.replace(output_path)
    return output_rows


def aggregate_stage_files(
    source_paths: Sequence[Path],
    processed_dir: Path,
    reports_dir: Path,
    *,
    chunk_size: int = 250_000,
    progress_callback: Callable[[Path, int, int], None] | None = None,
) -> StageIngestionResult:
    """Agrega etapas por servicio, parada y media hora sin persistir tarjetas."""
    paths = list(
        dict.fromkeys(Path(path).resolve() for path in source_paths)
    )
    if not paths:
        raise StageValidationError("No se indicaron archivos de etapas.")
    missing_paths = [str(path) for path in paths if not path.exists()]
    if missing_paths:
        raise StageValidationError(
            "No existen estos archivos: " + ", ".join(missing_paths)
        )
    if chunk_size < 1:
        raise ValueError("chunk_size debe ser mayor que cero.")

    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    database_path = (
        processed_dir / f".stage_aggregation_{uuid4().hex}.sqlite"
    )
    connection = _create_aggregation_database(database_path)

    input_records = 0
    total_expanded_boardings = 0.0
    missing_service_records = 0
    missing_stop_records = 0
    unusable_records = 0
    mode_records: Counter[str] = Counter()
    day_type_records: Counter[str] = Counter()
    service_dates: set[str] = set()
    periods: set[str] = set()
    try:
        for path in paths:
            file_records = 0
            try:
                header = pd.read_csv(
                    path,
                    sep="|",
                    compression="gzip",
                    nrows=0,
                    encoding="utf-8-sig",
                )
            except (OSError, UnicodeError, ValueError) as exc:
                raise StageValidationError(
                    f"No se pudo leer {path.name}: {exc}"
                ) from exc
            missing_columns = sorted(set(SOURCE_COLUMNS) - set(header.columns))
            if missing_columns:
                raise StageValidationError(
                    f"{path.name}: faltan columnas requeridas: "
                    + ", ".join(missing_columns)
                )

            reader = pd.read_csv(
                path,
                sep="|",
                compression="gzip",
                usecols=SOURCE_COLUMNS,
                dtype="string",
                na_values=["-"],
                keep_default_na=True,
                chunksize=chunk_size,
                encoding="utf-8-sig",
            )
            for chunk in reader:
                grouped, stats = _aggregate_chunk(
                    chunk,
                    source_name=path.name,
                )
                _upsert_aggregation(connection, grouped)
                input_records += int(stats["input_records"])
                file_records += int(stats["input_records"])
                total_expanded_boardings += float(
                    stats["expanded_boardings"]
                )
                missing_service_records += int(
                    stats["missing_service_records"]
                )
                missing_stop_records += int(stats["missing_stop_records"])
                unusable_records += int(
                    stats["unusable_route_assignment_records"]
                )
                mode_records.update(stats["mode_records"])
                day_type_records.update(stats["day_type_records"])
                service_dates.update(stats["service_dates"])
                periods.update(stats["periods"])
            if progress_callback is not None:
                progress_callback(path, file_records, input_records)

        if len(periods) != 1:
            raise StageValidationError(
                "Los archivos deben pertenecer a un único período; "
                f"se encontraron: {', '.join(sorted(periods)) or 'ninguno'}."
            )
        period = next(iter(periods))
        output_path = (
            processed_dir
            / f"stage_boardings_{period.replace('-', '_')}.parquet"
        )
        output_rows = _write_aggregation_parquet(connection, output_path)
    finally:
        connection.close()
        database_path.unlink(missing_ok=True)

    source_sha256 = {path.name: _sha256_file(path) for path in paths}
    report_path = (
        reports_dir
        / f"stage_quality_report_{period.replace('-', '_')}.json"
    )
    result = StageIngestionResult(
        source_paths=[str(path) for path in paths],
        source_sha256=source_sha256,
        output_path=str(output_path),
        report_path=str(report_path),
        period=period,
        service_dates=sorted(service_dates),
        input_records=input_records,
        output_rows=output_rows,
        total_expanded_boardings=round(total_expanded_boardings, 4),
        missing_service_records=missing_service_records,
        missing_stop_records=missing_stop_records,
        unusable_route_assignment_records=unusable_records,
        mode_records=dict(sorted(mode_records.items())),
        day_type_records=dict(sorted(day_type_records.items())),
        sensitive_columns_persisted=[],
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
