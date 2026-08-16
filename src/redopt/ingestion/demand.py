from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from collections import Counter
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from datetime import datetime, time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from openpyxl import load_workbook

from redopt.artifacts import PeriodScope
from redopt.utils import read_gtfs_csv

SOURCE_COLUMNS = [
    "Tipo_dia",
    "Modo",
    "Paradero",
    "Paradero Usuario",
    "Comuna",
    "Media_hora",
    "Subidas_Promedio",
]
REQUIRED_VALUE_COLUMNS = {
    "Tipo_dia",
    "Modo",
    "Media_hora",
    "Subidas_Promedio",
}
VALID_DAY_TYPES = {"LABORAL", "SABADO", "DOMINGO", "FESTIVO"}
VALID_MODES = {"BUS", "METRO", "TREN"}

OUTPUT_SCHEMA = pa.schema(
    [
        ("period", pa.string()),
        ("day_type", pa.string()),
        ("mode", pa.string()),
        ("stop_internal_id", pa.string()),
        ("stop_id", pa.string()),
        ("commune", pa.string()),
        ("time_slot", pa.string()),
        ("half_hour_index", pa.int8()),
        ("average_boardings", pa.float64()),
        ("matched_to_gtfs", pa.bool_()),
        ("matched_to_current_gtfs", pa.bool_()),
        ("gtfs_match_status", pa.string()),
        ("gtfs_reference", pa.string()),
    ]
)


class DemandValidationError(ValueError):
    """Indica que el archivo de demanda no cumple el contrato esperado."""


@dataclass(frozen=True)
class DemandIngestionResult:
    source_path: str
    source_sha256: str
    source_size_bytes: int
    output_path: str
    report_path: str
    sheet_name: str
    period: str
    rows: int
    total_average_boardings: float
    duplicate_natural_keys: int
    bus_rows: int
    bus_matched_rows: int
    bus_row_coverage_pct: float
    bus_demand_coverage_pct: float
    bus_current_rows: int
    bus_current_row_coverage_pct: float
    bus_current_demand_coverage_pct: float
    bus_historical_rows: int
    bus_unassigned_rows: int
    bus_unmatched_rows: int
    historical_gtfs_references: list[str]
    parquet_size_mb: float


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1_048_576), b""):
            digest.update(chunk)
    return digest.hexdigest().upper()


def _clean_text(value: object) -> str | None:
    if value is None:
        return None
    cleaned = str(value).strip()
    return cleaned or None


def _normalize_category(value: object) -> str | None:
    cleaned = _clean_text(value)
    if cleaned is None:
        return None
    decomposed = unicodedata.normalize("NFKD", cleaned)
    without_accents = "".join(
        character
        for character in decomposed
        if not unicodedata.combining(character)
    )
    normalized = without_accents.upper()
    if normalized == "METROTREN":
        return "TREN"
    return normalized


def _normalize_time_slot(value: object) -> tuple[str, int]:
    parsed: time
    if isinstance(value, time):
        parsed = value
    elif isinstance(value, datetime):
        parsed = value.time()
    else:
        cleaned = _clean_text(value)
        if cleaned is None:
            raise DemandValidationError("Media_hora contiene un valor vacío.")
        parsed = datetime.strptime(cleaned, "%H:%M:%S").time()

    if parsed.minute not in {0, 30} or parsed.second != 0:
        raise DemandValidationError(
            f"Media_hora no corresponde a media hora: {parsed}."
        )
    return parsed.strftime("%H:%M:%S"), parsed.hour * 2 + parsed.minute // 30


def _select_data_sheet(sheet_names: list[str]) -> tuple[str, str]:
    candidates: list[tuple[str, str]] = []
    for sheet_name in sheet_names:
        match = re.fullmatch(
            r"SUBIDAS_(\d{4})_(\d{2})",
            sheet_name.strip(),
            flags=re.IGNORECASE,
        )
        if match:
            candidates.append(
                (sheet_name, f"{match.group(1)}-{match.group(2)}")
            )
    if len(candidates) != 1:
        raise DemandValidationError(
            "Se esperaba exactamente una hoja SUBIDAS_AAAA_MM; "
            f"se encontraron {len(candidates)}."
        )
    return candidates[0]


def _read_gtfs_stop_ids(path: Path) -> set[str]:
    stops = read_gtfs_csv(path)
    return {
        str(value).strip().casefold()
        for value in stops["stop_id"].dropna()
        if str(value).strip()
    }


def _historical_stop_references(
    paths: list[Path],
) -> dict[str, str]:
    references: dict[str, str] = {}
    for path in sorted(
        paths,
        key=lambda candidate: candidate.parent.name,
        reverse=True,
    ):
        reference_name = path.parent.name
        for stop_id in _read_gtfs_stop_ids(path):
            references.setdefault(stop_id, reference_name)
    return references


def _resolve_gtfs_match(
    mode: str,
    stop_id: str | None,
    current_stop_ids: set[str],
    historical_references: dict[str, str],
) -> tuple[bool, bool, str, str | None]:
    if mode != "BUS":
        return False, False, "NOT_APPLICABLE", None
    normalized_stop_id = stop_id.casefold() if stop_id else None
    if normalized_stop_id is None or normalized_stop_id.startswith("sin_"):
        return False, False, "UNASSIGNED", None
    if normalized_stop_id in current_stop_ids:
        return True, True, "CURRENT", "CURRENT"
    historical_reference = historical_references.get(normalized_stop_id)
    if historical_reference is not None:
        return True, False, "HISTORICAL", historical_reference
    return False, False, "UNMATCHED", None


def _iter_chunks(
    rows: Iterator[tuple[object, ...]],
    headers: list[str],
    period: str,
    current_gtfs_stop_ids: set[str],
    historical_gtfs_references: dict[str, str],
    chunk_size: int,
    counters: Counter[str],
    unique_keys: set[int],
) -> Iterator[list[dict[str, object]]]:
    chunk: list[dict[str, object]] = []
    for row_number, values in enumerate(rows, start=2):
        record = dict(zip(headers, values, strict=True))

        for column in REQUIRED_VALUE_COLUMNS:
            if _clean_text(record[column]) is None:
                raise DemandValidationError(
                    f"{column} está vacío en la fila {row_number}."
                )

        day_type = _normalize_category(record["Tipo_dia"])
        mode = _normalize_category(record["Modo"])
        if day_type not in VALID_DAY_TYPES:
            raise DemandValidationError(
                f"Tipo_dia inválido en fila {row_number}: {day_type}."
            )
        if mode not in VALID_MODES:
            raise DemandValidationError(
                f"Modo inválido en fila {row_number}: {mode}."
            )

        time_slot, half_hour_index = _normalize_time_slot(
            record["Media_hora"]
        )
        try:
            average_boardings = float(record["Subidas_Promedio"])
        except (TypeError, ValueError) as exc:
            raise DemandValidationError(
                "Subidas_Promedio no es numérico en la fila "
                f"{row_number}: {record['Subidas_Promedio']}."
            ) from exc
        if average_boardings < 0:
            raise DemandValidationError(
                "Subidas_Promedio es negativo en la fila "
                f"{row_number}: {average_boardings}."
            )

        stop_internal_id = _clean_text(record["Paradero"])
        stop_id = _clean_text(record["Paradero Usuario"])
        commune = _clean_text(record["Comuna"])
        (
            matched_to_gtfs,
            matched_to_current_gtfs,
            gtfs_match_status,
            gtfs_reference,
        ) = _resolve_gtfs_match(
            mode,
            stop_id,
            current_gtfs_stop_ids,
            historical_gtfs_references,
        )

        natural_key = "\x1f".join(
            [
                day_type,
                mode,
                stop_internal_id or "",
                stop_id or "",
                commune or "",
                time_slot,
            ]
        )
        key_hash = int.from_bytes(
            hashlib.blake2b(
                natural_key.encode("utf-8"),
                digest_size=8,
            ).digest()
        )
        if key_hash in unique_keys:
            counters["duplicate_natural_keys"] += 1
        else:
            unique_keys.add(key_hash)

        counters["rows"] += 1
        counters["total_boardings_micros"] += round(
            average_boardings * 1_000_000
        )
        counters[f"day_type::{day_type}"] += 1
        counters[f"mode::{mode}"] += 1
        if mode == "BUS":
            counters["bus_rows"] += 1
            counters["bus_boardings_micros"] += round(
                average_boardings * 1_000_000
            )
            counters[f"bus_status_rows::{gtfs_match_status}"] += 1
            counters[
                f"bus_status_boardings_micros::{gtfs_match_status}"
            ] += round(average_boardings * 1_000_000)
            if matched_to_gtfs:
                counters["bus_matched_rows"] += 1
                counters["bus_matched_boardings_micros"] += round(
                    average_boardings * 1_000_000
                )
            if matched_to_current_gtfs:
                counters["bus_current_rows"] += 1
                counters["bus_current_boardings_micros"] += round(
                    average_boardings * 1_000_000
                )

        chunk.append(
            {
                "period": period,
                "day_type": day_type,
                "mode": mode,
                "stop_internal_id": stop_internal_id,
                "stop_id": stop_id,
                "commune": commune,
                "time_slot": time_slot,
                "half_hour_index": half_hour_index,
                "average_boardings": average_boardings,
                "matched_to_gtfs": matched_to_gtfs,
                "matched_to_current_gtfs": matched_to_current_gtfs,
                "gtfs_match_status": gtfs_match_status,
                "gtfs_reference": gtfs_reference,
            }
        )
        if len(chunk) >= chunk_size:
            yield chunk
            chunk = []

    if chunk:
        yield chunk


def ingest_demand_workbook(
    source_path: Path,
    gtfs_stops_path: Path,
    processed_dir: Path,
    reports_dir: Path,
    *,
    historical_gtfs_stops_paths: list[Path] | None = None,
    chunk_size: int = 50_000,
) -> DemandIngestionResult:
    """Valida y convierte la matriz oficial de subidas a Parquet."""
    if chunk_size < 1:
        raise ValueError("chunk_size debe ser mayor que cero.")
    if not source_path.exists():
        raise FileNotFoundError(source_path)
    if not gtfs_stops_path.exists():
        raise FileNotFoundError(gtfs_stops_path)

    current_gtfs_stop_ids = _read_gtfs_stop_ids(gtfs_stops_path)
    historical_paths = historical_gtfs_stops_paths or []
    missing_historical_paths = [
        path for path in historical_paths if not path.exists()
    ]
    if missing_historical_paths:
        raise FileNotFoundError(missing_historical_paths[0])
    historical_references = _historical_stop_references(historical_paths)

    workbook = load_workbook(
        source_path,
        read_only=True,
        data_only=True,
    )
    try:
        sheet_name, period = _select_data_sheet(workbook.sheetnames)
        worksheet = workbook[sheet_name]
        rows = worksheet.iter_rows(values_only=True)
        headers = [_clean_text(value) or "" for value in next(rows)]
        if headers != SOURCE_COLUMNS:
            raise DemandValidationError(
                "Columnas inesperadas en la hoja de subidas. "
                f"Esperadas: {SOURCE_COLUMNS}. Recibidas: {headers}."
            )
    except Exception:
        workbook.close()
        raise

    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    output_path = PeriodScope(period).path(
        processed_dir, "demand_boardings", ".parquet"
    )
    temporary_path = output_path.with_suffix(".tmp.parquet")
    report_path = reports_dir / "demand_quality_report.json"

    counters: Counter[str] = Counter()
    unique_keys: set[int] = set()
    writer: pq.ParquetWriter | None = None
    try:
        writer = pq.ParquetWriter(
            temporary_path,
            OUTPUT_SCHEMA,
            compression="zstd",
        )
        for chunk in _iter_chunks(
            rows,
            headers,
            period,
            current_gtfs_stop_ids,
            historical_references,
            chunk_size,
            counters,
            unique_keys,
        ):
            table = pa.Table.from_pylist(chunk, schema=OUTPUT_SCHEMA)
            writer.write_table(table)
    except Exception:
        if writer is not None:
            writer.close()
        temporary_path.unlink(missing_ok=True)
        raise
    else:
        writer.close()
    finally:
        workbook.close()

    if counters["rows"] == 0:
        temporary_path.unlink(missing_ok=True)
        raise DemandValidationError("La hoja de subidas no contiene datos.")
    if counters["duplicate_natural_keys"]:
        temporary_path.unlink(missing_ok=True)
        raise DemandValidationError(
            "Se encontraron "
            f"{counters['duplicate_natural_keys']} claves naturales "
            "duplicadas."
        )

    temporary_path.replace(output_path)
    total_boardings = counters["total_boardings_micros"] / 1_000_000
    bus_boardings = counters["bus_boardings_micros"] / 1_000_000
    bus_matched_boardings = (
        counters["bus_matched_boardings_micros"] / 1_000_000
    )
    bus_current_boardings = (
        counters["bus_current_boardings_micros"] / 1_000_000
    )
    bus_row_coverage = (
        counters["bus_matched_rows"] / counters["bus_rows"] * 100
        if counters["bus_rows"]
        else 0.0
    )
    bus_demand_coverage = (
        bus_matched_boardings / bus_boardings * 100
        if bus_boardings
        else 0.0
    )
    bus_current_row_coverage = (
        counters["bus_current_rows"] / counters["bus_rows"] * 100
        if counters["bus_rows"]
        else 0.0
    )
    bus_current_demand_coverage = (
        bus_current_boardings / bus_boardings * 100
        if bus_boardings
        else 0.0
    )

    result = DemandIngestionResult(
        source_path=str(source_path.resolve()),
        source_sha256=_sha256_file(source_path),
        source_size_bytes=source_path.stat().st_size,
        output_path=str(output_path.resolve()),
        report_path=str(report_path.resolve()),
        sheet_name=sheet_name,
        period=period,
        rows=counters["rows"],
        total_average_boardings=round(total_boardings, 4),
        duplicate_natural_keys=counters["duplicate_natural_keys"],
        bus_rows=counters["bus_rows"],
        bus_matched_rows=counters["bus_matched_rows"],
        bus_row_coverage_pct=round(bus_row_coverage, 4),
        bus_demand_coverage_pct=round(bus_demand_coverage, 4),
        bus_current_rows=counters["bus_current_rows"],
        bus_current_row_coverage_pct=round(
            bus_current_row_coverage,
            4,
        ),
        bus_current_demand_coverage_pct=round(
            bus_current_demand_coverage,
            4,
        ),
        bus_historical_rows=counters["bus_status_rows::HISTORICAL"],
        bus_unassigned_rows=counters["bus_status_rows::UNASSIGNED"],
        bus_unmatched_rows=counters["bus_status_rows::UNMATCHED"],
        historical_gtfs_references=sorted(
            {path.parent.name for path in historical_paths},
            reverse=True,
        ),
        parquet_size_mb=round(output_path.stat().st_size / 1_048_576, 4),
    )
    report = {
        **asdict(result),
        "source_columns": SOURCE_COLUMNS,
        "day_type_rows": {
            key.removeprefix("day_type::"): value
            for key, value in counters.items()
            if key.startswith("day_type::")
        },
        "mode_rows": {
            key.removeprefix("mode::"): value
            for key, value in counters.items()
            if key.startswith("mode::")
        },
        "bus_match_status_rows": {
            key.removeprefix("bus_status_rows::"): value
            for key, value in counters.items()
            if key.startswith("bus_status_rows::")
        },
        "gtfs_sources": {
            "current": str(gtfs_stops_path.resolve()),
            "historical": [
                str(path.resolve()) for path in historical_paths
            ],
        },
    }
    report_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
