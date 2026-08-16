from __future__ import annotations

import json
import sqlite3
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from uuid import uuid4

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from redopt.ingestion.stages import (
    HALF_HOUR_PATTERN,
    STAGE_FILENAME_PATTERN,
    VALID_DAY_TYPES,
    _sha256_file,
)
from redopt.utils import normalise_token

OD_SOURCE_COLUMNS = [
    "tipo_dia",
    "tipo_transporte",
    "fExpansionServicioPeriodoTS",
    "tiene_bajada",
    "tiempo_subida",
    "tiempo_bajada",
    "media_hora_subida",
    "media_hora_bajada",
    "servicio_subida",
    "servicio_bajada",
    "parada_subida",
    "parada_bajada",
]
OD_SQL_DIMENSIONS = [
    "period",
    "service_date",
    "day_type",
    "mode",
    "technical_service_code",
    "boarding_stop_id",
    "alighting_stop_id",
    "boarding_time_slot",
    "boarding_half_hour_index",
]
OD_OUTPUT_SCHEMA = pa.schema(
    [
        ("period", pa.string()),
        ("service_date", pa.string()),
        ("day_type", pa.string()),
        ("mode", pa.string()),
        ("technical_service_code", pa.string()),
        ("boarding_stop_id", pa.string()),
        ("alighting_stop_id", pa.string()),
        ("boarding_time_slot", pa.string()),
        ("boarding_half_hour_index", pa.int8()),
        ("observed_stage_records", pa.int64()),
        ("expanded_passenger_trips", pa.float64()),
    ]
)


class StageOdValidationError(ValueError):
    """Indica que las etapas OD no cumplen el contrato de calidad."""


@dataclass(frozen=True)
class StageOdResult:
    source_paths: list[str]
    source_sha256: dict[str, str]
    output_path: str
    report_path: str
    period: str
    service_dates: list[str]
    input_records: int
    bus_zp_records: int
    bus_zp_expanded_boardings: float
    complete_alighting_records: int
    complete_alighting_expanded_boardings: float
    incomplete_flagged_alighting_records: int
    same_service_records: int
    same_service_expanded_boardings: float
    strict_usable_records: int
    strict_usable_expanded_passenger_trips: float
    complete_alighting_demand_coverage_pct: float
    strict_demand_coverage_pct: float
    positive_demand_without_alighting_records: int
    different_service_records: int
    same_stop_records: int
    output_rows: int
    sensitive_columns_persisted: list[str]


def _pct(numerator: float, denominator: float) -> float:
    return 100.0 if denominator == 0 else numerator / denominator * 100


def _clean_optional(series: pd.Series) -> pd.Series:
    selected = series.astype("string").str.strip()
    return selected.mask(selected.isin({"", "-"}))


def _create_database(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(path)
    connection.execute("PRAGMA journal_mode=OFF")
    connection.execute("PRAGMA synchronous=OFF")
    connection.execute("PRAGMA temp_store=FILE")
    connection.execute("PRAGMA cache_size=-262144")
    connection.execute("PRAGMA locking_mode=EXCLUSIVE")
    dimensions_sql = ",\n".join(
        (
            f"{column} INTEGER NOT NULL"
            if column == "boarding_half_hour_index"
            else f"{column} TEXT NOT NULL"
        )
        for column in OD_SQL_DIMENSIONS
    )
    connection.execute(
        f"""
        CREATE TABLE od_aggregation (
            {dimensions_sql},
            observed_stage_records INTEGER NOT NULL,
            expanded_passenger_trips REAL NOT NULL,
            PRIMARY KEY ({", ".join(OD_SQL_DIMENSIONS)})
        ) WITHOUT ROWID
        """
    )
    return connection


def _prepare_od_chunk(
    chunk: pd.DataFrame,
    *,
    source_name: str,
) -> tuple[pd.DataFrame, dict[str, object]]:
    frame = chunk.copy()
    frame["day_type"] = frame["tipo_dia"].map(normalise_token)
    frame["mode"] = frame["tipo_transporte"].map(normalise_token)
    invalid_days = sorted(set(frame["day_type"]) - VALID_DAY_TYPES)
    if invalid_days:
        raise StageOdValidationError(
            f"{source_name}: tipos de día inesperados: "
            + ", ".join(invalid_days)
        )

    expansion = pd.to_numeric(
        frame["fExpansionServicioPeriodoTS"],
        errors="coerce",
    )
    if expansion.isna().any():
        raise StageOdValidationError(
            f"{source_name}: hay {int(expansion.isna().sum())} factores "
            "de expansión no numéricos."
        )
    if expansion.lt(0).any():
        raise StageOdValidationError(
            f"{source_name}: hay {int(expansion.lt(0).sum())} factores "
            "de expansión negativos."
        )

    boarding_time = pd.to_datetime(
        frame["tiempo_subida"],
        format="%Y-%m-%d %H:%M:%S",
        errors="coerce",
    )
    if boarding_time.isna().any():
        raise StageOdValidationError(
            f"{source_name}: hay {int(boarding_time.isna().sum())} "
            "fechas de subida inválidas."
        )
    service_date = boarding_time.dt.strftime("%Y-%m-%d")
    filename_match = STAGE_FILENAME_PATTERN.search(source_name)
    if filename_match is not None:
        expected_date = filename_match.group("date")
        unexpected = sorted(
            set(service_date.loc[service_date.ne(expected_date)])
        )
        if unexpected:
            raise StageOdValidationError(
                f"{source_name}: contiene fechas distintas de "
                f"{expected_date}: {', '.join(unexpected)}"
            )

    boarding_slot = _clean_optional(frame["media_hora_subida"])
    valid_boarding_slot = boarding_slot.str.fullmatch(
        HALF_HOUR_PATTERN,
        na=False,
    )
    if not valid_boarding_slot.all():
        raise StageOdValidationError(
            f"{source_name}: hay "
            f"{int((~valid_boarding_slot).sum())} medias horas de subida "
            "inválidas."
        )

    alighting_flag = _clean_optional(frame["tiene_bajada"])
    invalid_flags = sorted(
        set(alighting_flag.dropna()) - {"0", "1"}
    )
    if invalid_flags:
        raise StageOdValidationError(
            f"{source_name}: valores inesperados en tiene_bajada: "
            + ", ".join(invalid_flags)
        )
    has_alighting = alighting_flag.eq("1")
    alighting_service = _clean_optional(frame["servicio_bajada"])
    alighting_stop = _clean_optional(frame["parada_bajada"])
    alighting_slot = _clean_optional(frame["media_hora_bajada"])
    alighting_time = pd.to_datetime(
        _clean_optional(frame["tiempo_bajada"]),
        format="%Y-%m-%d %H:%M:%S",
        errors="coerce",
    )
    complete_alighting = (
        has_alighting
        & alighting_service.notna()
        & alighting_stop.notna()
        & alighting_slot.notna()
        & alighting_time.notna()
    )
    incomplete_flagged = has_alighting & ~complete_alighting
    valid_alighting_slot = alighting_slot.str.fullmatch(
        HALF_HOUR_PATTERN,
        na=False,
    )
    invalid_alighting_slot = (
        complete_alighting & ~valid_alighting_slot
    )
    if invalid_alighting_slot.any():
        raise StageOdValidationError(
            f"{source_name}: hay "
            f"{int(invalid_alighting_slot.sum())} medias horas de bajada "
            "inválidas."
        )
    negative_time = complete_alighting & alighting_time.lt(boarding_time)
    if negative_time.any():
        raise StageOdValidationError(
            f"{source_name}: hay {int(negative_time.sum())} bajadas "
            "anteriores a la subida."
        )

    boarding_service = _clean_optional(frame["servicio_subida"])
    boarding_stop = _clean_optional(frame["parada_subida"])
    bus_zp = frame["mode"].isin(["BUS", "ZP"])
    same_service = (
        complete_alighting
        & boarding_service.notna()
        & boarding_service.eq(alighting_service)
    )
    same_stop = (
        complete_alighting
        & boarding_stop.notna()
        & boarding_stop.eq(alighting_stop)
    )
    strict_usable = (
        bus_zp
        & same_service
        & boarding_stop.notna()
        & ~same_stop
    )
    selected = pd.DataFrame(
        {
            "period": service_date.loc[strict_usable].str.slice(0, 7),
            "service_date": service_date.loc[strict_usable],
            "day_type": frame.loc[strict_usable, "day_type"],
            "mode": frame.loc[strict_usable, "mode"],
            "technical_service_code": boarding_service.loc[strict_usable],
            "boarding_stop_id": boarding_stop.loc[strict_usable],
            "alighting_stop_id": alighting_stop.loc[strict_usable],
            "boarding_time_slot": boarding_slot.loc[strict_usable],
            "expanded_passenger_trips": expansion.loc[
                strict_usable
            ].astype("float64"),
        }
    )
    selected["boarding_half_hour_index"] = (
        selected["boarding_time_slot"].str.slice(0, 2).astype("int16") * 2
        + selected["boarding_time_slot"]
        .str.slice(3, 5)
        .astype("int16")
        .floordiv(30)
    )
    grouped = (
        selected.groupby(
            OD_SQL_DIMENSIONS,
            as_index=False,
            dropna=False,
        )
        .agg(
            observed_stage_records=("expanded_passenger_trips", "size"),
            expanded_passenger_trips=(
                "expanded_passenger_trips",
                "sum",
            ),
        )
        .reset_index(drop=True)
    )

    bus_expansion = expansion.where(bus_zp, 0.0)
    complete_bus = bus_zp & complete_alighting
    same_service_bus = bus_zp & same_service
    stats: dict[str, object] = {
        "input_records": len(frame),
        "bus_zp_records": int(bus_zp.sum()),
        "bus_zp_expanded_boardings": float(bus_expansion.sum()),
        "complete_alighting_records": int(complete_bus.sum()),
        "incomplete_flagged_alighting_records": int(
            (bus_zp & incomplete_flagged).sum()
        ),
        "complete_alighting_expanded_boardings": float(
            expansion.loc[complete_bus].sum()
        ),
        "same_service_records": int(same_service_bus.sum()),
        "same_service_expanded_boardings": float(
            expansion.loc[same_service_bus].sum()
        ),
        "strict_usable_records": int(strict_usable.sum()),
        "strict_usable_expanded_passenger_trips": float(
            expansion.loc[strict_usable].sum()
        ),
        "positive_demand_without_alighting_records": int(
            (bus_zp & ~has_alighting & expansion.gt(0)).sum()
        ),
        "different_service_records": int(
            (bus_zp & complete_alighting & ~same_service).sum()
        ),
        "same_stop_records": int((bus_zp & same_stop).sum()),
        "service_dates": set(service_date),
        "periods": set(service_date.str.slice(0, 7)),
    }
    return grouped, stats


def _upsert(connection: sqlite3.Connection, frame: pd.DataFrame) -> None:
    if frame.empty:
        return
    columns = [
        *OD_SQL_DIMENSIONS,
        "observed_stage_records",
        "expanded_passenger_trips",
    ]
    placeholders = ", ".join("?" for _ in columns)
    connection.executemany(
        f"""
        INSERT INTO od_aggregation ({", ".join(columns)})
        VALUES ({placeholders})
        ON CONFLICT ({", ".join(OD_SQL_DIMENSIONS)}) DO UPDATE SET
            observed_stage_records =
                observed_stage_records + excluded.observed_stage_records,
            expanded_passenger_trips =
                expanded_passenger_trips + excluded.expanded_passenger_trips
        """,
        frame.loc[:, columns].itertuples(index=False, name=None),
    )
    connection.commit()


def _write_parquet(
    connection: sqlite3.Connection,
    output_path: Path,
) -> int:
    temporary_path = output_path.with_suffix(".parquet.part")
    temporary_path.unlink(missing_ok=True)
    columns = [
        *OD_SQL_DIMENSIONS,
        "observed_stage_records",
        "expanded_passenger_trips",
    ]
    cursor = connection.execute(
        f"""
        SELECT {", ".join(columns)}
        FROM od_aggregation
        ORDER BY service_date, technical_service_code,
                 boarding_half_hour_index, boarding_stop_id,
                 alighting_stop_id
        """
    )
    writer: pq.ParquetWriter | None = None
    output_rows = 0
    try:
        while True:
            rows = cursor.fetchmany(100_000)
            if not rows:
                break
            table = pa.Table.from_pylist(
                [dict(zip(columns, row, strict=True)) for row in rows],
                schema=OD_OUTPUT_SCHEMA,
            )
            if writer is None:
                writer = pq.ParquetWriter(
                    temporary_path,
                    OD_OUTPUT_SCHEMA,
                    compression="zstd",
                )
            writer.write_table(table)
            output_rows += len(rows)
    finally:
        if writer is not None:
            writer.close()
    if output_rows == 0:
        temporary_path.unlink(missing_ok=True)
        raise StageOdValidationError(
            "La fuente no contiene pares OD estrictamente utilizables."
        )
    temporary_path.replace(output_path)
    return output_rows


def aggregate_stage_od_files(
    source_paths: Sequence[Path],
    processed_dir: Path,
    reports_dir: Path,
    *,
    chunk_size: int = 250_000,
    progress_callback: (
        Callable[[Path, int, int], None] | None
    ) = None,
) -> StageOdResult:
    """Agrega pares origen-destino sin leer identificadores de tarjetas."""
    paths = list(
        dict.fromkeys(Path(path).resolve() for path in source_paths)
    )
    if not paths:
        raise StageOdValidationError("No se indicaron archivos de etapas.")
    missing_paths = [str(path) for path in paths if not path.exists()]
    if missing_paths:
        raise StageOdValidationError(
            "No existen estos archivos: " + ", ".join(missing_paths)
        )
    if chunk_size < 1:
        raise ValueError("chunk_size debe ser mayor que cero.")

    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    database_path = processed_dir / f".stage_od_{uuid4().hex}.sqlite"
    connection = _create_database(database_path)
    counters: Counter[str] = Counter()
    totals: Counter[str] = Counter()
    service_dates: set[str] = set()
    periods: set[str] = set()
    try:
        for path in paths:
            header = pd.read_csv(
                path,
                sep="|",
                compression="gzip",
                nrows=0,
                encoding="utf-8-sig",
            )
            missing_columns = sorted(
                set(OD_SOURCE_COLUMNS) - set(header.columns)
            )
            if missing_columns:
                raise StageOdValidationError(
                    f"{path.name}: faltan columnas requeridas: "
                    + ", ".join(missing_columns)
                )
            file_records = 0
            reader = pd.read_csv(
                path,
                sep="|",
                compression="gzip",
                usecols=OD_SOURCE_COLUMNS,
                dtype="string",
                na_values=["-"],
                keep_default_na=True,
                chunksize=chunk_size,
                encoding="utf-8-sig",
            )
            for chunk in reader:
                grouped, stats = _prepare_od_chunk(
                    chunk,
                    source_name=path.name,
                )
                _upsert(connection, grouped)
                for key in (
                    "input_records",
                    "bus_zp_records",
                    "complete_alighting_records",
                    "incomplete_flagged_alighting_records",
                    "same_service_records",
                    "strict_usable_records",
                    "positive_demand_without_alighting_records",
                    "different_service_records",
                    "same_stop_records",
                ):
                    counters[key] += int(stats[key])
                for key in (
                    "bus_zp_expanded_boardings",
                    "complete_alighting_expanded_boardings",
                    "same_service_expanded_boardings",
                    "strict_usable_expanded_passenger_trips",
                ):
                    totals[key] += float(stats[key])
                file_records += int(stats["input_records"])
                service_dates.update(stats["service_dates"])
                periods.update(stats["periods"])
            if progress_callback is not None:
                progress_callback(
                    path,
                    file_records,
                    counters["input_records"],
                )

        if len(periods) != 1:
            raise StageOdValidationError(
                "Los archivos deben pertenecer a un único período; "
                f"se encontraron: {', '.join(sorted(periods)) or 'ninguno'}."
            )
        period = next(iter(periods))
        output_path = (
            processed_dir
            / f"stage_od_{period.replace('-', '_')}.parquet"
        )
        output_rows = _write_parquet(connection, output_path)
    finally:
        connection.close()
        database_path.unlink(missing_ok=True)

    report_path = (
        reports_dir
        / f"stage_od_quality_{period.replace('-', '_')}.json"
    )
    bus_boardings = float(totals["bus_zp_expanded_boardings"])
    result = StageOdResult(
        source_paths=[str(path) for path in paths],
        source_sha256={path.name: _sha256_file(path) for path in paths},
        output_path=str(output_path),
        report_path=str(report_path),
        period=period,
        service_dates=sorted(service_dates),
        input_records=int(counters["input_records"]),
        bus_zp_records=int(counters["bus_zp_records"]),
        bus_zp_expanded_boardings=round(bus_boardings, 4),
        complete_alighting_records=int(
            counters["complete_alighting_records"]
        ),
        complete_alighting_expanded_boardings=round(
            float(totals["complete_alighting_expanded_boardings"]),
            4,
        ),
        incomplete_flagged_alighting_records=int(
            counters["incomplete_flagged_alighting_records"]
        ),
        same_service_records=int(counters["same_service_records"]),
        same_service_expanded_boardings=round(
            float(totals["same_service_expanded_boardings"]),
            4,
        ),
        strict_usable_records=int(counters["strict_usable_records"]),
        strict_usable_expanded_passenger_trips=round(
            float(totals["strict_usable_expanded_passenger_trips"]),
            4,
        ),
        complete_alighting_demand_coverage_pct=round(
            _pct(
                float(totals["complete_alighting_expanded_boardings"]),
                bus_boardings,
            ),
            4,
        ),
        strict_demand_coverage_pct=round(
            _pct(
                float(
                    totals["strict_usable_expanded_passenger_trips"]
                ),
                bus_boardings,
            ),
            4,
        ),
        positive_demand_without_alighting_records=int(
            counters["positive_demand_without_alighting_records"]
        ),
        different_service_records=int(
            counters["different_service_records"]
        ),
        same_stop_records=int(counters["same_stop_records"]),
        output_rows=output_rows,
        sensitive_columns_persisted=[],
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
