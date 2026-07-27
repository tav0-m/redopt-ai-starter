from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import date, datetime, time
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from redopt.processing.service_crosswalk import (
    _clean_excel_code,
    _normalise_token,
    _select_snapshot,
    _sha256_file,
)

METRIC_PREFIXES = {
    "Frec": "scheduled_frequency_buses_per_hour",
    "Cap": "scheduled_capacity_places_per_hour",
    "Sal": "scheduled_departures",
    "Dist": "average_distance_km",
}
KEY_COLUMNS = [
    "business_unit",
    "ts_code",
    "route_id",
    "direction_code",
    "direction_id",
    "service_type",
    "day_type",
    "period_code",
    "period_order",
    "start_time",
    "end_time",
    "start_minute",
    "end_minute_exclusive",
    "duration_hours",
]

OPERATIONAL_SUPPLY_SCHEMA = pa.schema(
    [
        ("reference_date", pa.string()),
        ("snapshot_sheet", pa.string()),
        ("snapshot_valid_from", pa.string()),
        ("snapshot_valid_to", pa.string()),
        ("business_unit", pa.string()),
        ("ts_code", pa.string()),
        ("route_id", pa.string()),
        ("direction_code", pa.string()),
        ("direction_id", pa.int8()),
        ("service_type", pa.string()),
        ("day_type", pa.string()),
        ("period_code", pa.string()),
        ("period_order", pa.int8()),
        ("start_time", pa.string()),
        ("end_time", pa.string()),
        ("start_minute", pa.int16()),
        ("end_minute_exclusive", pa.int16()),
        ("duration_hours", pa.float64()),
        ("scheduled_frequency_buses_per_hour", pa.float64()),
        ("scheduled_capacity_places_per_hour", pa.float64()),
        ("scheduled_departures", pa.float64()),
        ("average_distance_km", pa.float64()),
        ("capacity_places_per_period", pa.float64()),
        ("estimated_bus_capacity_places", pa.float64()),
        ("scheduled_vehicle_km", pa.float64()),
        ("departure_balance_error", pa.float64()),
        ("active_service", pa.bool_()),
        ("matched_to_current_gtfs", pa.bool_()),
        ("direction_in_current_gtfs", pa.bool_()),
    ]
)


class OperationalSupplyError(ValueError):
    """Indica que la oferta programada no puede procesarse con seguridad."""


@dataclass(frozen=True)
class OperationalSupplyResult:
    source_path: str
    source_sha256: str
    output_path: str
    report_path: str
    reference_date: str
    snapshot_sheet: str
    snapshot_valid_from: str
    snapshot_valid_to: str
    output_rows: int
    active_rows: int
    unique_routes: int
    unique_route_directions: int
    unique_technical_services: int
    by_day_type: list[dict[str, object]]
    maximum_departure_balance_error: float
    departure_balance_mismatches: int
    active_gtfs_route_coverage_pct: float
    active_gtfs_direction_coverage_pct: float


def _minutes(value: object, *, label: str) -> int:
    if isinstance(value, pd.Timestamp):
        selected = value.time()
    elif isinstance(value, datetime):
        selected = value.time()
    elif isinstance(value, time):
        selected = value
    else:
        parsed = pd.to_datetime(str(value), errors="coerce")
        if pd.isna(parsed):
            raise OperationalSupplyError(
                f"No se pudo interpretar {label}: {value!r}."
            )
        selected = parsed.time()
    return selected.hour * 60 + selected.minute


def _sheet_for_metric(snapshot_sheet: str, prefix: str) -> str:
    if not snapshot_sheet.startswith("Frec"):
        raise OperationalSupplyError(
            f"Snapshot de frecuencia inesperado: {snapshot_sheet}"
        )
    return prefix + snapshot_sheet[len("Frec") :]


def _read_metric_sheet(
    workbook_path: Path,
    sheet_name: str,
    metric_column: str,
) -> pd.DataFrame:
    frame = pd.read_excel(
        workbook_path,
        sheet_name=sheet_name,
        header=None,
    )
    if frame.shape[0] < 6 or frame.shape[1] < 6:
        raise OperationalSupplyError(
            f"{sheet_name}: estructura incompleta ({frame.shape})."
        )

    period_columns = list(range(5, frame.shape[1]))
    day_types = frame.iloc[1, period_columns].ffill()
    records: list[pd.DataFrame] = []
    period_order_by_day: dict[str, int] = {}
    for column, raw_day_type in zip(period_columns, day_types, strict=True):
        day_type = _normalise_token(raw_day_type)
        period_code = _clean_excel_code(frame.iloc[2, column])
        if day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
            raise OperationalSupplyError(
                f"{sheet_name}: tipo de día desconocido {raw_day_type!r}."
            )
        if not period_code:
            raise OperationalSupplyError(
                f"{sheet_name}: período vacío en columna {column + 1}."
            )
        start_minute = _minutes(
            frame.iloc[3, column],
            label=f"inicio de {day_type}-{period_code}",
        )
        end_minute = _minutes(
            frame.iloc[4, column],
            label=f"fin de {day_type}-{period_code}",
        )
        end_minute_exclusive = end_minute + 1
        if end_minute_exclusive <= start_minute:
            raise OperationalSupplyError(
                f"{sheet_name}: período inválido {day_type}-{period_code}."
            )
        period_order = period_order_by_day.get(day_type, 0)
        period_order_by_day[day_type] = period_order + 1

        selected = frame.iloc[5:, :5].copy()
        selected.columns = [
            "business_unit",
            "ts_code",
            "route_id",
            "direction_label",
            "service_type",
        ]
        selected[metric_column] = pd.to_numeric(
            frame.iloc[5:, column],
            errors="coerce",
        ).to_numpy()
        selected["direction_code"] = (
            selected["direction_label"]
            .map(_normalise_token)
            .map({"IDA": "I", "RET": "R"})
        )
        selected["direction_id"] = selected["direction_code"].map(
            {"I": 0, "R": 1}
        )
        for key in (
            "business_unit",
            "ts_code",
            "route_id",
            "service_type",
        ):
            selected[key] = selected[key].map(_clean_excel_code)
        selected["day_type"] = day_type
        selected["period_code"] = period_code
        selected["period_order"] = period_order
        selected["start_time"] = (
            f"{start_minute // 60:02d}:{start_minute % 60:02d}"
        )
        selected["end_time"] = (
            f"{end_minute // 60:02d}:{end_minute % 60:02d}"
        )
        selected["start_minute"] = start_minute
        selected["end_minute_exclusive"] = end_minute_exclusive
        selected["duration_hours"] = (
            end_minute_exclusive - start_minute
        ) / 60
        selected = selected.loc[
            selected["ts_code"].ne("")
            & selected["route_id"].ne("")
            & selected["direction_code"].notna()
        ]
        records.append(selected[KEY_COLUMNS + [metric_column]])

    long_frame = pd.concat(records, ignore_index=True)
    duplicates = int(long_frame.duplicated(KEY_COLUMNS, keep=False).sum())
    if duplicates:
        raise OperationalSupplyError(
            f"{sheet_name}: hay {duplicates} filas con claves duplicadas."
        )
    missing_values = int(long_frame[metric_column].isna().sum())
    if missing_values:
        raise OperationalSupplyError(
            f"{sheet_name}: hay {missing_values} valores no numéricos."
        )
    negative_values = int((long_frame[metric_column] < 0).sum())
    if negative_values:
        raise OperationalSupplyError(
            f"{sheet_name}: hay {negative_values} valores negativos."
        )
    return long_frame


def _load_gtfs_sets(
    route_catalog_path: Path,
) -> tuple[set[str], set[tuple[str, int]]]:
    catalog = pd.read_csv(
        route_catalog_path,
        dtype={"route_id": "string", "direction_id": "Int64"},
        usecols=["route_id", "direction_id"],
    ).dropna(subset=["route_id"])
    routes = {
        str(value).strip().casefold()
        for value in catalog["route_id"].unique()
    }
    directions = {
        (str(row.route_id).strip().casefold(), int(row.direction_id))
        for row in catalog.dropna(subset=["direction_id"]).itertuples(
            index=False
        )
    }
    return routes, directions


def _pct(numerator: float, denominator: float) -> float:
    return 100.0 if denominator == 0 else numerator / denominator * 100


def _validate_period_contract(supply: pd.DataFrame) -> None:
    periods = supply[
        [
            "day_type",
            "period_code",
            "period_order",
            "start_minute",
            "end_minute_exclusive",
            "duration_hours",
        ]
    ].drop_duplicates()
    if periods.duplicated(
        ["day_type", "period_order"],
        keep=False,
    ).any():
        raise OperationalSupplyError(
            "Hay definiciones contradictorias para un período operacional."
        )
    for day_type, frame in periods.groupby("day_type"):
        ordered = frame.sort_values("period_order")
        previous_end = 0
        for row in ordered.itertuples(index=False):
            start_minute = int(row.start_minute)
            end_minute_exclusive = int(row.end_minute_exclusive)
            if start_minute != previous_end:
                raise OperationalSupplyError(
                    f"{day_type}: la grilla horaria tiene un salto o "
                    f"solapamiento en el minuto {start_minute}."
                )
            if start_minute % 30 or end_minute_exclusive % 30:
                raise OperationalSupplyError(
                    f"{day_type}-{row.period_code}: el límite horario no "
                    "está alineado con bloques de 30 minutos."
                )
            previous_end = end_minute_exclusive
        if previous_end != 1440:
            raise OperationalSupplyError(
                f"{day_type}: la grilla termina en el minuto "
                f"{previous_end}, no en 1440."
            )


def build_operational_supply(
    operations_path: Path,
    route_catalog_path: Path,
    processed_dir: Path,
    reports_dir: Path,
    *,
    reference_date: date,
) -> OperationalSupplyResult:
    """Normaliza la oferta oficial vigente en una fecha de referencia."""
    for path, label in (
        (operations_path, "Programa de Operación"),
        (route_catalog_path, "catálogo GTFS"),
    ):
        if not path.exists():
            raise OperationalSupplyError(f"No existe {label}: {path}")

    snapshot = _select_snapshot(operations_path, reference_date)
    metric_frames: list[pd.DataFrame] = []
    for prefix, metric_column in METRIC_PREFIXES.items():
        sheet_name = _sheet_for_metric(snapshot.sheet_name, prefix)
        try:
            metric_frames.append(
                _read_metric_sheet(
                    operations_path,
                    sheet_name,
                    metric_column,
                )
            )
        except ValueError as exc:
            if isinstance(exc, OperationalSupplyError):
                raise
            raise OperationalSupplyError(
                f"No se pudo leer {sheet_name}: {exc}"
            ) from exc

    supply = metric_frames[0]
    for metric_frame, metric_column in zip(
        metric_frames[1:],
        list(METRIC_PREFIXES.values())[1:],
        strict=True,
    ):
        supply = supply.merge(
            metric_frame,
            on=KEY_COLUMNS,
            how="outer",
            validate="one_to_one",
            indicator=True,
        )
        missing_keys = int(supply["_merge"].ne("both").sum())
        if missing_keys:
            raise OperationalSupplyError(
                f"Las hojas operacionales difieren en {missing_keys} claves "
                f"al incorporar {metric_column}."
            )
        supply = supply.drop(columns="_merge")

    _validate_period_contract(supply)
    frequency = supply["scheduled_frequency_buses_per_hour"]
    capacity = supply["scheduled_capacity_places_per_hour"]
    duration = supply["duration_hours"]
    departures = supply["scheduled_departures"]
    supply["capacity_places_per_period"] = capacity * duration
    supply["estimated_bus_capacity_places"] = (
        capacity.div(frequency.where(frequency.gt(0)))
    )
    supply["scheduled_vehicle_km"] = (
        departures * supply["average_distance_km"]
    )
    supply["departure_balance_error"] = (
        departures - frequency * duration
    )
    supply["active_service"] = (
        frequency.gt(0) | capacity.gt(0) | departures.gt(0)
    )

    gtfs_routes, gtfs_directions = _load_gtfs_sets(route_catalog_path)
    route_keys = supply["route_id"].str.casefold()
    supply["matched_to_current_gtfs"] = route_keys.isin(gtfs_routes)
    supply["direction_in_current_gtfs"] = [
        (route_key, int(direction_id)) in gtfs_directions
        for route_key, direction_id in zip(
            route_keys,
            supply["direction_id"],
            strict=True,
        )
    ]

    supply.insert(0, "reference_date", reference_date.isoformat())
    supply.insert(1, "snapshot_sheet", snapshot.sheet_name)
    supply.insert(2, "snapshot_valid_from", snapshot.valid_from.isoformat())
    supply.insert(3, "snapshot_valid_to", snapshot.valid_to.isoformat())
    supply = supply[[field.name for field in OPERATIONAL_SUPPLY_SCHEMA]]
    supply = supply.sort_values(
        [
            "route_id",
            "direction_id",
            "ts_code",
            "service_type",
            "day_type",
            "period_order",
        ],
        kind="stable",
    ).reset_index(drop=True)

    active = supply["active_service"]
    active_rows = int(active.sum())
    maximum_balance_error = float(
        supply["departure_balance_error"].abs().max()
    )
    balance_mismatches = int(
        supply["departure_balance_error"].abs().gt(1e-6).sum()
    )
    active_route_directions = supply.loc[
        active, ["route_id", "direction_id"]
    ].drop_duplicates()
    matched_routes = (
        supply.loc[active & supply["matched_to_current_gtfs"], "route_id"]
        .str.casefold()
        .nunique()
    )
    active_routes = supply.loc[active, "route_id"].str.casefold().nunique()
    matched_directions = int(
        supply.loc[
            active & supply["direction_in_current_gtfs"],
            ["route_id", "direction_id"],
        ]
        .drop_duplicates()
        .shape[0]
    )
    by_day_type = []
    for day_type in ("LABORAL", "SABADO", "DOMINGO"):
        frame = supply.loc[supply["day_type"].eq(day_type)]
        if frame.empty:
            continue
        by_day_type.append(
            {
                "day_type": str(day_type),
                "scheduled_departures": round(
                    float(frame["scheduled_departures"].sum()),
                    4,
                ),
                "scheduled_capacity_places": round(
                    float(frame["capacity_places_per_period"].sum()),
                    4,
                ),
                "scheduled_vehicle_km": round(
                    float(frame["scheduled_vehicle_km"].sum()),
                    4,
                ),
            }
        )

    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    date_token = reference_date.isoformat().replace("-", "_")
    output_path = processed_dir / f"operational_supply_{date_token}.parquet"
    report_path = reports_dir / f"operational_supply_{date_token}.json"
    table = pa.Table.from_pandas(
        supply,
        schema=OPERATIONAL_SUPPLY_SCHEMA,
        preserve_index=False,
        safe=True,
    )
    pq.write_table(table, output_path, compression="zstd")

    result = OperationalSupplyResult(
        source_path=str(operations_path),
        source_sha256=_sha256_file(operations_path),
        output_path=str(output_path),
        report_path=str(report_path),
        reference_date=reference_date.isoformat(),
        snapshot_sheet=snapshot.sheet_name,
        snapshot_valid_from=snapshot.valid_from.isoformat(),
        snapshot_valid_to=snapshot.valid_to.isoformat(),
        output_rows=int(len(supply)),
        active_rows=active_rows,
        unique_routes=int(supply["route_id"].str.casefold().nunique()),
        unique_route_directions=int(
            supply[["route_id", "direction_id"]]
            .drop_duplicates()
            .shape[0]
        ),
        unique_technical_services=int(
            supply["ts_code"].str.casefold().nunique()
        ),
        by_day_type=by_day_type,
        maximum_departure_balance_error=maximum_balance_error,
        departure_balance_mismatches=balance_mismatches,
        active_gtfs_route_coverage_pct=round(
            _pct(float(matched_routes), float(active_routes)),
            4,
        ),
        active_gtfs_direction_coverage_pct=round(
            _pct(
                float(matched_directions),
                float(len(active_route_directions)),
            ),
            4,
        ),
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
