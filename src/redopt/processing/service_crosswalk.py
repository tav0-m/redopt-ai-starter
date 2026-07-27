from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from openpyxl import load_workbook

STAGE_SERVICE_PATTERN = re.compile(
    r"^T(?P<base>\d+)"
    r"(?:\s+(?P<extension>[A-Z])(?P<extension_index>\d+))?"
    r"\s+(?P<pattern>\d+)(?P<direction>[IR])$"
)
FREQUENCY_SHEET_PATTERN = re.compile(
    r"^Frec\((?P<day>\d{2})(?P<month>[A-Za-z]{3})\s+al\s+"
)
MONTHS_ES = {
    "ENE": 1,
    "FEB": 2,
    "MAR": 3,
    "ABR": 4,
    "MAY": 5,
    "JUN": 6,
    "JUL": 7,
    "AGO": 8,
    "SEP": 9,
    "OCT": 10,
    "NOV": 11,
    "DIC": 12,
}

CROSSWALK_SCHEMA = pa.schema(
    [
        ("period", pa.string()),
        ("reference_date", pa.string()),
        ("snapshot_sheet", pa.string()),
        ("snapshot_valid_from", pa.string()),
        ("snapshot_valid_to", pa.string()),
        ("technical_service_code", pa.string()),
        ("parsed_base_ts_code", pa.string()),
        ("parsed_extension_code", pa.string()),
        ("parsed_pattern_code", pa.string()),
        ("direction_code", pa.string()),
        ("matched_ts_code", pa.string()),
        ("route_id", pa.string()),
        ("direction_id", pa.int8()),
        ("business_unit", pa.string()),
        ("mapping_method", pa.string()),
        ("matched_to_operations", pa.bool_()),
        ("matched_to_current_gtfs", pa.bool_()),
        ("direction_in_current_gtfs", pa.bool_()),
        ("observed_stage_records", pa.int64()),
        ("expanded_boardings", pa.float64()),
    ]
)


class ServiceCrosswalkError(ValueError):
    """Indica que no es posible homologar servicios de forma auditable."""


@dataclass(frozen=True)
class ServiceCrosswalkResult:
    source_path: str
    source_sha256: str
    stage_path: str
    output_path: str
    report_path: str
    period: str
    reference_date: str
    stage_dates: list[str]
    snapshot_sheet: str
    snapshot_valid_from: str
    snapshot_valid_to: str
    bus_zp_records: int
    bus_zp_expanded_boardings: float
    service_present_records: int
    service_present_record_coverage_pct: float
    matched_records: int
    operations_record_coverage_pct: float
    operations_demand_coverage_pct: float
    gtfs_record_coverage_pct: float
    gtfs_demand_coverage_pct: float
    unique_service_codes: int
    matched_unique_service_codes: int
    unmatched_unique_service_codes: int
    mapping_method_codes: dict[str, int]
    unmatched_services: list[dict[str, object]]
    missing_gtfs_routes: list[dict[str, object]]


@dataclass(frozen=True)
class _Snapshot:
    sheet_name: str
    valid_from: date
    valid_to: date


def _normalise_token(value: object) -> str:
    token = "" if pd.isna(value) else str(value).strip()
    return "".join(
        character
        for character in unicodedata.normalize("NFKD", token)
        if not unicodedata.combining(character)
    ).upper()


def _clean_excel_code(value: object) -> str:
    if pd.isna(value):
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _pct(numerator: float, denominator: float) -> float:
    if denominator == 0:
        return 100.0
    return numerator / denominator * 100


def _frequency_snapshots(
    workbook_path: Path,
    year: int,
) -> list[_Snapshot]:
    workbook = load_workbook(
        workbook_path,
        read_only=True,
        data_only=True,
    )
    try:
        starts: list[tuple[str, date]] = []
        for sheet_name in workbook.sheetnames:
            match = FREQUENCY_SHEET_PATTERN.match(sheet_name)
            if match is None:
                continue
            month = MONTHS_ES.get(match.group("month").upper())
            if month is None:
                continue
            starts.append(
                (
                    sheet_name,
                    date(year, month, int(match.group("day"))),
                )
            )
    finally:
        workbook.close()
    if not starts:
        raise ServiceCrosswalkError(
            "El libro no contiene hojas históricas de frecuencia."
        )
    starts.sort(key=lambda item: item[1])
    snapshots = []
    for index, (sheet_name, valid_from) in enumerate(starts):
        valid_to = (
            starts[index + 1][1] - timedelta(days=1)
            if index + 1 < len(starts)
            else date(year, 12, 31)
        )
        snapshots.append(
            _Snapshot(
                sheet_name=sheet_name,
                valid_from=valid_from,
                valid_to=valid_to,
            )
        )
    return snapshots


def _select_snapshot(
    workbook_path: Path,
    reference_date: date,
) -> _Snapshot:
    snapshots = _frequency_snapshots(workbook_path, reference_date.year)
    matches = [
        snapshot
        for snapshot in snapshots
        if snapshot.valid_from <= reference_date <= snapshot.valid_to
    ]
    if len(matches) != 1:
        raise ServiceCrosswalkError(
            "No existe un único snapshot operacional para "
            f"{reference_date.isoformat()}."
        )
    return matches[0]


def _read_parameter_mapping(
    workbook_path: Path,
    snapshot: _Snapshot,
) -> dict[tuple[str, str], dict[str, str]]:
    frame = pd.read_excel(
        workbook_path,
        sheet_name=snapshot.sheet_name,
        header=4,
        usecols="A:E",
    )
    if frame.shape[1] != 5:
        raise ServiceCrosswalkError(
            f"{snapshot.sheet_name}: se esperaban cinco columnas iniciales."
        )
    frame.columns = [
        "business_unit",
        "ts_code",
        "route_id",
        "direction_label",
        "service_type",
    ]
    frame["ts_code"] = frame["ts_code"].map(_clean_excel_code)
    frame["route_id"] = frame["route_id"].map(_clean_excel_code)
    frame["business_unit"] = frame["business_unit"].map(_clean_excel_code)
    frame["direction_code"] = (
        frame["direction_label"].map(_normalise_token).map(
            {"IDA": "I", "RET": "R"}
        )
    )
    frame = frame.loc[
        frame["ts_code"].ne("")
        & frame["route_id"].ne("")
        & frame["direction_code"].notna()
    ].copy()

    mapping: dict[tuple[str, str], dict[str, str]] = {}
    for key, group in frame.groupby(
        ["ts_code", "direction_code"],
        dropna=False,
    ):
        routes = sorted(set(group["route_id"]))
        if len(routes) != 1:
            continue
        mapping[(str(key[0]).casefold(), str(key[1]))] = {
            "ts_code": str(key[0]),
            "route_id": routes[0],
            "business_unit": ",".join(
                sorted(set(group["business_unit"]) - {""})
            ),
        }
    return mapping


def _parse_deletion_date(series: pd.Series) -> pd.Series:
    extracted = (
        series.astype("string")
        .str.extract(r"(\d{2}-\d{2}-\d{4})", expand=False)
    )
    return pd.to_datetime(
        extracted,
        format="%d-%m-%Y",
        errors="coerce",
    )


def _read_dictionary_mapping(
    workbook_path: Path,
    reference_date: date,
) -> dict[str, dict[str, str]]:
    frame = pd.read_excel(
        workbook_path,
        sheet_name="diccio",
        header=1,
        usecols="E:R",
        nrows=10_000,
    )
    if frame.shape[1] != 14:
        raise ServiceCrosswalkError(
            "La hoja diccio no conserva las 14 columnas esperadas."
        )
    active = frame.iloc[:, [1, 2, 3, 5]].copy()
    active.columns = [
        "route_id",
        "ts_code",
        "business_unit",
        "valid_from",
    ]
    active["valid_from"] = pd.to_datetime(
        active["valid_from"],
        dayfirst=True,
        errors="coerce",
    )
    active["valid_to"] = pd.Series(
        pd.NaT,
        index=active.index,
        dtype="datetime64[ns]",
    )
    deleted = frame.iloc[:, [8, 9, 10, 12, 13]].copy()
    deleted.columns = [
        "route_id",
        "ts_code",
        "business_unit",
        "valid_from",
        "valid_to_raw",
    ]
    deleted["valid_to"] = _parse_deletion_date(deleted["valid_to_raw"])
    deleted = deleted.drop(columns="valid_to_raw")
    deleted["valid_from"] = pd.to_datetime(
        deleted["valid_from"],
        dayfirst=True,
        errors="coerce",
    )
    for selected in (active, deleted):
        for column in ("route_id", "ts_code", "business_unit"):
            selected[column] = selected[column].map(_clean_excel_code)

    selected_date = pd.Timestamp(reference_date)
    active = active.loc[
        active["route_id"].ne("")
        & active["ts_code"].ne("")
        & (
            active["valid_from"].isna()
            | active["valid_from"].le(selected_date)
        )
    ]
    deleted = deleted.loc[
        deleted["route_id"].ne("")
        & deleted["ts_code"].ne("")
        & (
            deleted["valid_from"].isna()
            | deleted["valid_from"].le(selected_date)
        )
        & (
            deleted["valid_to"].isna()
            | deleted["valid_to"].gt(selected_date)
        )
    ]
    columns = ["route_id", "ts_code", "business_unit"]
    combined = pd.concat(
        [active[columns], deleted[columns]],
        ignore_index=True,
    ).drop_duplicates()

    mapping: dict[str, dict[str, str]] = {}
    for ts_code, group in combined.groupby("ts_code"):
        routes = sorted(set(group["route_id"]))
        if len(routes) != 1:
            continue
        mapping[str(ts_code).casefold()] = {
            "ts_code": str(ts_code),
            "route_id": routes[0],
            "business_unit": ",".join(
                sorted(set(group["business_unit"]) - {""})
            ),
        }
    return mapping


def _operation_match(
    candidate: str,
    base: str,
    direction_code: str,
    parameter_mapping: dict[tuple[str, str], dict[str, str]],
    dictionary_mapping: dict[str, dict[str, str]],
) -> tuple[dict[str, str] | None, str]:
    candidate_key = candidate.casefold()
    base_key = base.casefold()
    parameter_candidate = parameter_mapping.get(
        (candidate_key, direction_code)
    )
    if parameter_candidate is not None:
        method = (
            "PARAMETERS_EXACT"
            if candidate_key == base_key
            else "PARAMETERS_EXTENDED"
        )
        return parameter_candidate, method
    dictionary_candidate = dictionary_mapping.get(candidate_key)
    if dictionary_candidate is not None and candidate_key != base_key:
        return dictionary_candidate, "DICTIONARY_EXTENDED"
    parameter_base = parameter_mapping.get((base_key, direction_code))
    if parameter_base is not None:
        return parameter_base, "PARAMETERS_BASE_FALLBACK"
    dictionary_base = dictionary_mapping.get(base_key)
    if dictionary_base is not None:
        return dictionary_base, "DICTIONARY_BASE_FALLBACK"
    return None, "UNMATCHED"


def _load_gtfs_catalog(
    route_catalog_path: Path,
) -> tuple[dict[str, str], set[tuple[str, int]]]:
    catalog = pd.read_csv(
        route_catalog_path,
        dtype={"route_id": "string", "direction_id": "Int64"},
        usecols=["route_id", "direction_id"],
    )
    route_lookup = {
        str(route_id).strip().casefold(): str(route_id).strip()
        for route_id in catalog["route_id"].dropna().unique()
    }
    directions = {
        (
            str(row.route_id).strip().casefold(),
            int(row.direction_id),
        )
        for row in catalog.dropna(
            subset=["route_id", "direction_id"]
        ).itertuples(index=False)
    }
    return route_lookup, directions


def _top_exceptions(
    frame: pd.DataFrame,
    mask: pd.Series,
    *,
    include_route: bool = False,
) -> list[dict[str, object]]:
    columns = [
        "technical_service_code",
        "observed_stage_records",
        "expanded_boardings",
        "mapping_method",
    ]
    if include_route:
        columns.insert(1, "route_id")
    selected = frame.loc[mask, columns].sort_values(
        "expanded_boardings",
        ascending=False,
        kind="stable",
    )
    return [
        {
            key: (
                None
                if pd.isna(value)
                else int(value)
                if key == "observed_stage_records"
                else round(float(value), 4)
                if key == "expanded_boardings"
                else str(value)
            )
            for key, value in row.items()
        }
        for row in selected.head(25).to_dict(orient="records")
    ]


def build_stage_service_crosswalk(
    stage_path: Path,
    operations_path: Path,
    route_catalog_path: Path,
    processed_dir: Path,
    reports_dir: Path,
    *,
    reference_date: date,
) -> ServiceCrosswalkResult:
    """Homologa códigos técnicos diarios con recorridos y sentidos GTFS."""
    for path, label in (
        (stage_path, "Parquet de etapas"),
        (operations_path, "Programa de Operación"),
        (route_catalog_path, "catálogo GTFS"),
    ):
        if not path.exists():
            raise ServiceCrosswalkError(f"No existe {label}: {path}")

    snapshot = _select_snapshot(operations_path, reference_date)
    parameter_mapping = _read_parameter_mapping(operations_path, snapshot)
    dictionary_mapping = _read_dictionary_mapping(
        operations_path,
        reference_date,
    )
    route_lookup, gtfs_directions = _load_gtfs_catalog(route_catalog_path)

    stage = pd.read_parquet(
        stage_path,
        columns=[
            "period",
            "service_date",
            "mode",
            "technical_service_code",
            "observed_stage_records",
            "expanded_boardings",
        ],
    )
    bus_zp = stage.loc[stage["mode"].isin(["BUS", "ZP"])].copy()
    if bus_zp.empty:
        raise ServiceCrosswalkError("No hay etapas BUS o ZP para homologar.")
    periods = sorted(set(bus_zp["period"].dropna().astype(str)))
    if len(periods) != 1:
        raise ServiceCrosswalkError(
            "El Parquet de etapas debe contener un único período."
        )
    period = periods[0]
    stage_dates = sorted(set(bus_zp["service_date"].astype(str)))
    parsed_stage_dates = [
        date.fromisoformat(value) for value in stage_dates
    ]
    outside_snapshot = [
        value.isoformat()
        for value in parsed_stage_dates
        if not snapshot.valid_from <= value <= snapshot.valid_to
    ]
    if outside_snapshot:
        raise ServiceCrosswalkError(
            f"{snapshot.sheet_name} no cubre estas fechas de etapas: "
            + ", ".join(outside_snapshot)
        )

    bus_zp_records = int(bus_zp["observed_stage_records"].sum())
    bus_zp_boardings = float(bus_zp["expanded_boardings"].sum())
    service_present = bus_zp["technical_service_code"].notna()
    service_present_records = int(
        bus_zp.loc[service_present, "observed_stage_records"].sum()
    )
    services = (
        bus_zp.loc[service_present]
        .groupby("technical_service_code", as_index=False)
        .agg(
            observed_stage_records=("observed_stage_records", "sum"),
            expanded_boardings=("expanded_boardings", "sum"),
        )
    )

    rows: list[dict[str, object]] = []
    for row in services.itertuples(index=False):
        service_code = str(row.technical_service_code).strip()
        match = STAGE_SERVICE_PATTERN.fullmatch(service_code)
        if match is None:
            rows.append(
                {
                    "technical_service_code": service_code,
                    "parsed_base_ts_code": None,
                    "parsed_extension_code": None,
                    "parsed_pattern_code": None,
                    "direction_code": None,
                    "matched_ts_code": None,
                    "route_id": None,
                    "direction_id": None,
                    "business_unit": None,
                    "mapping_method": "INVALID_FORMAT",
                    "matched_to_operations": False,
                    "matched_to_current_gtfs": False,
                    "direction_in_current_gtfs": False,
                    "observed_stage_records": int(
                        row.observed_stage_records
                    ),
                    "expanded_boardings": float(row.expanded_boardings),
                }
            )
            continue

        base = match.group("base")
        extension = match.group("extension")
        extension_code = (
            f"{extension}{match.group('extension_index')}"
            if extension
            else None
        )
        candidate = base + (extension.lower() if extension else "")
        direction_code = match.group("direction")
        direction_id = 0 if direction_code == "I" else 1
        operation, method = _operation_match(
            candidate,
            base,
            direction_code,
            parameter_mapping,
            dictionary_mapping,
        )
        if operation is None:
            route_id = None
            matched_ts_code = None
            business_unit = None
            matched_to_gtfs = False
            direction_in_gtfs = False
        else:
            matched_ts_code = operation["ts_code"]
            route_id = operation["route_id"]
            business_unit = operation["business_unit"] or None
            route_key = route_id.casefold()
            matched_to_gtfs = route_key in route_lookup
            direction_in_gtfs = (
                route_key,
                direction_id,
            ) in gtfs_directions
            if matched_to_gtfs:
                route_id = route_lookup[route_key]

        rows.append(
            {
                "technical_service_code": service_code,
                "parsed_base_ts_code": base,
                "parsed_extension_code": extension_code,
                "parsed_pattern_code": match.group("pattern"),
                "direction_code": direction_code,
                "matched_ts_code": matched_ts_code,
                "route_id": route_id,
                "direction_id": direction_id,
                "business_unit": business_unit,
                "mapping_method": method,
                "matched_to_operations": operation is not None,
                "matched_to_current_gtfs": matched_to_gtfs,
                "direction_in_current_gtfs": direction_in_gtfs,
                "observed_stage_records": int(row.observed_stage_records),
                "expanded_boardings": float(row.expanded_boardings),
            }
        )

    crosswalk = pd.DataFrame(rows)
    common_values = {
        "period": period,
        "reference_date": reference_date.isoformat(),
        "snapshot_sheet": snapshot.sheet_name,
        "snapshot_valid_from": snapshot.valid_from.isoformat(),
        "snapshot_valid_to": snapshot.valid_to.isoformat(),
    }
    for column, value in reversed(list(common_values.items())):
        crosswalk.insert(0, column, value)

    matched = crosswalk["matched_to_operations"]
    gtfs_matched = crosswalk["matched_to_current_gtfs"]
    direction_matched = crosswalk["direction_in_current_gtfs"]
    matched_records = int(
        crosswalk.loc[matched, "observed_stage_records"].sum()
    )
    matched_boardings = float(
        crosswalk.loc[matched, "expanded_boardings"].sum()
    )
    gtfs_records = int(
        crosswalk.loc[
            gtfs_matched & direction_matched,
            "observed_stage_records",
        ].sum()
    )
    gtfs_boardings = float(
        crosswalk.loc[
            gtfs_matched & direction_matched,
            "expanded_boardings",
        ].sum()
    )

    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    date_token = reference_date.isoformat().replace("-", "_")
    output_path = (
        processed_dir / f"stage_service_crosswalk_{date_token}.parquet"
    )
    table = pa.Table.from_pandas(
        crosswalk,
        schema=CROSSWALK_SCHEMA,
        preserve_index=False,
        safe=True,
    )
    temporary_path = output_path.with_suffix(".parquet.part")
    pq.write_table(table, temporary_path, compression="zstd")
    temporary_path.replace(output_path)

    mapping_method_codes = {
        str(key): int(value)
        for key, value in crosswalk["mapping_method"]
        .value_counts()
        .sort_index()
        .items()
    }
    unmatched_services = _top_exceptions(crosswalk, ~matched)
    missing_gtfs_routes = _top_exceptions(
        crosswalk,
        matched & ~(gtfs_matched & direction_matched),
        include_route=True,
    )
    report_path = (
        reports_dir / f"stage_service_crosswalk_{date_token}.json"
    )
    result = ServiceCrosswalkResult(
        source_path=str(operations_path.resolve()),
        source_sha256=_sha256_file(operations_path),
        stage_path=str(stage_path.resolve()),
        output_path=str(output_path),
        report_path=str(report_path),
        period=period,
        reference_date=reference_date.isoformat(),
        stage_dates=stage_dates,
        snapshot_sheet=snapshot.sheet_name,
        snapshot_valid_from=snapshot.valid_from.isoformat(),
        snapshot_valid_to=snapshot.valid_to.isoformat(),
        bus_zp_records=bus_zp_records,
        bus_zp_expanded_boardings=round(bus_zp_boardings, 4),
        service_present_records=service_present_records,
        service_present_record_coverage_pct=round(
            _pct(service_present_records, bus_zp_records),
            4,
        ),
        matched_records=matched_records,
        operations_record_coverage_pct=round(
            _pct(matched_records, bus_zp_records),
            4,
        ),
        operations_demand_coverage_pct=round(
            _pct(matched_boardings, bus_zp_boardings),
            4,
        ),
        gtfs_record_coverage_pct=round(
            _pct(gtfs_records, bus_zp_records),
            4,
        ),
        gtfs_demand_coverage_pct=round(
            _pct(gtfs_boardings, bus_zp_boardings),
            4,
        ),
        unique_service_codes=len(crosswalk),
        matched_unique_service_codes=int(matched.sum()),
        unmatched_unique_service_codes=int((~matched).sum()),
        mapping_method_codes=mapping_method_codes,
        unmatched_services=unmatched_services,
        missing_gtfs_routes=missing_gtfs_routes,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
