from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd

from redopt.utils import read_gtfs_csv

REQUIRED_FILES = {
    "routes.txt": {"route_id"},
    "trips.txt": {"route_id", "service_id", "trip_id"},
    "stops.txt": {"stop_id", "stop_name", "stop_lat", "stop_lon"},
    "stop_times.txt": {
        "trip_id",
        "arrival_time",
        "departure_time",
        "stop_id",
        "stop_sequence",
    },
}

OPTIONAL_FILES = {
    "agency.txt",
    "calendar.txt",
    "calendar_dates.txt",
    "shapes.txt",
    "frequencies.txt",
}


def _duplicate_count(frame: pd.DataFrame, columns: list[str]) -> int:
    if not set(columns).issubset(frame.columns):
        return 0
    return int(frame.duplicated(columns, keep=False).sum())


def validate_gtfs(gtfs_dir: Path, reports_dir: Path) -> dict[str, Any]:
    reports_dir.mkdir(parents=True, exist_ok=True)
    critical_errors: list[str] = []
    warnings: list[str] = []
    table_stats: dict[str, Any] = {}
    tables: dict[str, pd.DataFrame] = {}

    for filename, required_columns in REQUIRED_FILES.items():
        path = gtfs_dir / filename
        if not path.exists():
            critical_errors.append(f"Falta el archivo requerido {filename}.")
            continue

        frame = read_gtfs_csv(path)
        tables[filename] = frame
        missing = sorted(required_columns - set(frame.columns))
        if missing:
            critical_errors.append(
                f"{filename} no contiene: {', '.join(missing)}."
            )
        table_stats[filename] = {
            "rows": len(frame),
            "columns": list(frame.columns),
            "null_cells": int(frame.isna().sum().sum()),
        }

    for filename in OPTIONAL_FILES:
        if not (gtfs_dir / filename).exists():
            warnings.append(f"No está presente el archivo opcional {filename}.")

    stops = tables.get("stops.txt")
    if stops is not None and {
        "stop_id",
        "stop_lat",
        "stop_lon",
    }.issubset(stops.columns):
        duplicate_stops = _duplicate_count(stops, ["stop_id"])
        table_stats["stops.txt"]["duplicate_stop_ids"] = duplicate_stops
        if duplicate_stops:
            critical_errors.append(f"Hay {duplicate_stops} stop_id duplicados.")

        lat_text = stops["stop_lat"].fillna("").str.strip()
        lon_text = stops["stop_lon"].fillna("").str.strip()
        lat = pd.to_numeric(lat_text, errors="coerce")
        lon = pd.to_numeric(lon_text, errors="coerce")

        # GTFS exige coordenadas para paradas/plataformas, estaciones y
        # accesos (location_type 0, 1 y 2). Son opcionales para nodos internos
        # y áreas de embarque (3 y 4), que normalmente heredan la ubicación de
        # su elemento padre. Un location_type vacío equivale a 0.
        if "location_type" in stops.columns:
            location_type = stops["location_type"].fillna("").str.strip()
        else:
            location_type = pd.Series("", index=stops.index, dtype="string")

        valid_location_types = {"", "0", "1", "2", "3", "4"}
        invalid_location_type = ~location_type.isin(valid_location_types)
        invalid_location_type_count = int(invalid_location_type.sum())
        table_stats["stops.txt"][
            "invalid_location_type"
        ] = invalid_location_type_count
        if invalid_location_type_count:
            critical_errors.append(
                "Hay "
                f"{invalid_location_type_count} filas con location_type inválido."
            )

        coordinates_required = location_type.isin({"", "0", "1", "2"})
        optional_coordinates = location_type.isin({"3", "4"})
        lat_omitted = lat_text.eq("")
        lon_omitted = lon_text.eq("")
        missing_required = coordinates_required & (lat_omitted | lon_omitted)
        incomplete_optional = optional_coordinates & (lat_omitted ^ lon_omitted)
        non_numeric = (
            (~lat_omitted & lat.isna()) | (~lon_omitted & lon.isna())
        )
        out_of_range = (
            (lat.notna() & ~lat.between(-90, 90))
            | (lon.notna() & ~lon.between(-180, 180))
        )
        invalid = (
            missing_required | incomplete_optional | non_numeric | out_of_range
        )
        invalid_count = int(invalid.sum())
        table_stats["stops.txt"]["invalid_coordinates"] = invalid_count
        table_stats["stops.txt"]["missing_required_coordinates"] = int(
            missing_required.sum()
        )
        table_stats["stops.txt"]["incomplete_optional_coordinates"] = int(
            incomplete_optional.sum()
        )
        table_stats["stops.txt"]["non_numeric_coordinates"] = int(
            non_numeric.sum()
        )
        table_stats["stops.txt"]["out_of_range_coordinates"] = int(
            out_of_range.sum()
        )
        table_stats["stops.txt"]["optional_coordinates_omitted"] = int(
            (optional_coordinates & lat_omitted & lon_omitted).sum()
        )
        if invalid_count:
            critical_errors.append(
                f"Hay {invalid_count} ubicaciones con coordenadas inválidas."
            )

    routes = tables.get("routes.txt")
    trips = tables.get("trips.txt")
    stop_times = tables.get("stop_times.txt")

    if routes is not None:
        duplicates = _duplicate_count(routes, ["route_id"])
        table_stats["routes.txt"]["duplicate_route_ids"] = duplicates
        if duplicates:
            critical_errors.append(f"Hay {duplicates} route_id duplicados.")

    if trips is not None:
        duplicates = _duplicate_count(trips, ["trip_id"])
        table_stats["trips.txt"]["duplicate_trip_ids"] = duplicates
        if duplicates:
            critical_errors.append(f"Hay {duplicates} trip_id duplicados.")

    if stop_times is not None:
        sequence = pd.to_numeric(stop_times["stop_sequence"], errors="coerce")
        invalid_sequence = int(sequence.isna().sum())
        table_stats["stop_times.txt"]["invalid_stop_sequence"] = invalid_sequence
        if invalid_sequence:
            critical_errors.append(
                f"Hay {invalid_sequence} stop_sequence no numéricos."
            )

    if trips is not None and routes is not None:
        orphan_count = int((~trips["route_id"].isin(routes["route_id"])).sum())
        table_stats["trip_route_orphans"] = orphan_count
        if orphan_count:
            critical_errors.append(
                f"Hay {orphan_count} viajes con route_id inexistente."
            )

    if stop_times is not None and trips is not None:
        orphan_count = int((~stop_times["trip_id"].isin(trips["trip_id"])).sum())
        table_stats["stop_time_trip_orphans"] = orphan_count
        if orphan_count:
            critical_errors.append(
                f"Hay {orphan_count} stop_times con trip_id inexistente."
            )

    if stop_times is not None and stops is not None:
        orphan_count = int((~stop_times["stop_id"].isin(stops["stop_id"])).sum())
        table_stats["stop_time_stop_orphans"] = orphan_count
        if orphan_count:
            critical_errors.append(
                f"Hay {orphan_count} stop_times con stop_id inexistente."
            )

    report = {
        "status": "failed" if critical_errors else "passed",
        "critical_errors": critical_errors,
        "warnings": warnings,
        "table_stats": table_stats,
    }
    (reports_dir / "data_quality_report.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    return report
