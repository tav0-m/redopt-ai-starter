from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import asdict, dataclass
from itertools import combinations
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from redopt.analysis.network_exceptions import (
    DEMAND_WITHOUT_SUPPLY,
    SUPPLY_WITHOUT_DEMAND,
)


HIGH_RELATION_SCORE = 75.0
MEDIUM_RELATION_SCORE = 55.0

VARIANT_CANDIDATE_SCHEMA = pa.schema(
    [
        ("period", pa.string()),
        ("reference_date", pa.string()),
        ("day_type", pa.string()),
        ("route_family", pa.string()),
        ("route_a", pa.string()),
        ("route_b", pa.string()),
        ("direction_id", pa.int8()),
        ("destination_a", pa.string()),
        ("destination_b", pa.string()),
        ("representative_trip_a", pa.string()),
        ("representative_trip_b", pa.string()),
        ("pattern_trip_templates_a", pa.int16()),
        ("pattern_trip_templates_b", pa.int16()),
        ("direction_trip_templates_a", pa.int16()),
        ("direction_trip_templates_b", pa.int16()),
        ("stops_a", pa.int16()),
        ("stops_b", pa.int16()),
        ("shared_stops", pa.int16()),
        ("stop_jaccard_pct", pa.float64()),
        ("ordered_stop_containment_pct", pa.float64()),
        ("same_destination", pa.bool_()),
        ("shared_terminal", pa.bool_()),
        ("operational_code_family_match", pa.bool_()),
        ("common_operational_code_families", pa.string()),
        ("same_business_unit", pa.bool_()),
        ("business_units_a", pa.string()),
        ("business_units_b", pa.string()),
        ("mapping_methods_a", pa.string()),
        ("mapping_methods_b", pa.string()),
        ("demand_exception_route", pa.string()),
        ("supply_exception_route", pa.string()),
        ("complementary_periods", pa.string()),
        ("complementary_period_count", pa.int8()),
        ("complementary_period_coverage_pct", pa.float64()),
        ("complementary_average_boardings", pa.float64()),
        ("complementary_scheduled_departures", pa.float64()),
        ("relation_score", pa.float64()),
        ("relation_level", pa.string()),
        ("recommended_use", pa.string()),
    ]
)


class RouteVariantAuditError(ValueError):
    """Indica que no es posible auditar las variantes de recorridos."""


@dataclass(frozen=True)
class RouteVariantAuditResult:
    trip_sequence_path: str
    route_catalog_path: str
    supply_path: str
    crosswalk_path: str
    exception_path: str
    output_path: str
    csv_path: str
    report_path: str
    period: str
    reference_date: str
    day_type: str
    candidate_families: int
    candidate_rows: int
    high_relation_rows: int
    medium_relation_rows: int
    low_relation_rows: int
    complementary_candidate_rows: int
    complementary_average_boardings: float
    complementary_scheduled_departures: float
    score_thresholds: dict[str, float]
    score_components: dict[str, float]
    top_candidates: list[dict[str, object]]
    automatic_reassignment_allowed: bool


def _require_columns(
    frame: pd.DataFrame,
    columns: set[str],
    label: str,
) -> None:
    missing = sorted(columns - set(frame.columns))
    if missing:
        raise RouteVariantAuditError(
            f"Faltan columnas en {label}: " + ", ".join(missing)
        )


def _unique_value(
    frame: pd.DataFrame,
    column: str,
    label: str,
) -> str:
    values = sorted(set(frame[column].dropna().astype(str)))
    if len(values) != 1:
        raise RouteVariantAuditError(
            f"{label} debe contener un único valor en {column}."
        )
    return values[0]


def _normalise_text(value: object) -> str:
    normalised = unicodedata.normalize("NFKD", str(value))
    return "".join(
        character
        for character in normalised
        if not unicodedata.combining(character)
    ).strip().casefold()


def _alphanumeric_token(value: object) -> str:
    return re.sub(r"[^A-Za-z0-9]+", "", str(value)).upper()


def route_family(value: object) -> str:
    """Extrae una familia conservando prefijos zonales como B, I o J."""
    token = _alphanumeric_token(value)
    match = re.fullmatch(r"([A-Z]*\d+)[A-Z]+", token)
    return match.group(1) if match else token


def _operational_code_family(value: object) -> str:
    return route_family(value)


def _joined(values: object) -> str:
    if isinstance(values, str):
        return values
    return "|".join(
        sorted(
            {
                str(value).strip()
                for value in values
                if pd.notna(value) and str(value).strip()
            }
        )
    )


def _longest_common_subsequence_length(
    first: tuple[str, ...],
    second: tuple[str, ...],
) -> int:
    previous = [0] * (len(second) + 1)
    for first_value in first:
        current = [0]
        for index, second_value in enumerate(second, start=1):
            current.append(
                previous[index - 1] + 1
                if first_value == second_value
                else max(current[-1], previous[index])
            )
        previous = current
    return previous[-1]


def _dominant_patterns(
    trip_sequence_path: Path,
    candidate_routes: list[str],
) -> pd.DataFrame:
    dataset = ds.dataset(trip_sequence_path, format="parquet")
    required = {
        "trip_id",
        "route_name",
        "direction_id",
        "stop_id",
        "stop_sequence_num",
    }
    missing = sorted(required - set(dataset.schema.names))
    if missing:
        raise RouteVariantAuditError(
            "Faltan columnas en la secuencia GTFS: "
            + ", ".join(missing)
        )
    table = dataset.to_table(
        columns=sorted(required),
        filter=ds.field("route_name").isin(candidate_routes),
    )
    frame = table.to_pandas()
    frame["direction_id"] = pd.to_numeric(
        frame["direction_id"], errors="coerce"
    )
    frame["stop_sequence_num"] = pd.to_numeric(
        frame["stop_sequence_num"], errors="coerce"
    )
    frame = frame.dropna(
        subset=[
            "trip_id",
            "route_name",
            "direction_id",
            "stop_id",
            "stop_sequence_num",
        ]
    ).copy()
    frame["direction_id"] = frame["direction_id"].astype("int8")
    frame = frame.sort_values(
        ["route_name", "direction_id", "trip_id", "stop_sequence_num"],
        kind="stable",
    )
    trips = (
        frame.groupby(
            ["route_name", "direction_id", "trip_id"],
            as_index=False,
        )
        .agg(
            stop_pattern=(
                "stop_id",
                lambda values: tuple(values.astype(str)),
            ),
            stops=("stop_id", "size"),
        )
    )
    trips["pattern_trip_templates"] = trips.groupby(
        ["route_name", "direction_id", "stop_pattern"],
        dropna=False,
    )["trip_id"].transform("nunique")
    trips["direction_trip_templates"] = trips.groupby(
        ["route_name", "direction_id"]
    )["trip_id"].transform("nunique")
    return (
        trips.sort_values(
            [
                "route_name",
                "direction_id",
                "pattern_trip_templates",
                "stops",
                "trip_id",
            ],
            ascending=[True, True, False, False, True],
            kind="stable",
        )
        .drop_duplicates(["route_name", "direction_id"])
        .rename(columns={"route_name": "route_id"})
        .reset_index(drop=True)
    )


def _catalog(route_catalog_path: Path) -> pd.DataFrame:
    catalog = pd.read_csv(
        route_catalog_path,
        dtype={"route_id": "string", "direction_id": "Int64"},
        usecols=["route_id", "direction_id", "primary_destination"],
    ).dropna(subset=["route_id", "direction_id"])
    catalog["route_id"] = catalog["route_id"].astype(str).str.strip()
    catalog["direction_id"] = catalog["direction_id"].astype("int8")
    catalog["route_family"] = catalog["route_id"].map(route_family)
    duplicates = catalog.duplicated(
        ["route_id", "direction_id"], keep=False
    )
    if duplicates.any():
        raise RouteVariantAuditError(
            "El catálogo contiene recorridos-sentidos duplicados."
        )
    return catalog


def _aggregate_supply(
    supply_path: Path,
    day_type: str,
) -> tuple[pd.DataFrame, str]:
    supply = pd.read_parquet(supply_path)
    _require_columns(
        supply,
        {
            "reference_date",
            "route_id",
            "direction_id",
            "day_type",
            "period_code",
            "ts_code",
            "business_unit",
            "scheduled_departures",
        },
        "la oferta",
    )
    reference_date = _unique_value(
        supply,
        "reference_date",
        "La oferta",
    )
    supply = supply.loc[
        supply["day_type"].astype(str).eq(day_type)
    ].copy()
    if supply.empty:
        raise RouteVariantAuditError(
            f"No hay oferta para {day_type}."
        )
    supply["direction_id"] = supply["direction_id"].astype("int8")
    supply["code_family"] = supply["ts_code"].map(
        _operational_code_family
    )
    aggregated = (
        supply.groupby(
            ["route_id", "direction_id"],
            as_index=False,
        )
        .agg(
            supply_codes=("ts_code", _joined),
            supply_code_families=("code_family", _joined),
            business_units=("business_unit", _joined),
            scheduled_departures=("scheduled_departures", "sum"),
            active_periods=(
                "period_code",
                lambda values: _joined(values),
            ),
        )
    )
    return aggregated, reference_date


def _aggregate_crosswalk(
    crosswalk_path: Path,
) -> tuple[pd.DataFrame, str, str]:
    crosswalk = pd.read_parquet(crosswalk_path)
    _require_columns(
        crosswalk,
        {
            "period",
            "reference_date",
            "route_id",
            "direction_id",
            "matched_ts_code",
            "mapping_method",
            "expanded_boardings",
        },
        "la homologación",
    )
    period = _unique_value(crosswalk, "period", "La homologación")
    reference_date = _unique_value(
        crosswalk,
        "reference_date",
        "La homologación",
    )
    crosswalk = crosswalk.dropna(
        subset=["route_id", "direction_id"]
    ).copy()
    crosswalk["direction_id"] = crosswalk["direction_id"].astype("int8")
    crosswalk["code_family"] = crosswalk["matched_ts_code"].map(
        _operational_code_family
    )
    aggregated = (
        crosswalk.groupby(
            ["route_id", "direction_id"],
            as_index=False,
        )
        .agg(
            crosswalk_codes=("matched_ts_code", _joined),
            crosswalk_code_families=("code_family", _joined),
            mapping_methods=("mapping_method", _joined),
            mapped_boardings=("expanded_boardings", "sum"),
        )
    )
    return aggregated, period, reference_date


def _split_joined(value: object) -> set[str]:
    return {
        token
        for token in str(value).split("|")
        if token and token != "nan"
    }


def _lookup(
    frame: pd.DataFrame,
    route_id: str,
    direction_id: int,
) -> dict[str, object]:
    selected = frame.loc[
        frame["route_id"].astype(str).eq(route_id)
        & frame["direction_id"].astype(int).eq(direction_id)
    ]
    return {} if selected.empty else selected.iloc[0].to_dict()


def _exception_orientation(
    exceptions: pd.DataFrame,
    route_a: str,
    route_b: str,
    direction_id: int,
) -> dict[str, object]:
    best: dict[str, object] = {
        "demand_route": None,
        "supply_route": None,
        "periods": [],
        "coverage": 0.0,
        "boardings": 0.0,
        "departures": 0.0,
    }
    for demand_route, supply_route in (
        (route_a, route_b),
        (route_b, route_a),
    ):
        demand = exceptions.loc[
            exceptions["route_id"].astype(str).eq(demand_route)
            & exceptions["direction_id"].astype(int).eq(direction_id)
            & exceptions["exception_type"].eq(DEMAND_WITHOUT_SUPPLY)
        ]
        supply = exceptions.loc[
            exceptions["route_id"].astype(str).eq(supply_route)
            & exceptions["direction_id"].astype(int).eq(direction_id)
            & exceptions["exception_type"].eq(SUPPLY_WITHOUT_DEMAND)
        ]
        demand_periods = set(demand["period_code"].astype(str))
        supply_periods = set(supply["period_code"].astype(str))
        overlap = demand_periods & supply_periods
        if not demand_periods or not supply_periods:
            coverage = 0.0
        else:
            coverage = (
                len(overlap)
                / min(len(demand_periods), len(supply_periods))
                * 100
            )
        boardings = float(
            demand.loc[
                demand["period_code"].astype(str).isin(overlap),
                "average_boardings",
            ].sum()
        )
        departures = float(
            supply.loc[
                supply["period_code"].astype(str).isin(overlap),
                "scheduled_departures",
            ].sum()
        )
        candidate_order = (
            coverage,
            boardings,
            departures,
        )
        best_order = (
            float(best["coverage"]),
            float(best["boardings"]),
            float(best["departures"]),
        )
        if candidate_order > best_order:
            period_order = (
                exceptions.loc[
                    exceptions["period_code"].astype(str).isin(overlap),
                    ["period_code", "period_order"],
                ]
                .drop_duplicates()
                .sort_values("period_order", kind="stable")
            )
            best = {
                "demand_route": demand_route,
                "supply_route": supply_route,
                "periods": period_order["period_code"].astype(str).tolist(),
                "coverage": coverage,
                "boardings": boardings,
                "departures": departures,
            }
    return best


def _relation_level(score: float) -> str:
    if score >= HIGH_RELATION_SCORE:
        return "HIGH"
    if score >= MEDIUM_RELATION_SCORE:
        return "MEDIUM"
    return "LOW"


def _recommended_use(
    relation_level: str,
    complementary_periods: int,
) -> str:
    if complementary_periods > 0 and relation_level in {"HIGH", "MEDIUM"}:
        return "REVIEW_VARIANT_CROSSWALK"
    if relation_level == "HIGH":
        return "CATALOG_RELATED_SERVICE"
    if relation_level == "MEDIUM":
        return "REVIEW_RELATION"
    return "DO_NOT_LINK_AUTOMATICALLY"


def _top_candidates(
    candidates: pd.DataFrame,
    top_n: int,
) -> list[dict[str, object]]:
    selected = candidates.assign(
        _has_complementary_exceptions=candidates[
            "complementary_period_count"
        ].gt(0)
    ).sort_values(
        [
            "_has_complementary_exceptions",
            "relation_score",
            "complementary_average_boardings",
            "complementary_scheduled_departures",
        ],
        ascending=[False, False, False, False],
        kind="stable",
    ).head(top_n)
    rows: list[dict[str, object]] = []
    for row in selected.itertuples(index=False):
        rows.append(
            {
                "route_family": str(row.route_family),
                "route_a": str(row.route_a),
                "route_b": str(row.route_b),
                "direction_id": int(row.direction_id),
                "destination_a": str(row.destination_a),
                "destination_b": str(row.destination_b),
                "ordered_stop_containment_pct": round(
                    float(row.ordered_stop_containment_pct), 4
                ),
                "stop_jaccard_pct": round(
                    float(row.stop_jaccard_pct), 4
                ),
                "demand_exception_route": (
                    None
                    if pd.isna(row.demand_exception_route)
                    else str(row.demand_exception_route)
                ),
                "supply_exception_route": (
                    None
                    if pd.isna(row.supply_exception_route)
                    else str(row.supply_exception_route)
                ),
                "complementary_periods": str(row.complementary_periods),
                "complementary_average_boardings": round(
                    float(row.complementary_average_boardings), 4
                ),
                "complementary_scheduled_departures": round(
                    float(row.complementary_scheduled_departures), 4
                ),
                "relation_score": round(float(row.relation_score), 4),
                "relation_level": str(row.relation_level),
                "recommended_use": str(row.recommended_use),
            }
        )
    return rows


def audit_route_variants(
    *,
    trip_sequence_path: Path,
    route_catalog_path: Path,
    supply_path: Path,
    crosswalk_path: Path,
    exception_path: Path,
    processed_dir: Path,
    reports_dir: Path,
    day_type: str = "LABORAL",
    top_n: int = 20,
) -> RouteVariantAuditResult:
    """Puntúa relaciones posibles sin reasignar demanda u oferta."""
    for path, label in (
        (trip_sequence_path, "secuencia GTFS"),
        (route_catalog_path, "catálogo de recorridos"),
        (supply_path, "oferta operacional"),
        (crosswalk_path, "homologación de servicios"),
        (exception_path, "auditoría de excepciones"),
    ):
        if not path.exists():
            raise RouteVariantAuditError(f"No existe {label}: {path}")
    if top_n < 1 or top_n > 200:
        raise RouteVariantAuditError(
            "top_n debe estar entre 1 y 200."
        )
    selected_day_type = _normalise_text(day_type).upper()
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise RouteVariantAuditError(
            "day_type debe ser LABORAL, SABADO o DOMINGO."
        )

    catalog = _catalog(route_catalog_path)
    family_routes = (
        catalog[["route_family", "route_id"]]
        .drop_duplicates()
        .groupby("route_family")["route_id"]
        .agg(lambda values: sorted(set(values.astype(str))))
    )
    family_routes = family_routes.loc[
        family_routes.map(len).ge(2)
    ]
    if family_routes.empty:
        raise RouteVariantAuditError(
            "No hay familias con más de un recorrido."
        )
    candidate_routes = sorted(
        {
            route_id
            for routes in family_routes
            for route_id in routes
        }
    )
    patterns = _dominant_patterns(
        trip_sequence_path,
        candidate_routes,
    )
    supply, supply_reference_date = _aggregate_supply(
        supply_path,
        selected_day_type,
    )
    crosswalk, period, crosswalk_reference_date = (
        _aggregate_crosswalk(crosswalk_path)
    )
    if supply_reference_date != crosswalk_reference_date:
        raise RouteVariantAuditError(
            "La fecha de oferta no coincide con la homologación."
        )

    exceptions = pd.read_parquet(exception_path)
    _require_columns(
        exceptions,
        {
            "period",
            "reference_date",
            "day_type",
            "route_id",
            "direction_id",
            "period_code",
            "period_order",
            "exception_type",
            "average_boardings",
            "scheduled_departures",
        },
        "la auditoría de excepciones",
    )
    exception_period = _unique_value(
        exceptions,
        "period",
        "La auditoría de excepciones",
    )
    exception_reference_date = _unique_value(
        exceptions,
        "reference_date",
        "La auditoría de excepciones",
    )
    exception_day_type = _unique_value(
        exceptions,
        "day_type",
        "La auditoría de excepciones",
    )
    if (
        exception_period != period
        or exception_reference_date != supply_reference_date
        or exception_day_type != selected_day_type
    ):
        raise RouteVariantAuditError(
            "La auditoría de excepciones no coincide en período, "
            "fecha o tipo de día."
        )

    catalog_lookup = catalog.set_index(
        ["route_id", "direction_id"]
    )["primary_destination"].to_dict()
    pattern_lookup = {
        (str(row.route_id), int(row.direction_id)): row
        for row in patterns.itertuples(index=False)
    }
    candidate_rows: list[dict[str, object]] = []
    linked_demand_keys: set[tuple[str, int, str]] = set()
    linked_supply_keys: set[tuple[str, int, str]] = set()
    for family, routes in family_routes.items():
        for route_a, route_b in combinations(routes, 2):
            common_directions = sorted(
                {
                    direction
                    for candidate_route, direction in pattern_lookup
                    if candidate_route == route_a
                }
                & {
                    direction
                    for candidate_route, direction in pattern_lookup
                    if candidate_route == route_b
                }
            )
            for direction_id in common_directions:
                pattern_a = pattern_lookup[(route_a, direction_id)]
                pattern_b = pattern_lookup[(route_b, direction_id)]
                stops_a = tuple(pattern_a.stop_pattern)
                stops_b = tuple(pattern_b.stop_pattern)
                set_a = set(stops_a)
                set_b = set(stops_b)
                shared_stops = len(set_a & set_b)
                union_stops = len(set_a | set_b)
                stop_jaccard = (
                    shared_stops / union_stops * 100
                    if union_stops
                    else 0.0
                )
                shorter = min(len(stops_a), len(stops_b))
                lcs_length = _longest_common_subsequence_length(
                    stops_a,
                    stops_b,
                )
                ordered_containment = (
                    lcs_length / shorter * 100 if shorter else 0.0
                )

                destination_a = str(
                    catalog_lookup.get(
                        (route_a, direction_id),
                        "N/D",
                    )
                )
                destination_b = str(
                    catalog_lookup.get(
                        (route_b, direction_id),
                        "N/D",
                    )
                )
                same_destination = (
                    _normalise_text(destination_a)
                    == _normalise_text(destination_b)
                )
                shared_terminal = bool(
                    stops_a
                    and stops_b
                    and (
                        stops_a[0] == stops_b[0]
                        or stops_a[-1] == stops_b[-1]
                    )
                )

                supply_a = _lookup(supply, route_a, direction_id)
                supply_b = _lookup(supply, route_b, direction_id)
                crosswalk_a = _lookup(
                    crosswalk, route_a, direction_id
                )
                crosswalk_b = _lookup(
                    crosswalk, route_b, direction_id
                )
                code_families_a = (
                    _split_joined(
                        supply_a.get("supply_code_families", "")
                    )
                    | _split_joined(
                        crosswalk_a.get(
                            "crosswalk_code_families", ""
                        )
                    )
                )
                code_families_b = (
                    _split_joined(
                        supply_b.get("supply_code_families", "")
                    )
                    | _split_joined(
                        crosswalk_b.get(
                            "crosswalk_code_families", ""
                        )
                    )
                )
                common_code_families = (
                    code_families_a & code_families_b
                )
                business_units_a = _split_joined(
                    supply_a.get("business_units", "")
                )
                business_units_b = _split_joined(
                    supply_b.get("business_units", "")
                )
                same_business_unit = bool(
                    business_units_a & business_units_b
                )
                orientation = _exception_orientation(
                    exceptions,
                    route_a,
                    route_b,
                    direction_id,
                )
                complementary_periods = list(
                    orientation["periods"]
                )
                complementary_coverage = float(
                    orientation["coverage"]
                )
                if complementary_periods:
                    demand_route = str(
                        orientation["demand_route"]
                    )
                    supply_route = str(
                        orientation["supply_route"]
                    )
                    linked_demand_keys.update(
                        (
                            demand_route,
                            direction_id,
                            period_code,
                        )
                        for period_code in complementary_periods
                    )
                    linked_supply_keys.update(
                        (
                            supply_route,
                            direction_id,
                            period_code,
                        )
                        for period_code in complementary_periods
                    )

                score = (
                    ordered_containment * 0.45
                    + stop_jaccard * 0.10
                    + (10.0 if same_destination else 0.0)
                    + (5.0 if shared_terminal else 0.0)
                    + (10.0 if common_code_families else 0.0)
                    + (5.0 if same_business_unit else 0.0)
                    + complementary_coverage * 0.15
                )
                level = _relation_level(score)
                candidate_rows.append(
                    {
                        "period": period,
                        "reference_date": supply_reference_date,
                        "day_type": selected_day_type,
                        "route_family": str(family),
                        "route_a": route_a,
                        "route_b": route_b,
                        "direction_id": direction_id,
                        "destination_a": destination_a,
                        "destination_b": destination_b,
                        "representative_trip_a": str(pattern_a.trip_id),
                        "representative_trip_b": str(pattern_b.trip_id),
                        "pattern_trip_templates_a": int(
                            pattern_a.pattern_trip_templates
                        ),
                        "pattern_trip_templates_b": int(
                            pattern_b.pattern_trip_templates
                        ),
                        "direction_trip_templates_a": int(
                            pattern_a.direction_trip_templates
                        ),
                        "direction_trip_templates_b": int(
                            pattern_b.direction_trip_templates
                        ),
                        "stops_a": len(stops_a),
                        "stops_b": len(stops_b),
                        "shared_stops": shared_stops,
                        "stop_jaccard_pct": round(stop_jaccard, 4),
                        "ordered_stop_containment_pct": round(
                            ordered_containment, 4
                        ),
                        "same_destination": same_destination,
                        "shared_terminal": shared_terminal,
                        "operational_code_family_match": bool(
                            common_code_families
                        ),
                        "common_operational_code_families": _joined(
                            common_code_families
                        ),
                        "same_business_unit": same_business_unit,
                        "business_units_a": _joined(business_units_a),
                        "business_units_b": _joined(business_units_b),
                        "mapping_methods_a": str(
                            crosswalk_a.get("mapping_methods", "")
                        ),
                        "mapping_methods_b": str(
                            crosswalk_b.get("mapping_methods", "")
                        ),
                        "demand_exception_route": orientation[
                            "demand_route"
                        ],
                        "supply_exception_route": orientation[
                            "supply_route"
                        ],
                        "complementary_periods": "|".join(
                            complementary_periods
                        ),
                        "complementary_period_count": len(
                            complementary_periods
                        ),
                        "complementary_period_coverage_pct": round(
                            complementary_coverage, 4
                        ),
                        "complementary_average_boardings": round(
                            float(orientation["boardings"]), 4
                        ),
                        "complementary_scheduled_departures": round(
                            float(orientation["departures"]), 4
                        ),
                        "relation_score": round(score, 4),
                        "relation_level": level,
                        "recommended_use": _recommended_use(
                            level,
                            len(complementary_periods),
                        ),
                    }
                )

    candidates = pd.DataFrame(candidate_rows)
    if candidates.empty:
        raise RouteVariantAuditError(
            "No se pudieron construir candidatos con patrones GTFS."
        )
    candidates = candidates[
        [field.name for field in VARIANT_CANDIDATE_SCHEMA]
    ].sort_values(
        [
            "relation_score",
            "route_family",
            "route_a",
            "route_b",
            "direction_id",
        ],
        ascending=[False, True, True, True, True],
        kind="stable",
    ).reset_index(drop=True)

    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    period_token = period.replace("-", "_")
    date_token = supply_reference_date.replace("-", "_")
    day_token = selected_day_type.lower()
    stem = (
        f"route_variant_candidates_{period_token}_{date_token}_"
        f"{day_token}"
    )
    output_path = processed_dir / f"{stem}.parquet"
    csv_path = processed_dir / f"{stem}.csv"
    report_path = reports_dir / f"{stem}.json"
    table = pa.Table.from_pandas(
        candidates,
        schema=VARIANT_CANDIDATE_SCHEMA,
        preserve_index=False,
        safe=True,
    )
    pq.write_table(table, output_path, compression="zstd")
    candidates.to_csv(csv_path, index=False, encoding="utf-8-sig")

    complementary = candidates[
        "complementary_period_count"
    ].gt(0)
    exception_keys = pd.Series(
        list(
            zip(
                exceptions["route_id"].astype(str),
                exceptions["direction_id"].astype(int),
                exceptions["period_code"].astype(str),
                strict=True,
            )
        ),
        index=exceptions.index,
    )
    linked_demand_boardings = float(
        exceptions.loc[
            exceptions["exception_type"].eq(DEMAND_WITHOUT_SUPPLY)
            & exception_keys.isin(linked_demand_keys),
            "average_boardings",
        ].sum()
    )
    linked_supply_departures = float(
        exceptions.loc[
            exceptions["exception_type"].eq(SUPPLY_WITHOUT_DEMAND)
            & exception_keys.isin(linked_supply_keys),
            "scheduled_departures",
        ].sum()
    )
    result = RouteVariantAuditResult(
        trip_sequence_path=str(trip_sequence_path),
        route_catalog_path=str(route_catalog_path),
        supply_path=str(supply_path),
        crosswalk_path=str(crosswalk_path),
        exception_path=str(exception_path),
        output_path=str(output_path),
        csv_path=str(csv_path),
        report_path=str(report_path),
        period=period,
        reference_date=supply_reference_date,
        day_type=selected_day_type,
        candidate_families=int(
            candidates["route_family"].nunique()
        ),
        candidate_rows=int(len(candidates)),
        high_relation_rows=int(
            candidates["relation_level"].eq("HIGH").sum()
        ),
        medium_relation_rows=int(
            candidates["relation_level"].eq("MEDIUM").sum()
        ),
        low_relation_rows=int(
            candidates["relation_level"].eq("LOW").sum()
        ),
        complementary_candidate_rows=int(complementary.sum()),
        complementary_average_boardings=round(
            linked_demand_boardings,
            4,
        ),
        complementary_scheduled_departures=round(
            linked_supply_departures,
            4,
        ),
        score_thresholds={
            "high": HIGH_RELATION_SCORE,
            "medium": MEDIUM_RELATION_SCORE,
        },
        score_components={
            "ordered_stop_containment": 45.0,
            "stop_jaccard": 10.0,
            "same_destination": 10.0,
            "shared_terminal": 5.0,
            "operational_code_family_match": 10.0,
            "same_business_unit": 5.0,
            "complementary_exception_coverage": 15.0,
        },
        top_candidates=_top_candidates(candidates, top_n),
        automatic_reassignment_allowed=False,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
