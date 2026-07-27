from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds


class RouteDemandError(ValueError):
    """Indica que no es posible resumir la demanda del recorrido."""


@dataclass(frozen=True)
class RouteDemandSummary:
    period: str
    day_type: str
    route_id: str
    selected_direction_id: int | None
    service_dates: list[str]
    average_boardings: float
    directions: list[dict[str, object]]
    report_path: str


def _normalise_token(value: object) -> str:
    token = str(value).strip()
    return "".join(
        character
        for character in unicodedata.normalize("NFKD", token)
        if not unicodedata.combining(character)
    ).upper()


def _available_route_text(frame: pd.DataFrame, limit: int = 20) -> str:
    routes = sorted(
        frame["route_id"].dropna().astype(str).unique(),
        key=str.casefold,
    )
    preview = ", ".join(routes[:limit])
    if len(routes) > limit:
        preview += ", ..."
    return preview


def _destination_lookup(
    route_catalog_path: Path,
    route_id: str,
) -> dict[int, str]:
    catalog = pd.read_csv(
        route_catalog_path,
        dtype={"route_id": "string", "direction_id": "Int64"},
    )
    selected = catalog.loc[
        catalog["route_id"].astype("string").str.casefold().eq(
            route_id.casefold()
        )
    ]
    return {
        int(row.direction_id): str(row.primary_destination)
        for row in selected.dropna(
            subset=["direction_id", "primary_destination"]
        ).itertuples(index=False)
    }


def _load_selected_stages(
    stage_path: Path,
    technical_codes: list[str],
    day_type: str,
) -> pd.DataFrame:
    dataset = ds.dataset(stage_path, format="parquet")
    filter_expression = (
        ds.field("technical_service_code").isin(technical_codes)
        & (ds.field("day_type") == day_type)
    )
    table = dataset.to_table(
        columns=[
            "service_date",
            "day_type",
            "technical_service_code",
            "stop_id",
            "commune",
            "time_slot",
            "half_hour_index",
            "observed_stage_records",
            "expanded_boardings",
        ],
        filter=filter_expression,
    )
    return table.to_pandas()


def _safe_report_token(value: str) -> str:
    token = re.sub(r"[^A-Za-z0-9_-]+", "_", value.strip())
    return token.strip("_") or "route"


def build_route_demand_summary(
    stage_path: Path,
    crosswalk_path: Path,
    route_catalog_path: Path,
    reports_dir: Path,
    *,
    route_query: str,
    day_type: str = "LABORAL",
    direction_id: int | None = None,
    top_n: int = 10,
) -> RouteDemandSummary:
    """Resume subidas expandidas de un recorrido comercial y sus sentidos."""
    if top_n < 1:
        raise ValueError("top_n debe ser mayor que cero.")
    if direction_id not in {None, 0, 1}:
        raise RouteDemandError("direction_id debe ser 0 o 1.")
    for path, label in (
        (stage_path, "Parquet de etapas"),
        (crosswalk_path, "homologación de servicios"),
        (route_catalog_path, "catálogo de recorridos"),
    ):
        if not path.exists():
            raise RouteDemandError(f"No existe {label}: {path}")

    selected_day_type = _normalise_token(day_type)
    crosswalk = pd.read_parquet(
        crosswalk_path,
        columns=[
            "period",
            "technical_service_code",
            "route_id",
            "direction_id",
            "matched_to_operations",
        ],
    )
    mapped = crosswalk.loc[
        crosswalk["matched_to_operations"]
        & crosswalk["route_id"].notna()
        & crosswalk["direction_id"].notna()
    ].copy()
    query = route_query.strip().casefold()
    selected_mapping = mapped.loc[
        mapped["route_id"].astype(str).str.casefold().eq(query)
    ].copy()
    if selected_mapping.empty:
        raise RouteDemandError(
            f"No se encontró el recorrido '{route_query}' en la "
            "homologación. Ejemplos disponibles: "
            f"{_available_route_text(mapped)}"
        )
    canonical_routes = selected_mapping["route_id"].astype(str).unique()
    if len(canonical_routes) != 1:
        raise RouteDemandError(
            "La consulta coincide con más de un identificador canónico."
        )
    route_id = canonical_routes[0]
    if direction_id is not None:
        selected_mapping = selected_mapping.loc[
            selected_mapping["direction_id"].astype(int).eq(direction_id)
        ]
        if selected_mapping.empty:
            available = sorted(
                mapped.loc[
                    mapped["route_id"].astype(str).str.casefold().eq(query),
                    "direction_id",
                ]
                .dropna()
                .astype(int)
                .unique()
            )
            raise RouteDemandError(
                f"El recorrido {route_id} no tiene sentido {direction_id}. "
                f"Disponibles: {', '.join(map(str, available))}"
            )

    periods = sorted(
        set(selected_mapping["period"].dropna().astype(str))
    )
    if len(periods) != 1:
        raise RouteDemandError(
            "La homologación debe contener exactamente un período."
        )
    period = periods[0]
    code_mapping = selected_mapping[
        ["technical_service_code", "direction_id"]
    ].drop_duplicates()
    technical_codes = sorted(
        code_mapping["technical_service_code"].astype(str).unique()
    )
    stage = _load_selected_stages(
        stage_path,
        technical_codes,
        selected_day_type,
    )
    if stage.empty:
        raise RouteDemandError(
            f"No hay etapas de {route_id} para {selected_day_type}."
        )
    stage = stage.merge(
        code_mapping,
        on="technical_service_code",
        how="inner",
        validate="many_to_one",
    )
    service_dates = sorted(stage["service_date"].astype(str).unique())
    number_of_days = len(service_dates)
    if number_of_days == 0:
        raise RouteDemandError("No hay fechas para calcular el promedio.")

    destinations = _destination_lookup(route_catalog_path, route_id)
    direction_rows: list[dict[str, object]] = []
    for current_direction, frame in stage.groupby(
        "direction_id",
        sort=True,
    ):
        current_direction = int(current_direction)
        daily = frame.groupby("service_date")[
            "expanded_boardings"
        ].sum()
        by_time = (
            frame.groupby(
                ["time_slot", "half_hour_index"],
                as_index=False,
            )["expanded_boardings"]
            .sum()
            .assign(
                average_boardings=lambda data: (
                    data["expanded_boardings"] / number_of_days
                )
            )
            .sort_values(
                ["average_boardings", "half_hour_index"],
                ascending=[False, True],
                kind="stable",
            )
        )
        peak = by_time.iloc[0]
        stops = (
            frame.groupby(
                ["stop_id", "commune"],
                as_index=False,
                dropna=False,
            )["expanded_boardings"]
            .sum()
            .assign(
                average_boardings=lambda data: (
                    data["expanded_boardings"] / number_of_days
                )
            )
            .sort_values(
                ["average_boardings", "stop_id"],
                ascending=[False, True],
                kind="stable",
            )
            .head(top_n)
        )
        direction_rows.append(
            {
                "direction_id": current_direction,
                "destination": destinations.get(
                    current_direction,
                    "N/D",
                ),
                "service_days": int(daily.size),
                "technical_service_codes": int(
                    frame["technical_service_code"].nunique()
                ),
                "average_boardings": round(float(daily.mean()), 4),
                "peak_time_slot": str(peak["time_slot"]),
                "peak_average_boardings": round(
                    float(peak["average_boardings"]),
                    4,
                ),
                "top_stops": [
                    {
                        "stop_id": (
                            None
                            if pd.isna(row.stop_id)
                            else str(row.stop_id)
                        ),
                        "commune": (
                            None
                            if pd.isna(row.commune)
                            else str(row.commune)
                        ),
                        "average_boardings": round(
                            float(row.average_boardings),
                            4,
                        ),
                    }
                    for row in stops.itertuples(index=False)
                ],
            }
        )

    average_boardings = float(
        stage.groupby("service_date")["expanded_boardings"].sum().mean()
    )
    reports_dir.mkdir(parents=True, exist_ok=True)
    direction_token = (
        f"_sentido_{direction_id}" if direction_id is not None else ""
    )
    report_path = (
        reports_dir
        / (
            f"route_demand_{period.replace('-', '_')}_"
            f"{_safe_report_token(route_id)}{direction_token}_"
            f"{selected_day_type.lower()}.json"
        )
    )
    result = RouteDemandSummary(
        period=period,
        day_type=selected_day_type,
        route_id=route_id,
        selected_direction_id=direction_id,
        service_dates=service_dates,
        average_boardings=round(average_boardings, 4),
        directions=direction_rows,
        report_path=str(report_path),
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
