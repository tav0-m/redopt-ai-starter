from __future__ import annotations

import json
import unicodedata
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd

REQUIRED_COLUMNS = {
    "period",
    "day_type",
    "mode",
    "stop_internal_id",
    "stop_id",
    "commune",
    "time_slot",
    "half_hour_index",
    "average_boardings",
    "matched_to_gtfs",
    "matched_to_current_gtfs",
    "gtfs_match_status",
    "gtfs_reference",
}


class DemandSummaryError(ValueError):
    """Indica que no es posible construir un resumen de demanda válido."""


@dataclass(frozen=True)
class DemandSummary:
    source_path: str
    report_path: str
    period: str
    day_type: str
    total_average_boardings: float
    peak_time_slot: str
    peak_average_boardings: float
    bus_row_coverage_pct: float
    bus_demand_coverage_pct: float
    bus_current_row_coverage_pct: float
    bus_current_demand_coverage_pct: float
    historical_bus_rows: int
    historical_bus_average_boardings: float
    unassigned_bus_rows: int
    unassigned_bus_average_boardings: float
    unmatched_bus_rows: int
    unmatched_bus_average_boardings: float
    by_mode: list[dict[str, object]]
    top_communes: list[dict[str, object]]
    top_bus_stops: list[dict[str, object]]
    gtfs_status_breakdown: list[dict[str, object]]
    bus_match_exceptions: list[dict[str, object]]


def _normalize_category(value: str) -> str:
    decomposed = unicodedata.normalize("NFKD", value.strip())
    return "".join(
        character
        for character in decomposed
        if not unicodedata.combining(character)
    ).upper()


def _records(frame: pd.DataFrame) -> list[dict[str, object]]:
    return json.loads(
        frame.to_json(
            orient="records",
            force_ascii=False,
            double_precision=4,
        )
    )


def build_demand_summary(
    source_path: Path,
    reports_dir: Path,
    *,
    day_type: str = "LABORAL",
    top_n: int = 10,
) -> DemandSummary:
    """Construye KPIs auditables para un tipo de día representativo."""
    if top_n < 1:
        raise ValueError("top_n debe ser mayor que cero.")
    if not source_path.exists():
        raise FileNotFoundError(source_path)

    frame = pd.read_parquet(source_path)
    missing_columns = sorted(REQUIRED_COLUMNS.difference(frame.columns))
    if missing_columns:
        raise DemandSummaryError(
            f"Faltan columnas requeridas: {missing_columns}."
        )
    periods = sorted(frame["period"].dropna().astype(str).unique())
    if len(periods) != 1:
        raise DemandSummaryError(
            "El Parquet debe contener exactamente un período; "
            f"se encontraron: {periods}."
        )

    selected_day_type = _normalize_category(day_type)
    available_day_types = sorted(
        frame["day_type"].dropna().astype(str).unique()
    )
    selected = frame.loc[
        frame["day_type"].astype(str).eq(selected_day_type)
    ].copy()
    if selected.empty:
        raise DemandSummaryError(
            f"No existe el tipo de día '{day_type}'. "
            f"Disponibles: {', '.join(available_day_types)}."
        )

    total_boardings = float(selected["average_boardings"].sum())
    by_mode = (
        selected.groupby("mode", as_index=False, dropna=False)[
            "average_boardings"
        ]
        .sum()
        .sort_values("average_boardings", ascending=False)
    )
    by_mode["share_pct"] = (
        by_mode["average_boardings"] / total_boardings * 100
    ).round(4)
    by_mode["average_boardings"] = by_mode[
        "average_boardings"
    ].round(4)

    time_profile = (
        selected.groupby(
            ["half_hour_index", "time_slot"],
            as_index=False,
        )["average_boardings"]
        .sum()
        .sort_values(
            ["average_boardings", "half_hour_index"],
            ascending=[False, True],
            kind="stable",
        )
    )
    peak = time_profile.iloc[0]

    top_communes = (
        selected.groupby("commune", as_index=False, dropna=False)[
            "average_boardings"
        ]
        .sum()
        .sort_values(
            ["average_boardings", "commune"],
            ascending=[False, True],
            kind="stable",
        )
        .head(top_n)
    )
    top_communes["average_boardings"] = top_communes[
        "average_boardings"
    ].round(4)

    bus = selected.loc[selected["mode"].eq("BUS")].copy()
    bus_boardings = float(bus["average_boardings"].sum())
    bus_matched = bus.loc[bus["matched_to_gtfs"].fillna(False)]
    bus_current = bus.loc[
        bus["matched_to_current_gtfs"].fillna(False)
    ]
    bus_row_coverage_pct = (
        len(bus_matched) / len(bus) * 100 if len(bus) else 0.0
    )
    bus_demand_coverage_pct = (
        float(bus_matched["average_boardings"].sum())
        / bus_boardings
        * 100
        if bus_boardings
        else 0.0
    )
    bus_current_row_coverage_pct = (
        len(bus_current) / len(bus) * 100 if len(bus) else 0.0
    )
    bus_current_demand_coverage_pct = (
        float(bus_current["average_boardings"].sum())
        / bus_boardings
        * 100
        if bus_boardings
        else 0.0
    )

    real_bus_stops = bus.loc[
        bus["gtfs_match_status"].ne("UNASSIGNED")
    ]
    top_bus_stops = (
        real_bus_stops.groupby(
            ["stop_id", "stop_internal_id", "commune"],
            as_index=False,
            dropna=False,
        )["average_boardings"]
        .sum()
        .sort_values(
            ["average_boardings", "stop_id"],
            ascending=[False, True],
            kind="stable",
        )
        .head(top_n)
    )
    top_bus_stops["average_boardings"] = top_bus_stops[
        "average_boardings"
    ].round(4)

    historical_bus = bus.loc[
        bus["gtfs_match_status"].eq("HISTORICAL")
    ]
    unassigned_bus = bus.loc[
        bus["gtfs_match_status"].eq("UNASSIGNED")
    ]
    unmatched_bus = bus.loc[
        bus["gtfs_match_status"].eq("UNMATCHED")
    ]
    gtfs_status_breakdown = (
        bus.groupby("gtfs_match_status", as_index=False, dropna=False)
        .agg(
            rows=("average_boardings", "size"),
            average_boardings=("average_boardings", "sum"),
        )
        .sort_values(
            ["average_boardings", "gtfs_match_status"],
            ascending=[False, True],
            kind="stable",
        )
    )
    gtfs_status_breakdown["share_pct"] = (
        gtfs_status_breakdown["average_boardings"]
        / bus_boardings
        * 100
    ).round(4)
    gtfs_status_breakdown["average_boardings"] = (
        gtfs_status_breakdown["average_boardings"].round(4)
    )

    bus_match_exceptions = (
        bus.loc[bus["gtfs_match_status"].ne("CURRENT")]
        .groupby(
            [
                "gtfs_match_status",
                "gtfs_reference",
                "stop_id",
                "stop_internal_id",
                "commune",
            ],
            as_index=False,
            dropna=False,
        )
        .agg(
            rows=("average_boardings", "size"),
            average_boardings=("average_boardings", "sum"),
        )
        .sort_values(
            ["gtfs_match_status", "average_boardings", "stop_id"],
            ascending=[True, False, True],
            kind="stable",
        )
    )
    bus_match_exceptions["average_boardings"] = bus_match_exceptions[
        "average_boardings"
    ].round(4)

    reports_dir.mkdir(parents=True, exist_ok=True)
    period = periods[0]
    report_path = reports_dir / (
        "demand_summary_"
        f"{period.replace('-', '_')}_{selected_day_type.lower()}.json"
    )
    result = DemandSummary(
        source_path=str(source_path.resolve()),
        report_path=str(report_path.resolve()),
        period=period,
        day_type=selected_day_type,
        total_average_boardings=round(total_boardings, 4),
        peak_time_slot=str(peak["time_slot"]),
        peak_average_boardings=round(
            float(peak["average_boardings"]),
            4,
        ),
        bus_row_coverage_pct=round(bus_row_coverage_pct, 4),
        bus_demand_coverage_pct=round(bus_demand_coverage_pct, 4),
        bus_current_row_coverage_pct=round(
            bus_current_row_coverage_pct,
            4,
        ),
        bus_current_demand_coverage_pct=round(
            bus_current_demand_coverage_pct,
            4,
        ),
        historical_bus_rows=len(historical_bus),
        historical_bus_average_boardings=round(
            float(historical_bus["average_boardings"].sum()),
            4,
        ),
        unassigned_bus_rows=len(unassigned_bus),
        unassigned_bus_average_boardings=round(
            float(unassigned_bus["average_boardings"].sum()),
            4,
        ),
        unmatched_bus_rows=len(unmatched_bus),
        unmatched_bus_average_boardings=round(
            float(unmatched_bus["average_boardings"].sum()),
            4,
        ),
        by_mode=_records(by_mode),
        top_communes=_records(top_communes),
        top_bus_stops=_records(top_bus_stops),
        gtfs_status_breakdown=_records(gtfs_status_breakdown),
        bus_match_exceptions=_records(bus_match_exceptions),
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
