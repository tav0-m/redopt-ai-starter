from __future__ import annotations

import json
import unicodedata
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd

STAGE_MODE_MAPPING = {
    "BUS": "BUS",
    "ZP": "BUS",
    "METRO": "METRO",
    "TREN": "TREN",
    "METROTREN": "TREN",
}


class StageDemandComparisonError(ValueError):
    """Indica que las dos fuentes no se pueden comparar de forma válida."""


@dataclass(frozen=True)
class StageDemandComparison:
    period: str
    day_type: str
    stage_dates: list[str]
    tolerance_pct: float
    total_stage_daily_average: float
    total_reference_average: float
    total_difference_pct: float
    total_within_tolerance: bool
    by_mode: list[dict[str, object]]
    report_path: str


def _normalise_token(value: object) -> str:
    token = str(value).strip()
    return "".join(
        character
        for character in unicodedata.normalize("NFKD", token)
        if not unicodedata.combining(character)
    ).upper()


def _require_columns(
    frame: pd.DataFrame,
    required: set[str],
    source_name: str,
) -> None:
    missing = sorted(required - set(frame.columns))
    if missing:
        raise StageDemandComparisonError(
            f"{source_name}: faltan columnas: {', '.join(missing)}"
        )


def _difference_pct(actual: float, reference: float) -> float:
    if reference == 0:
        if actual == 0:
            return 0.0
        raise StageDemandComparisonError(
            "No se puede calcular variación porcentual contra referencia cero."
        )
    return (actual / reference - 1.0) * 100


def compare_stage_to_reference_demand(
    stage_path: Path,
    demand_path: Path,
    reports_dir: Path,
    *,
    day_type: str = "LABORAL",
    tolerance_pct: float = 5.0,
) -> StageDemandComparison:
    """Compara el promedio diario de etapas con la matriz agregada oficial."""
    if tolerance_pct < 0:
        raise ValueError("tolerance_pct no puede ser negativo.")
    if not stage_path.exists():
        raise StageDemandComparisonError(
            f"No existe el Parquet de etapas: {stage_path}"
        )
    if not demand_path.exists():
        raise StageDemandComparisonError(
            f"No existe el Parquet de demanda: {demand_path}"
        )

    selected_day_type = _normalise_token(day_type)
    stage = pd.read_parquet(
        stage_path,
        columns=[
            "period",
            "service_date",
            "day_type",
            "mode",
            "expanded_boardings",
        ],
    )
    demand = pd.read_parquet(
        demand_path,
        columns=["period", "day_type", "mode", "average_boardings"],
    )
    _require_columns(
        stage,
        {
            "period",
            "service_date",
            "day_type",
            "mode",
            "expanded_boardings",
        },
        stage_path.name,
    )
    _require_columns(
        demand,
        {"period", "day_type", "mode", "average_boardings"},
        demand_path.name,
    )

    stage["day_type"] = stage["day_type"].map(_normalise_token)
    demand["day_type"] = demand["day_type"].map(_normalise_token)
    stage = stage.loc[stage["day_type"].eq(selected_day_type)].copy()
    demand = demand.loc[demand["day_type"].eq(selected_day_type)].copy()
    if stage.empty:
        available = sorted(
            pd.read_parquet(stage_path, columns=["day_type"])[
                "day_type"
            ].map(_normalise_token).unique()
        )
        raise StageDemandComparisonError(
            f"No hay etapas para {selected_day_type}. "
            f"Disponibles: {', '.join(available)}"
        )
    if demand.empty:
        available = sorted(
            pd.read_parquet(demand_path, columns=["day_type"])[
                "day_type"
            ].map(_normalise_token).unique()
        )
        raise StageDemandComparisonError(
            f"No hay demanda de referencia para {selected_day_type}. "
            f"Disponibles: {', '.join(available)}"
        )

    stage_periods = set(stage["period"].dropna().astype(str))
    demand_periods = set(demand["period"].dropna().astype(str))
    if len(stage_periods) != 1 or len(demand_periods) != 1:
        raise StageDemandComparisonError(
            "Cada fuente debe contener exactamente un período."
        )
    period = next(iter(stage_periods))
    demand_period = next(iter(demand_periods))
    if period != demand_period:
        raise StageDemandComparisonError(
            f"Los períodos no coinciden: etapas {period}, "
            f"referencia {demand_period}."
        )

    stage["comparison_mode"] = (
        stage["mode"].map(_normalise_token).map(STAGE_MODE_MAPPING)
    )
    unknown_stage_modes = sorted(
        stage.loc[stage["comparison_mode"].isna(), "mode"]
        .dropna()
        .astype(str)
        .unique()
    )
    if unknown_stage_modes:
        raise StageDemandComparisonError(
            "Modos de etapas sin homologación: "
            + ", ".join(unknown_stage_modes)
        )
    demand["comparison_mode"] = demand["mode"].map(_normalise_token)

    stage_dates = sorted(stage["service_date"].astype(str).unique())
    daily_by_mode = (
        stage.groupby(
            ["service_date", "comparison_mode"],
            as_index=False,
        )["expanded_boardings"]
        .sum()
        .pivot(
            index="service_date",
            columns="comparison_mode",
            values="expanded_boardings",
        )
        .fillna(0.0)
    )
    stage_average = daily_by_mode.mean(axis=0)
    reference_average = demand.groupby("comparison_mode")[
        "average_boardings"
    ].sum()

    modes = sorted(set(stage_average.index) | set(reference_average.index))
    rows: list[dict[str, object]] = []
    for mode in modes:
        stage_value = float(stage_average.get(mode, 0.0))
        reference_value = float(reference_average.get(mode, 0.0))
        difference_pct = _difference_pct(stage_value, reference_value)
        rows.append(
            {
                "mode": mode,
                "stage_daily_average": round(stage_value, 4),
                "reference_average": round(reference_value, 4),
                "difference": round(stage_value - reference_value, 4),
                "difference_pct": round(difference_pct, 4),
                "within_tolerance": abs(difference_pct) <= tolerance_pct,
            }
        )

    total_stage = float(stage_average.sum())
    total_reference = float(reference_average.sum())
    total_difference_pct = _difference_pct(total_stage, total_reference)
    reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = (
        reports_dir
        / (
            "stage_demand_comparison_"
            f"{period.replace('-', '_')}_{selected_day_type.lower()}.json"
        )
    )
    result = StageDemandComparison(
        period=period,
        day_type=selected_day_type,
        stage_dates=stage_dates,
        tolerance_pct=tolerance_pct,
        total_stage_daily_average=round(total_stage, 4),
        total_reference_average=round(total_reference, 4),
        total_difference_pct=round(total_difference_pct, 4),
        total_within_tolerance=(
            abs(total_difference_pct) <= tolerance_pct
        ),
        by_mode=rows,
        report_path=str(report_path),
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
