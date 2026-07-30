from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


DEMAND_WITHOUT_SUPPLY = "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
SUPPLY_WITHOUT_DEMAND = "SUPPLY_WITHOUT_OBSERVED_BOARDINGS"
EXCEPTION_TYPES = {DEMAND_WITHOUT_SUPPLY, SUPPLY_WITHOUT_DEMAND}

HIGH_DEMAND_PRIORITY_THRESHOLD = 100.0
MEDIUM_DEMAND_PRIORITY_THRESHOLD = 20.0
HIGH_SUPPLY_PRIORITY_THRESHOLD = 10.0
MEDIUM_SUPPLY_PRIORITY_THRESHOLD = 5.0

REQUIRED_COLUMNS = {
    "period",
    "reference_date",
    "day_type",
    "route_id",
    "direction_id",
    "destination",
    "period_code",
    "period_order",
    "start_time",
    "end_time",
    "average_boardings",
    "high_confidence_average_boardings",
    "high_confidence_demand_share_pct",
    "mapping_confidence",
    "scheduled_departures",
    "diagnostic_status",
    "matched_to_current_gtfs",
    "direction_in_current_gtfs",
}

NETWORK_EXCEPTION_SCHEMA = pa.schema(
    [
        ("period", pa.string()),
        ("reference_date", pa.string()),
        ("day_type", pa.string()),
        ("exception_type", pa.string()),
        ("probable_cause_code", pa.string()),
        ("probable_cause", pa.string()),
        ("evidence_level", pa.string()),
        ("audit_priority", pa.string()),
        ("route_id", pa.string()),
        ("direction_id", pa.int8()),
        ("destination", pa.string()),
        ("period_code", pa.string()),
        ("period_order", pa.int8()),
        ("start_time", pa.string()),
        ("end_time", pa.string()),
        ("average_boardings", pa.float64()),
        ("high_confidence_average_boardings", pa.float64()),
        ("high_confidence_demand_share_pct", pa.float64()),
        ("scheduled_departures", pa.float64()),
        ("mapping_confidence", pa.string()),
        ("matched_to_reference_gtfs", pa.bool_()),
        ("direction_in_reference_gtfs", pa.bool_()),
        ("route_direction_average_boardings", pa.float64()),
        ("route_direction_scheduled_departures", pa.float64()),
        ("route_direction_observed_periods", pa.int8()),
        ("route_direction_scheduled_periods", pa.int8()),
        ("impact_value", pa.float64()),
        ("impact_unit", pa.string()),
        ("evidence", pa.string()),
        ("recommended_action", pa.string()),
    ]
)

NETWORK_EXCEPTION_CASE_SCHEMA = pa.schema(
    [
        ("case_id", pa.string()),
        ("period", pa.string()),
        ("reference_date", pa.string()),
        ("day_type", pa.string()),
        ("review_workstream", pa.string()),
        ("workstream_description", pa.string()),
        ("exception_type", pa.string()),
        ("probable_cause_code", pa.string()),
        ("probable_cause", pa.string()),
        ("evidence_level", pa.string()),
        ("audit_priority", pa.string()),
        ("route_id", pa.string()),
        ("direction_id", pa.int8()),
        ("destination", pa.string()),
        ("exception_period_count", pa.int8()),
        ("exception_periods", pa.string()),
        ("exception_time_ranges", pa.string()),
        ("average_boardings", pa.float64()),
        ("high_confidence_average_boardings", pa.float64()),
        ("high_confidence_demand_share_pct", pa.float64()),
        ("scheduled_departures", pa.float64()),
        ("mapping_confidence", pa.string()),
        ("matched_to_reference_gtfs", pa.bool_()),
        ("direction_in_reference_gtfs", pa.bool_()),
        ("route_direction_average_boardings", pa.float64()),
        ("route_direction_scheduled_departures", pa.float64()),
        ("route_direction_observed_periods", pa.int8()),
        ("route_direction_scheduled_periods", pa.int8()),
        ("impact_value", pa.float64()),
        ("impact_unit", pa.string()),
        ("priority_threshold_multiple", pa.float64()),
        ("impact_share_of_route_direction_pct", pa.float64()),
        ("recommended_action", pa.string()),
        ("operational_decision_ready", pa.bool_()),
        ("automatic_action_allowed", pa.bool_()),
    ]
)

WORKSTREAM_DETAILS = {
    "DATA_INTEGRATION_REVIEW": (
        "Resolver primero homologación, sentido o presencia en el GTFS "
        "de referencia."
    ),
    "TEMPORAL_ALIGNMENT_REVIEW": (
        "Contrastar períodos, horarios y vigencias antes de evaluar oferta."
    ),
    "DEMAND_COVERAGE_REVIEW": (
        "Comprobar cobertura y códigos de demanda antes de interpretar cero."
    ),
}

CAUSE_WORKSTREAM = {
    "DIRECTION_NOT_IN_REFERENCE_GTFS": "DATA_INTEGRATION_REVIEW",
    "SERVICE_MAPPING_REVIEW_REQUIRED": "DATA_INTEGRATION_REVIEW",
    "SUPPLY_NOT_IN_REFERENCE_GTFS": "DATA_INTEGRATION_REVIEW",
    "NO_ACTIVE_SCHEDULE_FOR_DIRECTION": "TEMPORAL_ALIGNMENT_REVIEW",
    "PERIOD_SCHEDULE_MISMATCH": "TEMPORAL_ALIGNMENT_REVIEW",
    "PERIOD_WITHOUT_OBSERVED_DEMAND": "TEMPORAL_ALIGNMENT_REVIEW",
    "NO_OBSERVED_DEMAND_FOR_DIRECTION": "DEMAND_COVERAGE_REVIEW",
}

CAUSE_DETAILS = {
    "DIRECTION_NOT_IN_REFERENCE_GTFS": {
        "description": (
            "La demanda fue homologada a un sentido que no aparece en el "
            "GTFS de referencia."
        ),
        "evidence_level": "DIRECT_SIGNAL",
        "action": (
            "Revisar vigencia histórica del recorrido y la asignación de "
            "sentido antes de comparar con la oferta actual."
        ),
    },
    "SERVICE_MAPPING_REVIEW_REQUIRED": {
        "description": (
            "La demanda sin oferta depende total o parcialmente de una "
            "homologación de baja confianza."
        ),
        "evidence_level": "DIRECT_SIGNAL",
        "action": (
            "Auditar el código técnico en el crosswalk y confirmar "
            "recorrido y sentido con una regla directa."
        ),
    },
    "NO_ACTIVE_SCHEDULE_FOR_DIRECTION": {
        "description": (
            "Se observa demanda, pero el recorrido-sentido no tiene salidas "
            "programadas en ningún período del día de referencia."
        ),
        "evidence_level": "DIRECT_SIGNAL",
        "action": (
            "Comparar fechas de vigencia entre etapas y parámetros "
            "operacionales; revisar si el servicio cambió de código."
        ),
    },
    "PERIOD_SCHEDULE_MISMATCH": {
        "description": (
            "El recorrido-sentido tiene oferta en otros períodos, pero no "
            "en el período donde se observa demanda."
        ),
        "evidence_level": "DIAGNOSTIC_HYPOTHESIS",
        "action": (
            "Contrastar horarios de transacción, límites del período y "
            "parámetros vigentes; no inferir déficit de buses todavía."
        ),
    },
    "SUPPLY_NOT_IN_REFERENCE_GTFS": {
        "description": (
            "La oferta sin demanda corresponde a un servicio o sentido que "
            "no está respaldado por el GTFS de referencia."
        ),
        "evidence_level": "DIRECT_SIGNAL",
        "action": (
            "Revisar si es una variante operacional, un código histórico o "
            "una desalineación entre fuentes."
        ),
    },
    "NO_OBSERVED_DEMAND_FOR_DIRECTION": {
        "description": (
            "El recorrido-sentido tiene salidas, pero no registra demanda "
            "homologada en ningún período observado."
        ),
        "evidence_level": "DIRECT_SIGNAL",
        "action": (
            "Buscar códigos técnicos o variantes relacionadas en las etapas "
            "antes de interpretar la ausencia como demanda cero."
        ),
    },
    "PERIOD_WITHOUT_OBSERVED_DEMAND": {
        "description": (
            "El recorrido-sentido registra demanda en otros períodos, pero "
            "no en este bloque con oferta programada."
        ),
        "evidence_level": "DIAGNOSTIC_HYPOTHESIS",
        "action": (
            "Revisar cobertura de días, asignación temporal y volumen "
            "mínimo antes de evaluar la programación."
        ),
    },
}


class NetworkExceptionAuditError(ValueError):
    """Indica que no es posible auditar las excepciones de red."""


@dataclass(frozen=True)
class NetworkExceptionAuditResult:
    source_path: str
    output_path: str
    csv_path: str
    case_output_path: str
    case_csv_path: str
    report_path: str
    period: str
    reference_date: str
    day_type: str
    source_rows: int
    exception_rows: int
    exception_case_rows: int
    demand_without_supply_rows: int
    demand_without_supply_average_boardings: float
    demand_without_supply_share_of_network_pct: float
    high_confidence_demand_without_supply_rows: int
    high_confidence_demand_without_supply_average_boardings: float
    supply_without_demand_rows: int
    supply_without_demand_scheduled_departures: float
    supply_without_demand_share_of_network_pct: float
    priority_thresholds: dict[str, float]
    priority_counts: dict[str, int]
    case_priority_counts: dict[str, int]
    high_priority_case_rows: int
    operational_decision_ready_rows: int
    cause_summary: list[dict[str, object]]
    workstream_summary: list[dict[str, object]]
    top_cases: list[dict[str, object]]
    top_demand_without_supply: list[dict[str, object]]
    top_supply_without_demand: list[dict[str, object]]
    automatic_action_allowed: bool


def _unique_value(frame: pd.DataFrame, column: str) -> str:
    values = sorted(set(frame[column].dropna().astype(str)))
    if len(values) != 1:
        raise NetworkExceptionAuditError(
            f"El dataset debe contener un único valor en {column}."
        )
    return values[0]


def _pct(numerator: float, denominator: float) -> float:
    return 0.0 if denominator == 0 else numerator / denominator * 100


def _priority(
    exception_type: str,
    average_boardings: float,
    scheduled_departures: float,
) -> str:
    if exception_type == DEMAND_WITHOUT_SUPPLY:
        if average_boardings >= HIGH_DEMAND_PRIORITY_THRESHOLD:
            return "HIGH"
        if average_boardings >= MEDIUM_DEMAND_PRIORITY_THRESHOLD:
            return "MEDIUM"
        return "LOW"
    if scheduled_departures >= HIGH_SUPPLY_PRIORITY_THRESHOLD:
        return "HIGH"
    if scheduled_departures >= MEDIUM_SUPPLY_PRIORITY_THRESHOLD:
        return "MEDIUM"
    return "LOW"


def _probable_cause(row: object) -> str:
    if row.exception_type == DEMAND_WITHOUT_SUPPLY:
        if not bool(row.direction_in_current_gtfs):
            return "DIRECTION_NOT_IN_REFERENCE_GTFS"
        if str(row.mapping_confidence) != "HIGH":
            return "SERVICE_MAPPING_REVIEW_REQUIRED"
        if int(row.route_direction_scheduled_periods) == 0:
            return "NO_ACTIVE_SCHEDULE_FOR_DIRECTION"
        return "PERIOD_SCHEDULE_MISMATCH"

    if (
        not bool(row.matched_to_current_gtfs)
        or not bool(row.direction_in_current_gtfs)
    ):
        return "SUPPLY_NOT_IN_REFERENCE_GTFS"
    if int(row.route_direction_observed_periods) == 0:
        return "NO_OBSERVED_DEMAND_FOR_DIRECTION"
    return "PERIOD_WITHOUT_OBSERVED_DEMAND"


def _evidence(row: object) -> str:
    return (
        f"demanda_periodo={float(row.average_boardings):.4f}; "
        f"salidas_periodo={float(row.scheduled_departures):.4f}; "
        f"periodos_con_demanda="
        f"{int(row.route_direction_observed_periods)}; "
        f"periodos_con_oferta="
        f"{int(row.route_direction_scheduled_periods)}; "
        f"confianza_homologacion={row.mapping_confidence}; "
        f"sentido_gtfs_referencia="
        f"{bool(row.direction_in_current_gtfs)}"
    )


def _joined(values: pd.Series) -> str:
    return "|".join(
        sorted(
            {
                str(value).strip()
                for value in values
                if pd.notna(value) and str(value).strip()
            }
        )
    )


def _ordered_periods(group: pd.DataFrame) -> str:
    return "|".join(
        group.sort_values("period_order", kind="stable")[
            "period_code"
        ]
        .astype(str)
        .drop_duplicates()
        .tolist()
    )


def _ordered_time_ranges(group: pd.DataFrame) -> str:
    ordered = group.sort_values("period_order", kind="stable")
    values = (
        ordered["start_time"].astype(str)
        + "-"
        + ordered["end_time"].astype(str)
    )
    return "|".join(values.drop_duplicates().tolist())


def _case_id(
    exception_type: str,
    cause_code: str,
    route_id: str,
    direction_id: int,
) -> str:
    key = "|".join(
        [exception_type, cause_code, route_id, str(direction_id)]
    )
    return "EXC-" + hashlib.sha256(key.encode("utf-8")).hexdigest()[:12].upper()


def _build_exception_cases(
    exceptions: pd.DataFrame,
) -> pd.DataFrame:
    columns = [field.name for field in NETWORK_EXCEPTION_CASE_SCHEMA]
    if exceptions.empty:
        return pd.DataFrame(columns=columns)

    case_rows: list[dict[str, object]] = []
    grouped = exceptions.groupby(
        [
            "period",
            "reference_date",
            "day_type",
            "exception_type",
            "probable_cause_code",
            "route_id",
            "direction_id",
        ],
        dropna=False,
        sort=False,
    )
    for keys, group in grouped:
        (
            period,
            reference_date,
            day_type,
            exception_type,
            cause_code,
            route_id,
            direction_id,
        ) = keys
        details = CAUSE_DETAILS[str(cause_code)]
        boardings = float(group["average_boardings"].sum())
        high_confidence = float(
            group["high_confidence_average_boardings"].sum()
        )
        departures = float(group["scheduled_departures"].sum())
        impact = (
            boardings
            if str(exception_type) == DEMAND_WITHOUT_SUPPLY
            else departures
        )
        route_total = (
            float(group["route_direction_average_boardings"].iloc[0])
            if str(exception_type) == DEMAND_WITHOUT_SUPPLY
            else float(
                group[
                    "route_direction_scheduled_departures"
                ].iloc[0]
            )
        )
        workstream = CAUSE_WORKSTREAM[str(cause_code)]
        priority_threshold = (
            HIGH_DEMAND_PRIORITY_THRESHOLD
            if str(exception_type) == DEMAND_WITHOUT_SUPPLY
            else HIGH_SUPPLY_PRIORITY_THRESHOLD
        )
        case_rows.append(
            {
                "case_id": _case_id(
                    str(exception_type),
                    str(cause_code),
                    str(route_id),
                    int(direction_id),
                ),
                "period": str(period),
                "reference_date": str(reference_date),
                "day_type": str(day_type),
                "review_workstream": workstream,
                "workstream_description": WORKSTREAM_DETAILS[
                    workstream
                ],
                "exception_type": str(exception_type),
                "probable_cause_code": str(cause_code),
                "probable_cause": str(details["description"]),
                "evidence_level": str(details["evidence_level"]),
                "audit_priority": _priority(
                    str(exception_type),
                    boardings,
                    departures,
                ),
                "route_id": str(route_id),
                "direction_id": int(direction_id),
                "destination": _joined(group["destination"]),
                "exception_period_count": int(
                    group["period_code"].nunique()
                ),
                "exception_periods": _ordered_periods(group),
                "exception_time_ranges": _ordered_time_ranges(group),
                "average_boardings": round(boardings, 4),
                "high_confidence_average_boardings": round(
                    high_confidence,
                    4,
                ),
                "high_confidence_demand_share_pct": round(
                    _pct(high_confidence, boardings),
                    4,
                ),
                "scheduled_departures": round(departures, 4),
                "mapping_confidence": _joined(
                    group["mapping_confidence"]
                ),
                "matched_to_reference_gtfs": bool(
                    group["matched_to_reference_gtfs"].all()
                ),
                "direction_in_reference_gtfs": bool(
                    group["direction_in_reference_gtfs"].all()
                ),
                "route_direction_average_boardings": round(
                    float(
                        group[
                            "route_direction_average_boardings"
                        ].iloc[0]
                    ),
                    4,
                ),
                "route_direction_scheduled_departures": round(
                    float(
                        group[
                            "route_direction_scheduled_departures"
                        ].iloc[0]
                    ),
                    4,
                ),
                "route_direction_observed_periods": int(
                    group["route_direction_observed_periods"].iloc[0]
                ),
                "route_direction_scheduled_periods": int(
                    group["route_direction_scheduled_periods"].iloc[0]
                ),
                "impact_value": round(impact, 4),
                "impact_unit": str(group["impact_unit"].iloc[0]),
                "priority_threshold_multiple": round(
                    impact / priority_threshold,
                    4,
                ),
                "impact_share_of_route_direction_pct": round(
                    _pct(impact, route_total),
                    4,
                ),
                "recommended_action": str(details["action"]),
                "operational_decision_ready": False,
                "automatic_action_allowed": False,
            }
        )
    cases = pd.DataFrame(case_rows, columns=columns)
    cases["_priority_order"] = cases["audit_priority"].map(
        {"HIGH": 0, "MEDIUM": 1, "LOW": 2}
    )
    cases = cases.sort_values(
        [
            "_priority_order",
            "priority_threshold_multiple",
            "impact_share_of_route_direction_pct",
            "review_workstream",
            "route_id",
            "direction_id",
        ],
        ascending=[True, False, False, True, True, True],
        kind="stable",
    )
    return cases[columns].reset_index(drop=True)


def _workstream_summary(
    cases: pd.DataFrame,
) -> list[dict[str, object]]:
    if cases.empty:
        return []
    grouped = (
        cases.groupby("review_workstream", as_index=False)
        .agg(
            cases=("case_id", "size"),
            high_priority_cases=(
                "audit_priority",
                lambda values: int(values.eq("HIGH").sum()),
            ),
            average_boardings=("average_boardings", "sum"),
            scheduled_departures=("scheduled_departures", "sum"),
        )
        .sort_values(
            ["high_priority_cases", "cases", "review_workstream"],
            ascending=[False, False, True],
            kind="stable",
        )
    )
    rows: list[dict[str, object]] = []
    for row in grouped.itertuples(index=False):
        rows.append(
            {
                "review_workstream": str(row.review_workstream),
                "description": WORKSTREAM_DETAILS[
                    str(row.review_workstream)
                ],
                "cases": int(row.cases),
                "high_priority_cases": int(row.high_priority_cases),
                "average_boardings": round(
                    float(row.average_boardings),
                    4,
                ),
                "scheduled_departures": round(
                    float(row.scheduled_departures),
                    4,
                ),
            }
        )
    return rows


def _top_cases(
    cases: pd.DataFrame,
    top_n: int,
) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for row in cases.head(top_n).itertuples(index=False):
        rows.append(
            {
                "case_id": str(row.case_id),
                "review_workstream": str(row.review_workstream),
                "exception_type": str(row.exception_type),
                "probable_cause_code": str(row.probable_cause_code),
                "audit_priority": str(row.audit_priority),
                "route_id": str(row.route_id),
                "direction_id": int(row.direction_id),
                "destination": str(row.destination),
                "exception_period_count": int(
                    row.exception_period_count
                ),
                "exception_periods": str(row.exception_periods),
                "average_boardings": round(
                    float(row.average_boardings),
                    4,
                ),
                "scheduled_departures": round(
                    float(row.scheduled_departures),
                    4,
                ),
                "priority_threshold_multiple": round(
                    float(row.priority_threshold_multiple),
                    4,
                ),
                "impact_share_of_route_direction_pct": round(
                    float(row.impact_share_of_route_direction_pct),
                    4,
                ),
            }
        )
    return rows


def _top_rows(
    frame: pd.DataFrame,
    exception_type: str,
    top_n: int,
) -> list[dict[str, object]]:
    selected = frame.loc[
        frame["exception_type"].eq(exception_type)
    ].copy()
    selected["priority_order"] = selected["audit_priority"].map(
        {"HIGH": 0, "MEDIUM": 1, "LOW": 2}
    )
    selected = selected.sort_values(
        ["priority_order", "impact_value", "route_id", "direction_id"],
        ascending=[True, False, True, True],
        kind="stable",
    ).head(top_n)
    rows: list[dict[str, object]] = []
    for row in selected.itertuples(index=False):
        rows.append(
            {
                "route_id": str(row.route_id),
                "direction_id": int(row.direction_id),
                "destination": str(row.destination),
                "period_code": str(row.period_code),
                "time_range": f"{row.start_time}-{row.end_time}",
                "audit_priority": str(row.audit_priority),
                "probable_cause_code": str(row.probable_cause_code),
                "probable_cause": str(row.probable_cause),
                "evidence_level": str(row.evidence_level),
                "average_boardings": round(
                    float(row.average_boardings), 4
                ),
                "scheduled_departures": round(
                    float(row.scheduled_departures), 4
                ),
                "mapping_confidence": str(row.mapping_confidence),
            }
        )
    return rows


def _cause_summary(frame: pd.DataFrame) -> list[dict[str, object]]:
    if frame.empty:
        return []
    grouped = (
        frame.groupby(
            ["exception_type", "probable_cause_code"],
            as_index=False,
        )
        .agg(
            rows=("period_code", "size"),
            average_boardings=("average_boardings", "sum"),
            scheduled_departures=("scheduled_departures", "sum"),
        )
        .sort_values(
            ["exception_type", "rows", "probable_cause_code"],
            ascending=[True, False, True],
            kind="stable",
        )
    )
    rows: list[dict[str, object]] = []
    for row in grouped.itertuples(index=False):
        details = CAUSE_DETAILS[str(row.probable_cause_code)]
        rows.append(
            {
                "exception_type": str(row.exception_type),
                "probable_cause_code": str(row.probable_cause_code),
                "probable_cause": str(details["description"]),
                "evidence_level": str(details["evidence_level"]),
                "rows": int(row.rows),
                "average_boardings": round(
                    float(row.average_boardings), 4
                ),
                "scheduled_departures": round(
                    float(row.scheduled_departures), 4
                ),
            }
        )
    return rows


def audit_network_exceptions(
    *,
    kpi_path: Path,
    processed_dir: Path,
    reports_dir: Path,
    top_n: int = 20,
) -> NetworkExceptionAuditResult:
    """Clasifica señales observables sin convertirlas en causa confirmada."""
    if not kpi_path.exists():
        raise NetworkExceptionAuditError(
            f"No existe el dataset de KPIs: {kpi_path}"
        )
    if top_n < 1 or top_n > 200:
        raise NetworkExceptionAuditError(
            "top_n debe estar entre 1 y 200."
        )

    frame = pd.read_parquet(kpi_path)
    missing_columns = sorted(REQUIRED_COLUMNS - set(frame.columns))
    if missing_columns:
        raise NetworkExceptionAuditError(
            "Faltan columnas en el dataset de KPIs: "
            + ", ".join(missing_columns)
        )
    if frame.empty:
        raise NetworkExceptionAuditError(
            "El dataset de KPIs está vacío."
        )

    period = _unique_value(frame, "period")
    reference_date = _unique_value(frame, "reference_date")
    day_type = _unique_value(frame, "day_type")
    source_rows = len(frame)
    network_boardings = float(frame["average_boardings"].sum())
    network_departures = float(frame["scheduled_departures"].sum())

    route_direction = (
        frame.groupby(
            ["route_id", "direction_id"],
            as_index=False,
            dropna=False,
        )
        .agg(
            route_direction_average_boardings=(
                "average_boardings",
                "sum",
            ),
            route_direction_scheduled_departures=(
                "scheduled_departures",
                "sum",
            ),
            route_direction_observed_periods=(
                "average_boardings",
                lambda values: int(values.gt(0).sum()),
            ),
            route_direction_scheduled_periods=(
                "scheduled_departures",
                lambda values: int(values.gt(0).sum()),
            ),
        )
    )
    exceptions = frame.loc[
        frame["diagnostic_status"].isin(EXCEPTION_TYPES)
    ].copy()
    exceptions = exceptions.merge(
        route_direction,
        on=["route_id", "direction_id"],
        how="left",
        validate="many_to_one",
    )
    exceptions = exceptions.rename(
        columns={"diagnostic_status": "exception_type"}
    )

    cause_codes: list[str] = []
    priorities: list[str] = []
    evidence_rows: list[str] = []
    for row in exceptions.itertuples(index=False):
        cause_codes.append(_probable_cause(row))
        priorities.append(
            _priority(
                str(row.exception_type),
                float(row.average_boardings),
                float(row.scheduled_departures),
            )
        )
        evidence_rows.append(_evidence(row))
    exceptions["probable_cause_code"] = cause_codes
    exceptions["probable_cause"] = exceptions[
        "probable_cause_code"
    ].map(
        lambda code: CAUSE_DETAILS[str(code)]["description"]
    )
    exceptions["evidence_level"] = exceptions[
        "probable_cause_code"
    ].map(
        lambda code: CAUSE_DETAILS[str(code)]["evidence_level"]
    )
    exceptions["audit_priority"] = priorities
    exceptions["impact_value"] = exceptions[
        "average_boardings"
    ].where(
        exceptions["exception_type"].eq(DEMAND_WITHOUT_SUPPLY),
        exceptions["scheduled_departures"],
    )
    exceptions["impact_unit"] = exceptions["exception_type"].map(
        {
            DEMAND_WITHOUT_SUPPLY: "AVERAGE_BOARDINGS",
            SUPPLY_WITHOUT_DEMAND: "SCHEDULED_DEPARTURES",
        }
    )
    exceptions["evidence"] = evidence_rows
    exceptions["recommended_action"] = exceptions[
        "probable_cause_code"
    ].map(
        lambda code: CAUSE_DETAILS[str(code)]["action"]
    )
    exceptions["matched_to_reference_gtfs"] = exceptions[
        "matched_to_current_gtfs"
    ].fillna(False).astype(bool)
    exceptions["direction_in_reference_gtfs"] = exceptions[
        "direction_in_current_gtfs"
    ].fillna(False).astype(bool)
    exceptions["direction_id"] = exceptions["direction_id"].astype("int8")
    exceptions["period_order"] = exceptions["period_order"].astype("int8")
    exceptions["route_direction_observed_periods"] = exceptions[
        "route_direction_observed_periods"
    ].astype("int8")
    exceptions["route_direction_scheduled_periods"] = exceptions[
        "route_direction_scheduled_periods"
    ].astype("int8")
    exceptions["_priority_order"] = exceptions["audit_priority"].map(
        {"HIGH": 0, "MEDIUM": 1, "LOW": 2}
    )
    exceptions = exceptions.sort_values(
        [
            "exception_type",
            "_priority_order",
            "impact_value",
            "route_id",
            "direction_id",
            "period_order",
        ],
        ascending=[True, True, False, True, True, True],
        kind="stable",
    )
    exceptions = exceptions[
        [field.name for field in NETWORK_EXCEPTION_SCHEMA]
    ].reset_index(drop=True)
    cases = _build_exception_cases(exceptions)
    if cases["case_id"].duplicated().any():
        raise NetworkExceptionAuditError(
            "La consolidación produjo case_id duplicados."
        )
    if (
        cases["operational_decision_ready"].any()
        or cases["automatic_action_allowed"].any()
    ):
        raise NetworkExceptionAuditError(
            "La auditoría no puede habilitar decisiones automáticas."
        )
    if int(cases["exception_period_count"].sum()) != len(exceptions):
        raise NetworkExceptionAuditError(
            "Los períodos consolidados no concilian con las excepciones."
        )
    for metric in ("average_boardings", "scheduled_departures"):
        detail_total = float(exceptions[metric].sum())
        case_total = float(cases[metric].sum())
        if abs(detail_total - case_total) > 1e-6:
            raise NetworkExceptionAuditError(
                f"Los casos no conservan el total de {metric}."
            )

    demand_mask = exceptions["exception_type"].eq(
        DEMAND_WITHOUT_SUPPLY
    )
    supply_mask = exceptions["exception_type"].eq(
        SUPPLY_WITHOUT_DEMAND
    )
    high_confidence_demand_mask = (
        demand_mask & exceptions["mapping_confidence"].eq("HIGH")
    )
    demand_without_supply_boardings = float(
        exceptions.loc[demand_mask, "average_boardings"].sum()
    )
    high_confidence_demand_without_supply_boardings = float(
        exceptions.loc[
            high_confidence_demand_mask,
            "average_boardings",
        ].sum()
    )
    supply_without_demand_departures = float(
        exceptions.loc[supply_mask, "scheduled_departures"].sum()
    )

    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    period_token = period.replace("-", "_")
    date_token = reference_date.replace("-", "_")
    day_token = day_type.lower()
    artifact_stem = (
        f"network_exceptions_{period_token}_{date_token}_{day_token}"
    )
    output_path = processed_dir / f"{artifact_stem}.parquet"
    csv_path = processed_dir / f"{artifact_stem}.csv"
    case_stem = (
        f"network_exception_cases_{period_token}_{date_token}_{day_token}"
    )
    case_output_path = processed_dir / f"{case_stem}.parquet"
    case_csv_path = processed_dir / f"{case_stem}.csv"
    report_path = reports_dir / f"{artifact_stem}.json"

    table = pa.Table.from_pandas(
        exceptions,
        schema=NETWORK_EXCEPTION_SCHEMA,
        preserve_index=False,
        safe=True,
    )
    pq.write_table(table, output_path, compression="zstd")
    exceptions.to_csv(csv_path, index=False, encoding="utf-8-sig")
    case_table = pa.Table.from_pandas(
        cases,
        schema=NETWORK_EXCEPTION_CASE_SCHEMA,
        preserve_index=False,
        safe=True,
    )
    pq.write_table(
        case_table,
        case_output_path,
        compression="zstd",
    )
    cases.to_csv(case_csv_path, index=False, encoding="utf-8-sig")

    priority_counts = {
        priority: int(
            exceptions["audit_priority"].eq(priority).sum()
        )
        for priority in ("HIGH", "MEDIUM", "LOW")
    }
    case_priority_counts = {
        priority: int(cases["audit_priority"].eq(priority).sum())
        for priority in ("HIGH", "MEDIUM", "LOW")
    }
    result = NetworkExceptionAuditResult(
        source_path=str(kpi_path),
        output_path=str(output_path),
        csv_path=str(csv_path),
        case_output_path=str(case_output_path),
        case_csv_path=str(case_csv_path),
        report_path=str(report_path),
        period=period,
        reference_date=reference_date,
        day_type=day_type,
        source_rows=source_rows,
        exception_rows=int(len(exceptions)),
        exception_case_rows=int(len(cases)),
        demand_without_supply_rows=int(demand_mask.sum()),
        demand_without_supply_average_boardings=round(
            demand_without_supply_boardings, 4
        ),
        demand_without_supply_share_of_network_pct=round(
            _pct(demand_without_supply_boardings, network_boardings),
            4,
        ),
        high_confidence_demand_without_supply_rows=int(
            high_confidence_demand_mask.sum()
        ),
        high_confidence_demand_without_supply_average_boardings=round(
            high_confidence_demand_without_supply_boardings, 4
        ),
        supply_without_demand_rows=int(supply_mask.sum()),
        supply_without_demand_scheduled_departures=round(
            supply_without_demand_departures, 4
        ),
        supply_without_demand_share_of_network_pct=round(
            _pct(supply_without_demand_departures, network_departures),
            4,
        ),
        priority_thresholds={
            "high_average_boardings": (
                HIGH_DEMAND_PRIORITY_THRESHOLD
            ),
            "medium_average_boardings": (
                MEDIUM_DEMAND_PRIORITY_THRESHOLD
            ),
            "high_scheduled_departures": (
                HIGH_SUPPLY_PRIORITY_THRESHOLD
            ),
            "medium_scheduled_departures": (
                MEDIUM_SUPPLY_PRIORITY_THRESHOLD
            ),
        },
        priority_counts=priority_counts,
        case_priority_counts=case_priority_counts,
        high_priority_case_rows=case_priority_counts["HIGH"],
        operational_decision_ready_rows=int(
            cases["operational_decision_ready"].sum()
        ),
        cause_summary=_cause_summary(exceptions),
        workstream_summary=_workstream_summary(cases),
        top_cases=_top_cases(cases, top_n),
        top_demand_without_supply=_top_rows(
            exceptions,
            DEMAND_WITHOUT_SUPPLY,
            top_n,
        ),
        top_supply_without_demand=_top_rows(
            exceptions,
            SUPPLY_WITHOUT_DEMAND,
            top_n,
        ),
        automatic_action_allowed=False,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
