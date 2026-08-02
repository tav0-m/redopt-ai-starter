from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path

import pandas as pd


REVIEW_STATUSES = {
    "PENDING",
    "NEEDS_EVIDENCE",
    "RESOLVED",
    "ACCEPTED_LIMITATION",
    "DISMISSED",
}
RESOLUTION_CODES = {
    "NONE",
    "CROSSWALK_CORRECTED",
    "SOURCE_COVERAGE_LIMITATION",
    "PERIOD_ALIGNMENT_CORRECTED",
    "SOURCE_VERSION_ALIGNED",
    "CONFIRMED_NO_DEMAND",
    "NOT_AN_EXCEPTION",
}
NIGHT_PERIODS = {"PRENOC1", "NOC", "TNOC", "PRENOC2"}

REQUIRED_CASE_COLUMNS = {
    "case_id",
    "period",
    "reference_date",
    "day_type",
    "review_workstream",
    "exception_type",
    "probable_cause_code",
    "evidence_level",
    "audit_priority",
    "route_id",
    "direction_id",
    "destination",
    "exception_periods",
    "average_boardings",
    "scheduled_departures",
    "impact_value",
    "impact_unit",
    "recommended_action",
}

REVIEW_COLUMNS = [
    "case_id",
    "period",
    "reference_date",
    "day_type",
    "review_workstream",
    "review_owner",
    "exception_type",
    "probable_cause_code",
    "evidence_level",
    "audit_priority",
    "route_id",
    "direction_id",
    "destination",
    "exception_periods",
    "service_window",
    "average_boardings",
    "scheduled_departures",
    "impact_value",
    "impact_unit",
    "recommended_action",
    "required_evidence",
    "review_status",
    "resolution_code",
    "reviewer",
    "reviewed_at",
    "evidence_reference",
    "rationale",
    "active_case",
    "case_evidence_changed",
    "operational_action_allowed",
    "automatic_action_allowed",
]

GOVERNANCE_COLUMNS = [
    "review_status",
    "resolution_code",
    "reviewer",
    "reviewed_at",
    "evidence_reference",
    "rationale",
]

EVIDENCE_COLUMNS = [
    column
    for column in REVIEW_COLUMNS
    if column
    not in {
        *GOVERNANCE_COLUMNS,
        "active_case",
        "case_evidence_changed",
        "operational_action_allowed",
        "automatic_action_allowed",
    }
]

OWNER_BY_WORKSTREAM = {
    "DATA_INTEGRATION_REVIEW": "REDOPT_DATA_INTEGRATION",
    "TEMPORAL_ALIGNMENT_REVIEW": "REDOPT_TEMPORAL_ALIGNMENT",
    "DEMAND_COVERAGE_REVIEW": "DTPM_AFC_DEMAND_COVERAGE",
}

EVIDENCE_BY_CAUSE = {
    "SERVICE_MAPPING_REVIEW_REQUIRED": (
        "Tabla oficial temporal de equivalencia entre códigos AFC/Etapas, "
        "servicio técnico, recorrido y sentido."
    ),
    "SUPPLY_NOT_IN_REFERENCE_GTFS": (
        "Programa operacional y catálogo histórico que acrediten código, "
        "sentido y vigencia del servicio."
    ),
    "PERIOD_SCHEDULE_MISMATCH": (
        "Conciliación de timestamps de transacción, límites de período y "
        "horario operacional vigente."
    ),
    "NO_OBSERVED_DEMAND_FOR_DIRECTION": (
        "Extracto AFC/Etapas con cobertura temporal y códigos técnicos del "
        "recorrido-sentido, incluyendo declaración de ausencia."
    ),
    "DIRECTION_NOT_IN_REFERENCE_GTFS": (
        "GTFS histórico y regla oficial que confirmen el sentido para la "
        "fecha analizada."
    ),
    "NO_ACTIVE_SCHEDULE_FOR_DIRECTION": (
        "Programa operacional histórico que confirme actividad y vigencia "
        "del recorrido-sentido."
    ),
    "PERIOD_WITHOUT_OBSERVED_DEMAND": (
        "Extracto AFC/Etapas por período que confirme cobertura y volumen "
        "observado."
    ),
}


class ExceptionReviewError(ValueError):
    """Indica que la cola humana de excepciones no es válida."""


@dataclass(frozen=True)
class ExceptionReviewResult:
    case_path: str
    review_path: str
    report_path: str
    period: str
    reference_date: str
    day_type: str
    total_rows: int
    active_case_rows: int
    inactive_case_rows: int
    pending_rows: int
    needs_evidence_rows: int
    resolved_rows: int
    accepted_limitation_rows: int
    dismissed_rows: int
    night_only_rows: int
    day_or_mixed_rows: int
    valid_review_rows: int
    invalid_review_rows: int
    evidence_changed_rows: int
    owner_summary: list[dict[str, object]]
    status: str
    operational_action_allowed: bool
    automatic_action_allowed: bool
    validation_errors: list[dict[str, str]]


def _text(value: object) -> str:
    if pd.isna(value):
        return ""
    return str(value).strip()


def _bool_value(value: object) -> bool:
    if isinstance(value, bool):
        return value
    token = _text(value).casefold()
    if token in {"true", "1", "yes", "si", "sí"}:
        return True
    if token in {"false", "0", "no", ""}:
        return False
    raise ExceptionReviewError(
        f"No se pudo interpretar como booleano: {value}"
    )


def _unique_value(frame: pd.DataFrame, column: str) -> str:
    values = sorted(set(frame[column].dropna().astype(str)))
    if len(values) != 1:
        raise ExceptionReviewError(
            f"Los casos deben contener un único valor en {column}."
        )
    return values[0]


def _service_window(value: object) -> str:
    periods = {
        token.strip().upper()
        for token in _text(value).split("|")
        if token.strip()
    }
    if periods and periods.issubset(NIGHT_PERIODS):
        return "NIGHT_ONLY"
    return "DAY_OR_MIXED"


def _required_evidence(cause_code: object) -> str:
    return EVIDENCE_BY_CAUSE.get(
        _text(cause_code),
        "Evidencia oficial temporalmente alineada que resuelva la causa.",
    )


def _current_records(cases: pd.DataFrame) -> pd.DataFrame:
    selected = cases.loc[
        cases["audit_priority"].astype(str).str.upper().eq("HIGH")
    ].copy()
    if selected.empty:
        return pd.DataFrame(columns=REVIEW_COLUMNS)

    records = pd.DataFrame()
    for column in REQUIRED_CASE_COLUMNS:
        records[column] = selected[column]
    records["review_owner"] = records["review_workstream"].map(
        lambda value: OWNER_BY_WORKSTREAM.get(
            _text(value),
            "REDOPT_DATA_GOVERNANCE",
        )
    )
    records["service_window"] = records["exception_periods"].map(
        _service_window
    )
    records["required_evidence"] = records["probable_cause_code"].map(
        _required_evidence
    )
    records["review_status"] = "PENDING"
    records["resolution_code"] = "NONE"
    for column in ("reviewer", "reviewed_at", "evidence_reference", "rationale"):
        records[column] = ""
    records["active_case"] = True
    records["case_evidence_changed"] = False
    records["operational_action_allowed"] = False
    records["automatic_action_allowed"] = False
    return records[REVIEW_COLUMNS]


def _evidence_changed(existing: pd.Series, current: pd.Series) -> bool:
    numeric_columns = {
        "average_boardings",
        "scheduled_departures",
        "impact_value",
    }
    for column in EVIDENCE_COLUMNS:
        old_value = existing.get(column)
        new_value = current.get(column)
        if column in numeric_columns:
            try:
                if abs(float(old_value) - float(new_value)) > 1e-6:
                    return True
            except (TypeError, ValueError):
                if _text(old_value) != _text(new_value):
                    return True
        elif _text(old_value) != _text(new_value):
            return True
    return False


def _synchronise(current: pd.DataFrame, review_path: Path) -> pd.DataFrame:
    if not review_path.exists():
        return current
    existing = pd.read_csv(
        review_path,
        dtype="string",
        keep_default_na=False,
    )
    missing = sorted(set(REVIEW_COLUMNS) - set(existing.columns))
    if missing:
        raise ExceptionReviewError(
            "Faltan columnas en el registro existente: " + ", ".join(missing)
        )
    if existing["case_id"].duplicated().any():
        raise ExceptionReviewError(
            "El registro existente contiene case_id duplicados."
        )

    existing_by_id = existing.set_index("case_id", drop=False)
    current_ids: set[str] = set()
    rows: list[dict[str, object]] = []
    for current_row in current.itertuples(index=False):
        values = current_row._asdict()
        case_id = str(values["case_id"])
        current_ids.add(case_id)
        if case_id not in existing_by_id.index:
            rows.append(values)
            continue
        existing_row = existing_by_id.loc[case_id]
        status = _text(existing_row.get("review_status")).upper()
        changed = _evidence_changed(existing_row, pd.Series(values))
        for column in GOVERNANCE_COLUMNS:
            values[column] = _text(existing_row.get(column))
        previous_changed = _bool_value(
            existing_row.get("case_evidence_changed", False)
        )
        values["case_evidence_changed"] = bool(
            status != "PENDING" and (previous_changed or changed)
        )
        values["operational_action_allowed"] = False
        values["automatic_action_allowed"] = False
        rows.append(values)

    for existing_row in existing.itertuples(index=False):
        values = existing_row._asdict()
        if str(values["case_id"]) in current_ids:
            continue
        values["active_case"] = False
        values["operational_action_allowed"] = False
        values["automatic_action_allowed"] = False
        rows.append(values)
    return pd.DataFrame(rows, columns=REVIEW_COLUMNS)


def _parse_date(
    value: object,
    *,
    case_id: str,
    errors: list[dict[str, str]],
) -> None:
    token = _text(value)
    if not token:
        errors.append(
            {
                "case_id": case_id,
                "field": "reviewed_at",
                "message": "El campo es obligatorio al revisar.",
            }
        )
        return
    try:
        date.fromisoformat(token)
    except ValueError:
        errors.append(
            {
                "case_id": case_id,
                "field": "reviewed_at",
                "message": "Debe usar el formato AAAA-MM-DD.",
            }
        )


def validate_exception_reviews(
    reviews: pd.DataFrame,
) -> list[dict[str, str]]:
    errors: list[dict[str, str]] = []
    if reviews["case_id"].duplicated().any():
        errors.append(
            {
                "case_id": "*",
                "field": "case_id",
                "message": "Hay identificadores duplicados.",
            }
        )

    for row in reviews.itertuples(index=False):
        values = row._asdict()
        case_id = str(values["case_id"])
        status = _text(values["review_status"]).upper()
        resolution = _text(values["resolution_code"]).upper()
        if status not in REVIEW_STATUSES:
            errors.append(
                {
                    "case_id": case_id,
                    "field": "review_status",
                    "message": "Estado de revisión inválido.",
                }
            )
            continue
        if resolution not in RESOLUTION_CODES:
            errors.append(
                {
                    "case_id": case_id,
                    "field": "resolution_code",
                    "message": "Código de resolución inválido.",
                }
            )
        if status in {"PENDING", "NEEDS_EVIDENCE"} and resolution != "NONE":
            errors.append(
                {
                    "case_id": case_id,
                    "field": "resolution_code",
                    "message": "Un caso abierto debe conservar NONE.",
                }
            )
        if status in {"RESOLVED", "ACCEPTED_LIMITATION", "DISMISSED"}:
            if resolution == "NONE":
                errors.append(
                    {
                        "case_id": case_id,
                        "field": "resolution_code",
                        "message": "Un caso cerrado requiere una resolución.",
                    }
                )

        reviewed = status != "PENDING"
        if reviewed:
            for field in ("reviewer", "evidence_reference", "rationale"):
                if not _text(values[field]):
                    errors.append(
                        {
                            "case_id": case_id,
                            "field": field,
                            "message": "El campo es obligatorio al revisar.",
                        }
                    )
            _parse_date(values["reviewed_at"], case_id=case_id, errors=errors)
        if reviewed and _bool_value(values["case_evidence_changed"]):
            errors.append(
                {
                    "case_id": case_id,
                    "field": "case_evidence_changed",
                    "message": "La evidencia cambió; el caso debe revisarse.",
                }
            )
        for field in (
            "operational_action_allowed",
            "automatic_action_allowed",
        ):
            if _bool_value(values[field]):
                errors.append(
                    {
                        "case_id": case_id,
                        "field": field,
                        "message": "Debe permanecer en False.",
                    }
                )
    return errors


def _owner_summary(reviews: pd.DataFrame) -> list[dict[str, object]]:
    active = reviews.loc[reviews["active_case"]]
    if active.empty:
        return []
    grouped = (
        active.groupby("review_owner", as_index=False)
        .agg(
            cases=("case_id", "size"),
            night_only=(
                "service_window",
                lambda values: int(values.eq("NIGHT_ONLY").sum()),
            ),
            average_boardings=("average_boardings", "sum"),
            scheduled_departures=("scheduled_departures", "sum"),
        )
        .sort_values(["cases", "review_owner"], ascending=[False, True])
    )
    return grouped.to_dict(orient="records")


def prepare_exception_reviews(
    *,
    case_path: Path,
    review_path: Path,
    reports_dir: Path,
) -> ExceptionReviewResult:
    """Sincroniza casos HIGH con una cola humana sin habilitar acciones."""
    if not case_path.is_file():
        raise ExceptionReviewError(
            f"No existe el dataset de casos: {case_path}"
        )
    cases = pd.read_parquet(case_path)
    missing = sorted(REQUIRED_CASE_COLUMNS - set(cases.columns))
    if missing:
        raise ExceptionReviewError(
            "Faltan columnas en los casos: " + ", ".join(missing)
        )
    if cases.empty:
        raise ExceptionReviewError("El dataset de casos está vacío.")

    period = _unique_value(cases, "period")
    reference_date = _unique_value(cases, "reference_date")
    day_type = _unique_value(cases, "day_type")
    current = _current_records(cases)
    reviews = _synchronise(current, review_path)
    for column in GOVERNANCE_COLUMNS:
        reviews[column] = reviews[column].map(_text)
    reviews["review_status"] = reviews["review_status"].str.upper()
    reviews["resolution_code"] = reviews["resolution_code"].str.upper()
    for column in (
        "active_case",
        "case_evidence_changed",
        "operational_action_allowed",
        "automatic_action_allowed",
    ):
        reviews[column] = reviews[column].map(_bool_value)
    reviews["operational_action_allowed"] = False
    reviews["automatic_action_allowed"] = False
    reviews = reviews.sort_values(
        ["active_case", "review_owner", "service_window", "impact_value"],
        ascending=[False, True, True, False],
        kind="stable",
    ).reset_index(drop=True)

    validation_errors = validate_exception_reviews(reviews)
    invalid_ids = {
        error["case_id"]
        for error in validation_errors
        if error["case_id"] != "*"
    }
    has_global_error = any(
        error["case_id"] == "*" for error in validation_errors
    )
    invalid_rows = (
        len(reviews)
        if has_global_error
        else int(reviews["case_id"].astype(str).isin(invalid_ids).sum())
    )
    active = reviews["active_case"]
    active_reviews = reviews.loc[active]
    status_counts = active_reviews["review_status"].value_counts()
    pending_rows = int(status_counts.get("PENDING", 0))
    needs_evidence_rows = int(status_counts.get("NEEDS_EVIDENCE", 0))
    status = (
        "FAIL"
        if validation_errors
        else "OPEN"
        if pending_rows or needs_evidence_rows
        else "COMPLETE"
    )

    review_path.parent.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    reviews.to_csv(review_path, index=False, encoding="utf-8-sig")
    stem = (
        f"network_exception_reviews_{period.replace('-', '_')}_"
        f"{reference_date.replace('-', '_')}_{day_type.lower()}"
    )
    report_path = reports_dir / f"{stem}.json"
    result = ExceptionReviewResult(
        case_path=str(case_path),
        review_path=str(review_path),
        report_path=str(report_path),
        period=period,
        reference_date=reference_date,
        day_type=day_type,
        total_rows=int(len(reviews)),
        active_case_rows=int(active.sum()),
        inactive_case_rows=int((~active).sum()),
        pending_rows=pending_rows,
        needs_evidence_rows=needs_evidence_rows,
        resolved_rows=int(status_counts.get("RESOLVED", 0)),
        accepted_limitation_rows=int(
            status_counts.get("ACCEPTED_LIMITATION", 0)
        ),
        dismissed_rows=int(status_counts.get("DISMISSED", 0)),
        night_only_rows=int(
            active_reviews["service_window"].eq("NIGHT_ONLY").sum()
        ),
        day_or_mixed_rows=int(
            active_reviews["service_window"].eq("DAY_OR_MIXED").sum()
        ),
        valid_review_rows=int(len(reviews) - invalid_rows),
        invalid_review_rows=int(invalid_rows),
        evidence_changed_rows=int(
            active_reviews["case_evidence_changed"].sum()
        ),
        owner_summary=_owner_summary(reviews),
        status=status,
        operational_action_allowed=False,
        automatic_action_allowed=False,
        validation_errors=validation_errors,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
