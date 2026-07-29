from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path

import pandas as pd


DECISION_STATUSES = {
    "PENDING",
    "APPROVED",
    "REJECTED",
    "NEEDS_EVIDENCE",
}
APPROVED_SCOPES = {
    "RELATED_SERVICE_ONLY",
    "CROSSWALK_OVERRIDE_CANDIDATE",
}
DECISION_SCOPES = {"NONE"} | APPROVED_SCOPES

CANDIDATE_COLUMNS = {
    "period",
    "reference_date",
    "day_type",
    "route_family",
    "route_a",
    "route_b",
    "direction_id",
    "destination_a",
    "destination_b",
    "ordered_stop_containment_pct",
    "stop_jaccard_pct",
    "operational_code_family_match",
    "same_business_unit",
    "demand_exception_route",
    "supply_exception_route",
    "complementary_periods",
    "complementary_average_boardings",
    "complementary_scheduled_departures",
    "relation_score",
    "relation_level",
    "recommended_use",
}

DECISION_COLUMNS = [
    "decision_id",
    "period",
    "reference_date",
    "day_type",
    "route_family",
    "route_a",
    "route_b",
    "direction_id",
    "destination_a",
    "destination_b",
    "ordered_stop_containment_pct",
    "stop_jaccard_pct",
    "operational_code_family_match",
    "same_business_unit",
    "demand_exception_route",
    "supply_exception_route",
    "complementary_periods",
    "complementary_average_boardings",
    "complementary_scheduled_departures",
    "relation_score",
    "relation_level",
    "recommended_use",
    "decision_status",
    "approved_scope",
    "reviewer",
    "reviewed_at",
    "valid_from",
    "valid_to",
    "evidence_reference",
    "rationale",
    "active_candidate",
    "candidate_evidence_changed",
    "automatic_reassignment_allowed",
]

EVIDENCE_COLUMNS = [
    "destination_a",
    "destination_b",
    "ordered_stop_containment_pct",
    "stop_jaccard_pct",
    "operational_code_family_match",
    "same_business_unit",
    "demand_exception_route",
    "supply_exception_route",
    "complementary_periods",
    "complementary_average_boardings",
    "complementary_scheduled_departures",
    "relation_score",
    "relation_level",
    "recommended_use",
]

GOVERNANCE_COLUMNS = [
    "decision_status",
    "approved_scope",
    "reviewer",
    "reviewed_at",
    "valid_from",
    "valid_to",
    "evidence_reference",
    "rationale",
]


class VariantDecisionError(ValueError):
    """Indica que el registro humano de variantes no es válido."""


@dataclass(frozen=True)
class VariantDecisionResult:
    candidate_path: str
    decision_path: str
    report_path: str
    period: str
    reference_date: str
    day_type: str
    total_rows: int
    active_candidate_rows: int
    inactive_candidate_rows: int
    pending_rows: int
    approved_rows: int
    rejected_rows: int
    needs_evidence_rows: int
    evidence_changed_rows: int
    valid_decision_rows: int
    invalid_decision_rows: int
    overall_status: str
    automatic_reassignment_allowed: bool
    validation_errors: list[dict[str, str]]


def _normalise_nullable(value: object) -> str:
    if pd.isna(value):
        return ""
    return str(value).strip()


def _bool_value(value: object) -> bool:
    if isinstance(value, bool):
        return value
    token = _normalise_nullable(value).casefold()
    if token in {"true", "1", "yes", "si", "sí"}:
        return True
    if token in {"false", "0", "no", ""}:
        return False
    raise VariantDecisionError(
        f"No se pudo interpretar como booleano: {value}"
    )


def _unique_value(
    frame: pd.DataFrame,
    column: str,
    label: str,
) -> str:
    values = sorted(set(frame[column].dropna().astype(str)))
    if len(values) != 1:
        raise VariantDecisionError(
            f"{label} debe contener un único valor en {column}."
        )
    return values[0]


def _decision_id(row: object) -> str:
    key = "|".join(
        [
            str(row.period),
            str(row.reference_date),
            str(row.day_type),
            str(row.route_family),
            str(row.route_a),
            str(row.route_b),
            str(int(row.direction_id)),
        ]
    )
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:12]
    return f"VAR-{digest.upper()}"


def _candidate_records(candidates: pd.DataFrame) -> pd.DataFrame:
    selected = candidates.loc[
        candidates["recommended_use"].astype(str).eq(
            "REVIEW_VARIANT_CROSSWALK"
        )
    ].copy()
    if selected.empty:
        raise VariantDecisionError(
            "No hay candidatos REVIEW_VARIANT_CROSSWALK."
        )
    selected["decision_id"] = [
        _decision_id(row)
        for row in selected.itertuples(index=False)
    ]
    selected["decision_status"] = "PENDING"
    selected["approved_scope"] = "NONE"
    for column in (
        "reviewer",
        "reviewed_at",
        "valid_from",
        "valid_to",
        "evidence_reference",
        "rationale",
    ):
        selected[column] = ""
    selected["active_candidate"] = True
    selected["candidate_evidence_changed"] = False
    selected["automatic_reassignment_allowed"] = False
    return selected[DECISION_COLUMNS]


def _evidence_changed(
    existing: pd.Series,
    current: pd.Series,
) -> bool:
    for column in EVIDENCE_COLUMNS:
        old_value = existing.get(column)
        new_value = current.get(column)
        if column.endswith("_pct") or column in {
            "complementary_average_boardings",
            "complementary_scheduled_departures",
            "relation_score",
        }:
            try:
                if abs(float(old_value) - float(new_value)) > 1e-6:
                    return True
            except (TypeError, ValueError):
                if _normalise_nullable(old_value) != _normalise_nullable(
                    new_value
                ):
                    return True
        elif _normalise_nullable(old_value) != _normalise_nullable(new_value):
            return True
    return False


def _synchronise(
    current: pd.DataFrame,
    decision_path: Path,
) -> pd.DataFrame:
    if not decision_path.exists():
        return current
    existing = pd.read_csv(
        decision_path,
        dtype="string",
        keep_default_na=False,
    )
    missing = sorted(set(DECISION_COLUMNS) - set(existing.columns))
    if missing:
        raise VariantDecisionError(
            "Faltan columnas en el registro existente: "
            + ", ".join(missing)
        )
    if existing["decision_id"].duplicated().any():
        raise VariantDecisionError(
            "El registro existente contiene decision_id duplicados."
        )

    existing_by_id = existing.set_index("decision_id", drop=False)
    rows: list[dict[str, object]] = []
    current_ids: set[str] = set()
    for current_row in current.itertuples(index=False):
        current_values = current_row._asdict()
        decision_id = str(current_values["decision_id"])
        current_ids.add(decision_id)
        if decision_id not in existing_by_id.index:
            rows.append(current_values)
            continue
        existing_row = existing_by_id.loc[decision_id]
        status = _normalise_nullable(
            existing_row.get("decision_status")
        ).upper()
        changed = _evidence_changed(
            existing_row,
            pd.Series(current_values),
        )
        for column in GOVERNANCE_COLUMNS:
            current_values[column] = _normalise_nullable(
                existing_row.get(column)
            )
        previous_changed = _bool_value(
            existing_row.get("candidate_evidence_changed", False)
        )
        current_values["candidate_evidence_changed"] = bool(
            status != "PENDING" and (previous_changed or changed)
        )
        current_values["automatic_reassignment_allowed"] = False
        rows.append(current_values)

    for existing_row in existing.itertuples(index=False):
        values = existing_row._asdict()
        decision_id = str(values["decision_id"])
        if decision_id in current_ids:
            continue
        values["active_candidate"] = False
        values["automatic_reassignment_allowed"] = False
        rows.append(values)
    synchronised = pd.DataFrame(rows)
    return synchronised[DECISION_COLUMNS]


def _parse_iso_date(
    value: object,
    *,
    decision_id: str,
    field: str,
    required: bool,
    errors: list[dict[str, str]],
) -> date | None:
    token = _normalise_nullable(value)
    if not token:
        if required:
            errors.append(
                {
                    "decision_id": decision_id,
                    "field": field,
                    "message": "El campo es obligatorio.",
                }
            )
        return None
    try:
        return date.fromisoformat(token)
    except ValueError:
        errors.append(
            {
                "decision_id": decision_id,
                "field": field,
                "message": "Debe usar el formato AAAA-MM-DD.",
            }
        )
        return None


def validate_variant_decisions(
    decisions: pd.DataFrame,
) -> list[dict[str, str]]:
    errors: list[dict[str, str]] = []
    if decisions["decision_id"].duplicated().any():
        errors.append(
            {
                "decision_id": "*",
                "field": "decision_id",
                "message": "Hay identificadores duplicados.",
            }
        )
    business_key = [
        "period",
        "reference_date",
        "day_type",
        "route_family",
        "route_a",
        "route_b",
        "direction_id",
    ]
    if decisions.duplicated(business_key).any():
        errors.append(
            {
                "decision_id": "*",
                "field": "business_key",
                "message": "Hay decisiones duplicadas para el mismo par.",
            }
        )

    for row in decisions.itertuples(index=False):
        values = row._asdict()
        decision_id = str(values["decision_id"])
        status = _normalise_nullable(
            values["decision_status"]
        ).upper()
        scope = _normalise_nullable(values["approved_scope"]).upper()
        if status not in DECISION_STATUSES:
            errors.append(
                {
                    "decision_id": decision_id,
                    "field": "decision_status",
                    "message": (
                        "Estado inválido. Usa PENDING, APPROVED, "
                        "REJECTED o NEEDS_EVIDENCE."
                    ),
                }
            )
            continue
        if scope not in DECISION_SCOPES:
            errors.append(
                {
                    "decision_id": decision_id,
                    "field": "approved_scope",
                    "message": "Alcance de aprobación inválido.",
                }
            )
        if _bool_value(values["automatic_reassignment_allowed"]):
            errors.append(
                {
                    "decision_id": decision_id,
                    "field": "automatic_reassignment_allowed",
                    "message": "Debe permanecer en False.",
                }
            )
        if status == "APPROVED":
            if scope not in APPROVED_SCOPES:
                errors.append(
                    {
                        "decision_id": decision_id,
                        "field": "approved_scope",
                        "message": (
                            "Una aprobación requiere un alcance explícito."
                        ),
                    }
                )
        elif scope != "NONE":
            errors.append(
                {
                    "decision_id": decision_id,
                    "field": "approved_scope",
                    "message": (
                        "Sólo APPROVED puede usar un alcance distinto "
                        "de NONE."
                    ),
                }
            )

        reviewed = status != "PENDING"
        for field in ("reviewer", "evidence_reference", "rationale"):
            if reviewed and not _normalise_nullable(values[field]):
                errors.append(
                    {
                        "decision_id": decision_id,
                        "field": field,
                        "message": "El campo es obligatorio al revisar.",
                    }
                )
        _parse_iso_date(
            values["reviewed_at"],
            decision_id=decision_id,
            field="reviewed_at",
            required=reviewed,
            errors=errors,
        )
        valid_from = _parse_iso_date(
            values["valid_from"],
            decision_id=decision_id,
            field="valid_from",
            required=status == "APPROVED",
            errors=errors,
        )
        valid_to = _parse_iso_date(
            values["valid_to"],
            decision_id=decision_id,
            field="valid_to",
            required=False,
            errors=errors,
        )
        if (
            valid_from is not None
            and valid_to is not None
            and valid_to < valid_from
        ):
            errors.append(
                {
                    "decision_id": decision_id,
                    "field": "valid_to",
                    "message": "No puede ser anterior a valid_from.",
                }
            )
        if (
            status != "PENDING"
            and _bool_value(values["candidate_evidence_changed"])
        ):
            errors.append(
                {
                    "decision_id": decision_id,
                    "field": "candidate_evidence_changed",
                    "message": (
                        "La evidencia cambió; la decisión debe revisarse."
                    ),
                }
            )
    return errors


def prepare_variant_decisions(
    *,
    candidate_path: Path,
    decision_path: Path,
    reports_dir: Path,
) -> VariantDecisionResult:
    """Sincroniza candidatos y valida decisiones sin aplicar remapeos."""
    if not candidate_path.exists():
        raise VariantDecisionError(
            f"No existe el dataset de candidatos: {candidate_path}"
        )
    candidates = pd.read_parquet(candidate_path)
    missing = sorted(CANDIDATE_COLUMNS - set(candidates.columns))
    if missing:
        raise VariantDecisionError(
            "Faltan columnas en los candidatos: " + ", ".join(missing)
        )
    if candidates.empty:
        raise VariantDecisionError(
            "El dataset de candidatos está vacío."
        )
    period = _unique_value(candidates, "period", "Los candidatos")
    reference_date = _unique_value(
        candidates,
        "reference_date",
        "Los candidatos",
    )
    day_type = _unique_value(
        candidates,
        "day_type",
        "Los candidatos",
    )
    current = _candidate_records(candidates)
    decisions = _synchronise(current, decision_path)
    for column in (
        "decision_status",
        "approved_scope",
        "reviewer",
        "reviewed_at",
        "valid_from",
        "valid_to",
        "evidence_reference",
        "rationale",
    ):
        decisions[column] = decisions[column].map(_normalise_nullable)
    decisions["decision_status"] = decisions[
        "decision_status"
    ].str.upper()
    decisions["approved_scope"] = decisions[
        "approved_scope"
    ].str.upper()
    decisions["active_candidate"] = decisions[
        "active_candidate"
    ].map(_bool_value)
    decisions["candidate_evidence_changed"] = decisions[
        "candidate_evidence_changed"
    ].map(_bool_value)
    decisions["automatic_reassignment_allowed"] = False
    decisions = decisions.sort_values(
        [
            "active_candidate",
            "route_family",
            "route_a",
            "route_b",
            "direction_id",
        ],
        ascending=[False, True, True, True, True],
        kind="stable",
    ).reset_index(drop=True)

    validation_errors = validate_variant_decisions(decisions)
    invalid_ids = {
        error["decision_id"]
        for error in validation_errors
        if error["decision_id"] != "*"
    }
    has_global_error = any(
        error["decision_id"] == "*"
        for error in validation_errors
    )
    active = decisions["active_candidate"]
    status_counts = decisions.loc[
        active, "decision_status"
    ].value_counts()
    pending_rows = int(status_counts.get("PENDING", 0))
    needs_evidence_rows = int(
        status_counts.get("NEEDS_EVIDENCE", 0)
    )
    invalid_rows = (
        int(len(decisions))
        if has_global_error
        else int(
            decisions["decision_id"].astype(str).isin(invalid_ids).sum()
        )
    )
    overall_status = (
        "FAIL"
        if validation_errors
        else "PENDING"
        if pending_rows or needs_evidence_rows
        else "READY"
    )

    decision_path.parent.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    decisions.to_csv(
        decision_path,
        index=False,
        encoding="utf-8-sig",
    )
    period_token = period.replace("-", "_")
    date_token = reference_date.replace("-", "_")
    day_token = day_type.lower()
    report_path = (
        reports_dir
        / (
            f"route_variant_decisions_{period_token}_{date_token}_"
            f"{day_token}.json"
        )
    )
    result = VariantDecisionResult(
        candidate_path=str(candidate_path),
        decision_path=str(decision_path),
        report_path=str(report_path),
        period=period,
        reference_date=reference_date,
        day_type=day_type,
        total_rows=int(len(decisions)),
        active_candidate_rows=int(active.sum()),
        inactive_candidate_rows=int((~active).sum()),
        pending_rows=pending_rows,
        approved_rows=int(status_counts.get("APPROVED", 0)),
        rejected_rows=int(status_counts.get("REJECTED", 0)),
        needs_evidence_rows=needs_evidence_rows,
        evidence_changed_rows=int(
            decisions.loc[
                active,
                "candidate_evidence_changed",
            ].sum()
        ),
        valid_decision_rows=int(len(decisions) - invalid_rows),
        invalid_decision_rows=invalid_rows,
        overall_status=overall_status,
        automatic_reassignment_allowed=False,
        validation_errors=validation_errors,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
