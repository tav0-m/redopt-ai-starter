from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


REQUIRED_COLUMNS = {
    "decision_id",
    "period",
    "reference_date",
    "day_type",
    "route_family",
    "source_route_id",
    "target_route_id",
    "direction_id",
    "source_destination",
    "target_destination",
    "complementary_periods",
    "demand_matched_ts_codes",
    "source_business_units",
    "target_business_units",
    "confirmed_average_boardings_without_supply",
    "confirmed_target_scheduled_departures",
    "official_source_ids",
    "evidence_blockers",
    "evidence_readiness",
    "required_next_evidence",
    "automatic_decision_allowed",
}

EVIDENCE_REQUEST_SCHEMA = pa.schema(
    [
        ("request_id", pa.string()),
        ("decision_id", pa.string()),
        ("period", pa.string()),
        ("reference_date", pa.string()),
        ("day_type", pa.string()),
        ("route_family", pa.string()),
        ("source_route_id", pa.string()),
        ("target_route_id", pa.string()),
        ("direction_id", pa.int8()),
        ("source_destination", pa.string()),
        ("target_destination", pa.string()),
        ("complementary_periods", pa.string()),
        ("request_type", pa.string()),
        ("blocker_codes", pa.string()),
        ("blocker_count", pa.int8()),
        ("request_priority", pa.string()),
        ("evidence_owner", pa.string()),
        ("required_artifact", pa.string()),
        ("request_question", pa.string()),
        ("current_official_source_ids", pa.string()),
        ("current_required_next_evidence", pa.string()),
        (
            "confirmed_average_boardings_without_supply",
            pa.float64(),
        ),
        ("confirmed_target_scheduled_departures", pa.float64()),
        ("evidence_status", pa.string()),
        ("human_review_required", pa.bool_()),
        ("automatic_decision_allowed", pa.bool_()),
    ]
)

BLOCKER_TO_REQUEST_TYPE = {
    "OPERATIONS_SNAPSHOT_NOT_ALIGNED": "TEMPORAL_SOURCE_ALIGNMENT",
    "GTFS_NOT_HISTORICAL_FOR_REFERENCE_DATE": (
        "TEMPORAL_SOURCE_ALIGNMENT"
    ),
    "DISTINCT_OFFICIAL_TECHNICAL_SERVICES": (
        "TECHNICAL_SERVICE_ATTRIBUTION"
    ),
    "DEMAND_CODES_SUPPORT_SOURCE_NOT_TARGET": (
        "TECHNICAL_SERVICE_ATTRIBUTION"
    ),
    "NO_TARGET_TECHNICAL_CODE_EVIDENCE": (
        "TECHNICAL_SERVICE_ATTRIBUTION"
    ),
    "SOURCE_EXCEPTION_NOT_CONFIRMED": "EXCEPTION_RECONCILIATION",
    "TARGET_EXCEPTION_NOT_CONFIRMED": "EXCEPTION_RECONCILIATION",
    "BUSINESS_UNIT_MISMATCH": "BUSINESS_UNIT_RELATION",
    "DESTINATION_MISMATCH": "DESTINATION_ALIGNMENT",
    "INSUFFICIENT_OFFICIAL_REFERENCES": (
        "OFFICIAL_REFERENCE_COMPLETENESS"
    ),
}

REQUEST_DEFINITIONS = {
    "TECHNICAL_SERVICE_ATTRIBUTION": {
        "priority": "HIGH",
        "owner": "DTPM_AFC",
        "artifact": (
            "Tabla oficial temporal de equivalencia entre codigo "
            "Etapas/AFC, codigo TS, recorrido, sentido y periodo."
        ),
    },
    "TEMPORAL_SOURCE_ALIGNMENT": {
        "priority": "HIGH",
        "owner": "DTPM",
        "artifact": (
            "Snapshot historico oficial de Programa de Operacion y GTFS "
            "que cubra la fecha de referencia."
        ),
    },
    "EXCEPTION_RECONCILIATION": {
        "priority": "HIGH",
        "owner": "REDOPT_DATA",
        "artifact": (
            "Conciliacion reproducible de demanda y oferta para todos los "
            "periodos cuestionados."
        ),
    },
    "BUSINESS_UNIT_RELATION": {
        "priority": "MEDIUM",
        "owner": "DTPM_OPERADOR",
        "artifact": (
            "Programa o resolucion vigente que confirme la relacion entre "
            "las unidades de negocio."
        ),
    },
    "DESTINATION_ALIGNMENT": {
        "priority": "MEDIUM",
        "owner": "DTPM_OPERADOR",
        "artifact": (
            "Ficha o trazado operacional oficial con cabeceras por sentido "
            "y vigencia."
        ),
    },
    "OFFICIAL_REFERENCE_COMPLETENESS": {
        "priority": "MEDIUM",
        "owner": "REDOPT_DATA",
        "artifact": (
            "Registro de al menos tres referencias oficiales aplicables y "
            "temporalmente trazables."
        ),
    },
}


class EvidenceRequestError(ValueError):
    """Indica que la cola de solicitudes de evidencia no es válida."""


@dataclass(frozen=True)
class EvidenceRequestResult:
    evidence_path: str
    output_path: str
    csv_path: str
    report_path: str
    period: str
    reference_date: str
    day_type: str
    evidence_rows: int
    needs_evidence_rows: int
    request_rows: int
    open_request_rows: int
    blocked_decision_rows: int
    high_priority_requests: int
    medium_priority_requests: int
    unique_impacted_average_boardings: float
    unique_impacted_scheduled_departures: float
    request_type_summary: list[dict[str, object]]
    owner_summary: list[dict[str, object]]
    status: str
    human_review_required: bool
    automatic_decision_allowed: bool


def _unique_value(frame: pd.DataFrame, column: str) -> str:
    values = sorted(set(frame[column].dropna().astype(str)))
    if len(values) != 1:
        raise EvidenceRequestError(
            f"El expediente debe contener un único valor en {column}."
        )
    return values[0]


def _bool_value(value: object) -> bool:
    if isinstance(value, bool):
        return value
    token = "" if pd.isna(value) else str(value).strip().casefold()
    if token in {"true", "1", "yes", "si", "sí"}:
        return True
    if token in {"false", "0", "no", ""}:
        return False
    raise EvidenceRequestError(
        f"No se pudo interpretar como booleano: {value}"
    )


def _tokens(value: object) -> list[str]:
    if pd.isna(value):
        return []
    return [
        token.strip()
        for token in str(value).split("|")
        if token.strip()
    ]


def _request_id(decision_id: str, request_type: str) -> str:
    key = f"{decision_id}|{request_type}"
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:12]
    return f"REQ-{digest.upper()}"


def _request_question(
    row: object,
    request_type: str,
) -> str:
    source = str(row.source_route_id)
    target = str(row.target_route_id)
    direction = int(row.direction_id)
    periods = str(row.complementary_periods)
    if request_type == "TECHNICAL_SERVICE_ATTRIBUTION":
        return (
            f"¿Los códigos de Etapas/AFC "
            f"{row.demand_matched_ts_codes} observados en {source}, "
            f"sentido {direction}, deben atribuirse a {target} durante "
            f"{periods} en la fecha {row.reference_date}?"
        )
    if request_type == "TEMPORAL_SOURCE_ALIGNMENT":
        return (
            f"¿Qué snapshot oficial de operación y GTFS cubre "
            f"{row.reference_date} para la familia {row.route_family}?"
        )
    if request_type == "EXCEPTION_RECONCILIATION":
        return (
            f"¿La demanda sin oferta de {source} y la oferta sin demanda "
            f"de {target}, sentido {direction}, se mantienen al reconstruir "
            f"los períodos {periods}?"
        )
    if request_type == "BUSINESS_UNIT_RELATION":
        return (
            f"¿Existe una regla oficial que vincule las unidades "
            f"{row.source_business_units} y {row.target_business_units} "
            f"para {source} y {target} en {row.reference_date}?"
        )
    if request_type == "DESTINATION_ALIGNMENT":
        return (
            f"¿Los destinos {row.source_destination} y "
            f"{row.target_destination} representan la misma operación para "
            f"el sentido {direction} en {row.reference_date}?"
        )
    return (
        f"¿Qué referencias oficiales adicionales documentan la familia "
        f"{row.route_family} en {row.reference_date}?"
    )


def _summary(
    requests: pd.DataFrame,
    column: str,
) -> list[dict[str, object]]:
    if requests.empty:
        return []
    grouped = (
        requests.groupby(column, as_index=False)
        .agg(
            requests=("request_id", "size"),
            blocked_decisions=("decision_id", "nunique"),
            high_priority_requests=(
                "request_priority",
                lambda values: int(values.eq("HIGH").sum()),
            ),
        )
        .sort_values(
            ["high_priority_requests", "requests", column],
            ascending=[False, False, True],
            kind="stable",
        )
    )
    return [
        {
            column: str(getattr(row, column)),
            "requests": int(row.requests),
            "blocked_decisions": int(row.blocked_decisions),
            "high_priority_requests": int(row.high_priority_requests),
        }
        for row in grouped.itertuples(index=False)
    ]


def prepare_evidence_requests(
    *,
    evidence_path: Path,
    processed_dir: Path,
    reports_dir: Path,
) -> EvidenceRequestResult:
    """Convierte brechas probatorias en solicitudes sin decidir ni remapear."""
    if not evidence_path.exists():
        raise EvidenceRequestError(
            f"No existe el expediente de evidencia: {evidence_path}"
        )
    evidence = pd.read_parquet(evidence_path)
    missing = sorted(REQUIRED_COLUMNS - set(evidence.columns))
    if missing:
        raise EvidenceRequestError(
            "Faltan columnas en el expediente de evidencia: "
            + ", ".join(missing)
        )
    if evidence.empty:
        raise EvidenceRequestError(
            "El expediente de evidencia está vacío."
        )
    if evidence["decision_id"].duplicated().any():
        raise EvidenceRequestError(
            "El expediente contiene decision_id duplicados."
        )
    if evidence["automatic_decision_allowed"].map(_bool_value).any():
        raise EvidenceRequestError(
            "El expediente no puede habilitar decisiones automáticas."
        )

    period = _unique_value(evidence, "period")
    reference_date = _unique_value(evidence, "reference_date")
    day_type = _unique_value(evidence, "day_type")
    needs_evidence = evidence.loc[
        evidence["evidence_readiness"].astype(str).eq("NEEDS_EVIDENCE")
    ].copy()

    rows: list[dict[str, object]] = []
    for row in needs_evidence.itertuples(index=False):
        blockers = _tokens(row.evidence_blockers)
        if not blockers:
            raise EvidenceRequestError(
                f"{row.decision_id} requiere evidencia, pero no tiene "
                "bloqueadores."
            )
        unknown = sorted(set(blockers) - set(BLOCKER_TO_REQUEST_TYPE))
        if unknown:
            raise EvidenceRequestError(
                f"{row.decision_id} contiene bloqueadores desconocidos: "
                + ", ".join(unknown)
            )
        grouped: dict[str, list[str]] = {}
        for blocker in blockers:
            request_type = BLOCKER_TO_REQUEST_TYPE[blocker]
            grouped.setdefault(request_type, []).append(blocker)
        for request_type, request_blockers in grouped.items():
            definition = REQUEST_DEFINITIONS[request_type]
            rows.append(
                {
                    "request_id": _request_id(
                        str(row.decision_id),
                        request_type,
                    ),
                    "decision_id": str(row.decision_id),
                    "period": period,
                    "reference_date": reference_date,
                    "day_type": day_type,
                    "route_family": str(row.route_family),
                    "source_route_id": str(row.source_route_id),
                    "target_route_id": str(row.target_route_id),
                    "direction_id": int(row.direction_id),
                    "source_destination": str(row.source_destination),
                    "target_destination": str(row.target_destination),
                    "complementary_periods": str(
                        row.complementary_periods
                    ),
                    "request_type": request_type,
                    "blocker_codes": "|".join(request_blockers),
                    "blocker_count": len(request_blockers),
                    "request_priority": str(definition["priority"]),
                    "evidence_owner": str(definition["owner"]),
                    "required_artifact": str(definition["artifact"]),
                    "request_question": _request_question(
                        row,
                        request_type,
                    ),
                    "current_official_source_ids": str(
                        row.official_source_ids
                    ),
                    "current_required_next_evidence": str(
                        row.required_next_evidence
                    ),
                    "confirmed_average_boardings_without_supply": round(
                        float(
                            row.confirmed_average_boardings_without_supply
                        ),
                        4,
                    ),
                    "confirmed_target_scheduled_departures": round(
                        float(row.confirmed_target_scheduled_departures),
                        4,
                    ),
                    "evidence_status": "OPEN",
                    "human_review_required": True,
                    "automatic_decision_allowed": False,
                }
            )

    columns = [field.name for field in EVIDENCE_REQUEST_SCHEMA]
    requests = pd.DataFrame(rows, columns=columns)
    if not requests.empty:
        requests["direction_id"] = requests["direction_id"].astype("int8")
        requests["blocker_count"] = requests["blocker_count"].astype("int8")
        requests["_priority_order"] = requests["request_priority"].map(
            {"HIGH": 0, "MEDIUM": 1, "LOW": 2}
        )
        requests = requests.sort_values(
            [
                "_priority_order",
                "confirmed_average_boardings_without_supply",
                "request_type",
                "route_family",
                "direction_id",
            ],
            ascending=[True, False, True, True, True],
            kind="stable",
        )[columns].reset_index(drop=True)
    if requests["request_id"].duplicated().any():
        raise EvidenceRequestError(
            "La cola produjo request_id duplicados."
        )
    if (
        requests["automatic_decision_allowed"].any()
        or not requests["human_review_required"].all()
    ):
        raise EvidenceRequestError(
            "Las solicitudes no pueden habilitar decisiones automáticas."
        )
    requested_decisions = set(requests["decision_id"].astype(str))
    blocked_decisions = set(needs_evidence["decision_id"].astype(str))
    if requested_decisions != blocked_decisions:
        raise EvidenceRequestError(
            "La cola no cubre exactamente las decisiones bloqueadas."
        )

    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    period_token = period.replace("-", "_")
    date_token = reference_date.replace("-", "_")
    day_token = day_type.lower()
    stem = (
        f"variant_evidence_requests_{period_token}_{date_token}_{day_token}"
    )
    output_path = processed_dir / f"{stem}.parquet"
    csv_path = processed_dir / f"{stem}.csv"
    report_path = reports_dir / f"{stem}.json"
    table = pa.Table.from_pandas(
        requests,
        schema=EVIDENCE_REQUEST_SCHEMA,
        preserve_index=False,
        safe=True,
    )
    pq.write_table(table, output_path, compression="zstd")
    requests.to_csv(csv_path, index=False, encoding="utf-8-sig")

    unique_impacted = needs_evidence.drop_duplicates("decision_id")
    result = EvidenceRequestResult(
        evidence_path=str(evidence_path),
        output_path=str(output_path),
        csv_path=str(csv_path),
        report_path=str(report_path),
        period=period,
        reference_date=reference_date,
        day_type=day_type,
        evidence_rows=int(len(evidence)),
        needs_evidence_rows=int(len(needs_evidence)),
        request_rows=int(len(requests)),
        open_request_rows=int(
            requests["evidence_status"].eq("OPEN").sum()
        ),
        blocked_decision_rows=len(blocked_decisions),
        high_priority_requests=int(
            requests["request_priority"].eq("HIGH").sum()
        ),
        medium_priority_requests=int(
            requests["request_priority"].eq("MEDIUM").sum()
        ),
        unique_impacted_average_boardings=round(
            float(
                unique_impacted[
                    "confirmed_average_boardings_without_supply"
                ].sum()
            ),
            4,
        ),
        unique_impacted_scheduled_departures=round(
            float(
                unique_impacted[
                    "confirmed_target_scheduled_departures"
                ].sum()
            ),
            4,
        ),
        request_type_summary=_summary(requests, "request_type"),
        owner_summary=_summary(requests, "evidence_owner"),
        status=(
            "OPEN_REQUESTS" if not requests.empty else "NO_OPEN_REQUESTS"
        ),
        human_review_required=not requests.empty,
        automatic_decision_allowed=False,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
