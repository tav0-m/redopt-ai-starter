from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path

import pandas as pd

from redopt.governance.variant_decisions import (
    DECISION_COLUMNS,
    validate_variant_decisions,
)


PROPOSAL_COLUMNS = [
    "proposal_id",
    "decision_id",
    "period",
    "reference_date",
    "day_type",
    "source_route_id",
    "proposed_route_id",
    "direction_id",
    "period_code",
    "period_order",
    "time_range",
    "source_destination",
    "target_destination",
    "source_technical_service_codes",
    "source_mapping_methods",
    "current_source_average_boardings",
    "current_source_scheduled_departures",
    "current_target_average_boardings",
    "current_target_scheduled_departures",
    "current_target_scheduled_capacity_places",
    "projected_average_boardings_transferred",
    "projected_source_average_boardings",
    "projected_target_average_boardings",
    "projected_target_boardings_per_departure",
    "projected_target_capacity_intensity_pct",
    "source_diagnostic_status",
    "target_diagnostic_status",
    "relation_score",
    "reviewer",
    "reviewed_at",
    "valid_from",
    "valid_to",
    "evidence_reference",
    "rationale",
    "proposal_status",
    "proposal_only",
    "automatic_application_allowed",
]

DECISION_REQUIRED_COLUMNS = set(DECISION_COLUMNS)
CROSSWALK_REQUIRED_COLUMNS = {
    "period",
    "reference_date",
    "technical_service_code",
    "route_id",
    "direction_id",
    "mapping_method",
    "matched_to_operations",
}
KPI_REQUIRED_COLUMNS = {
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
    "scheduled_departures",
    "scheduled_capacity_places",
    "average_boardings",
    "diagnostic_status",
}


class VariantOverrideError(ValueError):
    """Indica que no puede generarse una propuesta segura de override."""


@dataclass(frozen=True)
class VariantOverrideProposalResult:
    decision_path: str
    crosswalk_path: str
    network_kpi_path: str
    output_path: str
    csv_path: str
    report_path: str
    period: str
    reference_date: str
    day_type: str
    active_decisions: int
    pending_decisions: int
    approved_related_service_decisions: int
    approved_override_decisions: int
    applicable_override_decisions: int
    expired_override_decisions: int
    proposal_rows: int
    affected_source_route_directions: int
    affected_periods: int
    source_technical_service_codes: int
    projected_average_boardings_transferred: float
    projected_demand_without_supply_resolved: float
    projected_supply_without_demand_resolved_rows: int
    maximum_projected_capacity_intensity_pct: float | None
    status: str
    proposal_only: bool
    automatic_application_allowed: bool


def _normalise(value: object) -> str:
    if pd.isna(value):
        return ""
    return str(value).strip()


def _bool_value(value: object) -> bool:
    if isinstance(value, bool):
        return value
    token = _normalise(value).casefold()
    if token in {"true", "1", "yes", "si", "sí"}:
        return True
    if token in {"false", "0", "no", ""}:
        return False
    raise VariantOverrideError(
        f"No se pudo interpretar como booleano: {value}"
    )


def _unique_value(
    frame: pd.DataFrame,
    column: str,
    label: str,
) -> str:
    values = sorted(set(frame[column].dropna().astype(str)))
    if len(values) != 1:
        raise VariantOverrideError(
            f"{label} debe contener un único valor en {column}."
        )
    return values[0]


def _require_columns(
    frame: pd.DataFrame,
    required: set[str],
    label: str,
) -> None:
    missing = sorted(required - set(frame.columns))
    if missing:
        raise VariantOverrideError(
            f"Faltan columnas en {label}: " + ", ".join(missing)
        )


def _load_decisions(path: Path) -> pd.DataFrame:
    if not path.exists():
        raise VariantOverrideError(
            f"No existe el registro de decisiones: {path}"
        )
    decisions = pd.read_csv(
        path,
        dtype="string",
        keep_default_na=False,
    )
    _require_columns(
        decisions,
        DECISION_REQUIRED_COLUMNS,
        "el registro de decisiones",
    )
    errors = validate_variant_decisions(decisions)
    if errors:
        preview = "; ".join(
            (
                f"{error['decision_id']}:{error['field']} "
                f"{error['message']}"
            )
            for error in errors[:10]
        )
        raise VariantOverrideError(
            "El registro contiene decisiones inválidas: " + preview
        )
    return decisions


def _load_crosswalk(
    path: Path,
) -> tuple[pd.DataFrame, str, str]:
    if not path.exists():
        raise VariantOverrideError(
            f"No existe la homologación de servicios: {path}"
        )
    crosswalk = pd.read_parquet(path)
    _require_columns(
        crosswalk,
        CROSSWALK_REQUIRED_COLUMNS,
        "la homologación de servicios",
    )
    period = _unique_value(crosswalk, "period", "La homologación")
    reference_date = _unique_value(
        crosswalk,
        "reference_date",
        "La homologación",
    )
    usable = crosswalk.loc[
        crosswalk["matched_to_operations"].map(_bool_value)
        & crosswalk["technical_service_code"].notna()
        & crosswalk["route_id"].notna()
        & crosswalk["direction_id"].notna()
    ].copy()
    if usable.empty:
        raise VariantOverrideError(
            "La homologación no contiene servicios utilizables."
        )
    duplicates = usable.duplicated(
        "technical_service_code",
        keep=False,
    )
    if duplicates.any():
        raise VariantOverrideError(
            "La homologación asigna un código técnico a más de un "
            "recorrido-sentido."
        )
    usable["route_key"] = (
        usable["route_id"].astype(str).str.strip().str.casefold()
    )
    usable["direction_id"] = usable["direction_id"].astype(int)
    return usable, period, reference_date


def _load_kpis(
    path: Path,
) -> tuple[pd.DataFrame, str, str, str]:
    if not path.exists():
        raise VariantOverrideError(
            f"No existe el dataset de KPIs de red: {path}"
        )
    kpis = pd.read_parquet(path)
    _require_columns(kpis, KPI_REQUIRED_COLUMNS, "los KPIs de red")
    if kpis.empty:
        raise VariantOverrideError("El dataset de KPIs de red está vacío.")
    period = _unique_value(kpis, "period", "Los KPIs de red")
    reference_date = _unique_value(
        kpis,
        "reference_date",
        "Los KPIs de red",
    )
    day_type = _unique_value(kpis, "day_type", "Los KPIs de red")
    kpis = kpis.copy()
    kpis["route_key"] = (
        kpis["route_id"].astype(str).str.strip().str.casefold()
    )
    kpis["direction_id"] = kpis["direction_id"].astype(int)
    duplicate_keys = kpis.duplicated(
        ["route_key", "direction_id", "period_code"],
        keep=False,
    )
    if duplicate_keys.any():
        raise VariantOverrideError(
            "Los KPIs contienen claves recorrido-sentido-período "
            "duplicadas."
        )
    return kpis, period, reference_date, day_type


def _proposal_id(decision_id: str, period_code: str) -> str:
    key = f"{decision_id}|{period_code}"
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:12]
    return f"OVR-{digest.upper()}"


def _periods(value: object) -> list[str]:
    periods = [
        token.strip().upper()
        for token in _normalise(value).split("|")
        if token.strip()
    ]
    if not periods:
        raise VariantOverrideError(
            "Una decisión de override no contiene períodos "
            "complementarios."
        )
    if len(periods) != len(set(periods)):
        raise VariantOverrideError(
            "Una decisión contiene períodos complementarios duplicados."
        )
    return periods


def _date_or_error(
    value: object,
    *,
    decision_id: str,
    field: str,
) -> date:
    try:
        return date.fromisoformat(_normalise(value))
    except ValueError:
        raise VariantOverrideError(
            f"{decision_id} contiene {field} inválido."
        ) from None


def _lookup_kpi(
    lookup: pd.DataFrame,
    *,
    route_id: str,
    direction_id: int,
    period_code: str,
    decision_id: str,
) -> pd.Series:
    key = (route_id.casefold(), direction_id, period_code)
    try:
        row = lookup.loc[key]
    except KeyError:
        raise VariantOverrideError(
            f"{decision_id}: no existe {route_id}, sentido "
            f"{direction_id}, período {period_code} en los KPIs."
        ) from None
    if isinstance(row, pd.DataFrame):
        raise VariantOverrideError(
            f"{decision_id}: la clave {route_id}, sentido "
            f"{direction_id}, período {period_code} no es única."
        )
    return row


def _empty_proposals() -> pd.DataFrame:
    frame = pd.DataFrame(columns=PROPOSAL_COLUMNS)
    dtypes = {column: "string" for column in PROPOSAL_COLUMNS}
    dtypes.update(
        {
            "direction_id": "int64",
            "period_order": "int64",
            "current_source_average_boardings": "float64",
            "current_source_scheduled_departures": "float64",
            "current_target_average_boardings": "float64",
            "current_target_scheduled_departures": "float64",
            "current_target_scheduled_capacity_places": "float64",
            "projected_average_boardings_transferred": "float64",
            "projected_source_average_boardings": "float64",
            "projected_target_average_boardings": "float64",
            "projected_target_boardings_per_departure": "float64",
            "projected_target_capacity_intensity_pct": "float64",
            "relation_score": "float64",
            "proposal_only": "bool",
            "automatic_application_allowed": "bool",
        }
    )
    return frame.astype(dtypes)


def _round(value: object) -> float:
    return round(float(value), 4)


def propose_variant_overrides(
    *,
    decision_path: Path,
    crosswalk_path: Path,
    network_kpi_path: Path,
    processed_dir: Path,
    reports_dir: Path,
) -> VariantOverrideProposalResult:
    """Genera propuestas por período sin modificar la homologación."""
    decisions = _load_decisions(decision_path)
    crosswalk, crosswalk_period, crosswalk_date = _load_crosswalk(
        crosswalk_path
    )
    kpis, period, reference_date, day_type = _load_kpis(network_kpi_path)
    if (crosswalk_period, crosswalk_date) != (period, reference_date):
        raise VariantOverrideError(
            "La homologación y los KPIs no están alineados en período "
            "y fecha de referencia."
        )

    selected = decisions.loc[
        decisions["period"].astype(str).eq(period)
        & decisions["reference_date"].astype(str).eq(reference_date)
        & decisions["day_type"].astype(str).str.upper().eq(day_type)
        & decisions["active_candidate"].map(_bool_value)
    ].copy()
    if selected.empty:
        raise VariantOverrideError(
            "No hay decisiones activas alineadas con los KPIs."
        )
    selected["decision_status"] = (
        selected["decision_status"].astype(str).str.upper()
    )
    selected["approved_scope"] = (
        selected["approved_scope"].astype(str).str.upper()
    )
    status_counts = selected["decision_status"].value_counts()
    related_only = selected[
        selected["decision_status"].eq("APPROVED")
        & selected["approved_scope"].eq("RELATED_SERVICE_ONLY")
    ]
    approved = selected[
        selected["decision_status"].eq("APPROVED")
        & selected["approved_scope"].eq(
            "CROSSWALK_OVERRIDE_CANDIDATE"
        )
    ].copy()

    reference = date.fromisoformat(reference_date)
    applicable_rows: list[pd.Series] = []
    expired_rows = 0
    for row in approved.itertuples(index=False):
        values = pd.Series(row._asdict())
        valid_from = _date_or_error(
            values["valid_from"],
            decision_id=str(values["decision_id"]),
            field="valid_from",
        )
        valid_to_text = _normalise(values["valid_to"])
        valid_to = (
            _date_or_error(
                valid_to_text,
                decision_id=str(values["decision_id"]),
                field="valid_to",
            )
            if valid_to_text
            else None
        )
        if reference < valid_from or (
            valid_to is not None and reference > valid_to
        ):
            expired_rows += 1
            continue
        applicable_rows.append(values)

    kpi_lookup = kpis.set_index(
        ["route_key", "direction_id", "period_code"],
        drop=False,
    )
    proposal_rows: list[dict[str, object]] = []
    source_codes: set[str] = set()
    for decision in applicable_rows:
        decision_id = _normalise(decision["decision_id"])
        source_route = _normalise(decision["demand_exception_route"])
        target_route = _normalise(decision["supply_exception_route"])
        direction_id = int(decision["direction_id"])
        if not source_route or not target_route:
            raise VariantOverrideError(
                f"{decision_id}: faltan recorridos fuente o destino."
            )
        if source_route.casefold() == target_route.casefold():
            raise VariantOverrideError(
                f"{decision_id}: el recorrido fuente y destino coinciden."
            )
        mapping = crosswalk.loc[
            crosswalk["route_key"].eq(source_route.casefold())
            & crosswalk["direction_id"].eq(direction_id)
        ]
        if mapping.empty:
            raise VariantOverrideError(
                f"{decision_id}: no hay códigos técnicos homologados a "
                f"{source_route}, sentido {direction_id}."
            )
        codes = sorted(
            mapping["technical_service_code"].astype(str).unique()
        )
        methods = sorted(mapping["mapping_method"].astype(str).unique())
        source_codes.update(codes)
        for period_code in _periods(
            decision["complementary_periods"]
        ):
            source = _lookup_kpi(
                kpi_lookup,
                route_id=source_route,
                direction_id=direction_id,
                period_code=period_code,
                decision_id=decision_id,
            )
            target = _lookup_kpi(
                kpi_lookup,
                route_id=target_route,
                direction_id=direction_id,
                period_code=period_code,
                decision_id=decision_id,
            )
            source_boardings = float(source["average_boardings"])
            source_departures = float(source["scheduled_departures"])
            target_boardings = float(target["average_boardings"])
            target_departures = float(target["scheduled_departures"])
            target_capacity = float(
                target["scheduled_capacity_places"]
            )
            if source_boardings <= 0 or source_departures > 1e-6:
                raise VariantOverrideError(
                    f"{decision_id}: {source_route}, período "
                    f"{period_code}, ya no representa demanda sin oferta."
                )
            if target_boardings > 1e-6 or target_departures <= 0:
                raise VariantOverrideError(
                    f"{decision_id}: {target_route}, período "
                    f"{period_code}, ya no representa oferta sin demanda."
                )
            if target_capacity <= 0:
                raise VariantOverrideError(
                    f"{decision_id}: {target_route}, período "
                    f"{period_code}, no tiene capacidad programada."
                )
            projected_target = target_boardings + source_boardings
            projected_per_departure = (
                projected_target / target_departures
            )
            projected_intensity = projected_target / target_capacity * 100
            proposal_rows.append(
                {
                    "proposal_id": _proposal_id(
                        decision_id,
                        period_code,
                    ),
                    "decision_id": decision_id,
                    "period": period,
                    "reference_date": reference_date,
                    "day_type": day_type,
                    "source_route_id": source_route,
                    "proposed_route_id": target_route,
                    "direction_id": direction_id,
                    "period_code": period_code,
                    "period_order": int(source["period_order"]),
                    "time_range": (
                        f"{source['start_time']}-{source['end_time']}"
                    ),
                    "source_destination": _normalise(
                        source["destination"]
                    ),
                    "target_destination": _normalise(
                        target["destination"]
                    ),
                    "source_technical_service_codes": "|".join(codes),
                    "source_mapping_methods": "|".join(methods),
                    "current_source_average_boardings": _round(
                        source_boardings
                    ),
                    "current_source_scheduled_departures": _round(
                        source_departures
                    ),
                    "current_target_average_boardings": _round(
                        target_boardings
                    ),
                    "current_target_scheduled_departures": _round(
                        target_departures
                    ),
                    "current_target_scheduled_capacity_places": _round(
                        target_capacity
                    ),
                    "projected_average_boardings_transferred": _round(
                        source_boardings
                    ),
                    "projected_source_average_boardings": 0.0,
                    "projected_target_average_boardings": _round(
                        projected_target
                    ),
                    "projected_target_boardings_per_departure": _round(
                        projected_per_departure
                    ),
                    "projected_target_capacity_intensity_pct": _round(
                        projected_intensity
                    ),
                    "source_diagnostic_status": _normalise(
                        source["diagnostic_status"]
                    ),
                    "target_diagnostic_status": _normalise(
                        target["diagnostic_status"]
                    ),
                    "relation_score": _round(decision["relation_score"]),
                    "reviewer": _normalise(decision["reviewer"]),
                    "reviewed_at": _normalise(decision["reviewed_at"]),
                    "valid_from": _normalise(decision["valid_from"]),
                    "valid_to": _normalise(decision["valid_to"]),
                    "evidence_reference": _normalise(
                        decision["evidence_reference"]
                    ),
                    "rationale": _normalise(decision["rationale"]),
                    "proposal_status": "REVIEW_REQUIRED",
                    "proposal_only": True,
                    "automatic_application_allowed": False,
                }
            )

    proposals = (
        pd.DataFrame(proposal_rows, columns=PROPOSAL_COLUMNS)
        if proposal_rows
        else _empty_proposals()
    )
    if not proposals.empty:
        for key in (
            ["source_route_id", "direction_id", "period_code"],
            ["proposed_route_id", "direction_id", "period_code"],
        ):
            duplicates = proposals.duplicated(key, keep=False)
            if duplicates.any():
                raise VariantOverrideError(
                    "Las decisiones generan propuestas superpuestas en "
                    + ", ".join(key)
                    + "."
                )
        proposals = proposals.sort_values(
            [
                "source_route_id",
                "direction_id",
                "period_order",
            ],
            kind="stable",
        ).reset_index(drop=True)

    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    period_token = period.replace("-", "_")
    date_token = reference_date.replace("-", "_")
    day_token = day_type.lower()
    stem = (
        f"route_variant_override_proposals_{period_token}_{date_token}_"
        f"{day_token}"
    )
    output_path = processed_dir / f"{stem}.parquet"
    csv_path = processed_dir / f"{stem}.csv"
    report_path = reports_dir / f"{stem}.json"
    temporary_path = output_path.with_suffix(".parquet.part")
    proposals.to_parquet(
        temporary_path,
        index=False,
        compression="zstd",
    )
    temporary_path.replace(output_path)
    proposals.to_csv(csv_path, index=False, encoding="utf-8-sig")

    transferred = float(
        proposals["projected_average_boardings_transferred"].sum()
    )
    resolved_supply_rows = int(
        (
            proposals["current_target_average_boardings"].eq(0)
            & proposals[
                "projected_average_boardings_transferred"
            ].gt(0)
        ).sum()
    )
    maximum_intensity = (
        None
        if proposals.empty
        else _round(
            proposals[
                "projected_target_capacity_intensity_pct"
            ].max()
        )
    )
    status = (
        "READY_FOR_REVIEW"
        if proposal_rows
        else (
            "BLOCKED_PENDING_GOVERNANCE"
            if int(status_counts.get("PENDING", 0))
            or int(status_counts.get("NEEDS_EVIDENCE", 0))
            else "NO_APPLICABLE_OVERRIDES"
        )
    )
    result = VariantOverrideProposalResult(
        decision_path=str(decision_path),
        crosswalk_path=str(crosswalk_path),
        network_kpi_path=str(network_kpi_path),
        output_path=str(output_path),
        csv_path=str(csv_path),
        report_path=str(report_path),
        period=period,
        reference_date=reference_date,
        day_type=day_type,
        active_decisions=int(len(selected)),
        pending_decisions=int(status_counts.get("PENDING", 0)),
        approved_related_service_decisions=int(len(related_only)),
        approved_override_decisions=int(len(approved)),
        applicable_override_decisions=int(len(applicable_rows)),
        expired_override_decisions=expired_rows,
        proposal_rows=int(len(proposals)),
        affected_source_route_directions=int(
            proposals[
                ["source_route_id", "direction_id"]
            ].drop_duplicates().shape[0]
        ),
        affected_periods=int(
            proposals[
                [
                    "source_route_id",
                    "direction_id",
                    "period_code",
                ]
            ].drop_duplicates().shape[0]
        ),
        source_technical_service_codes=len(source_codes),
        projected_average_boardings_transferred=round(
            transferred,
            4,
        ),
        projected_demand_without_supply_resolved=round(
            transferred,
            4,
        ),
        projected_supply_without_demand_resolved_rows=(
            resolved_supply_rows
        ),
        maximum_projected_capacity_intensity_pct=maximum_intensity,
        status=status,
        proposal_only=True,
        automatic_application_allowed=False,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
