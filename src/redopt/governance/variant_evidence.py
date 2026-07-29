from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import date, datetime
from pathlib import Path

import pandas as pd

from redopt.governance.variant_decisions import (
    DECISION_COLUMNS,
    validate_variant_decisions,
)


EVIDENCE_COLUMNS = [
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
    "same_destination",
    "same_business_unit",
    "ordered_stop_containment_pct",
    "relation_score",
    "relation_level",
    "complementary_periods",
    "source_supply_ts_codes",
    "target_supply_ts_codes",
    "demand_matched_ts_codes",
    "demand_codes_support_source",
    "demand_codes_support_target",
    "official_technical_services_are_distinct",
    "source_business_units",
    "target_business_units",
    "source_exception_periods_confirmed",
    "target_exception_periods_confirmed",
    "confirmed_average_boardings_without_supply",
    "confirmed_target_scheduled_departures",
    "operations_snapshot_valid_from",
    "operations_snapshot_valid_to",
    "operations_snapshot_covers_reference_date",
    "gtfs_feed_version",
    "gtfs_feed_start_date",
    "gtfs_feed_end_date",
    "gtfs_feed_covers_reference_date",
    "gtfs_temporal_gap_days",
    "official_source_ids",
    "official_source_count",
    "evidence_blockers",
    "evidence_blocker_count",
    "evidence_readiness",
    "suggested_decision_status",
    "suggested_approved_scope",
    "required_next_evidence",
    "human_action",
    "automatic_decision_allowed",
]

DECISION_REQUIRED_COLUMNS = set(DECISION_COLUMNS)
CROSSWALK_REQUIRED_COLUMNS = {
    "period",
    "reference_date",
    "matched_ts_code",
    "route_id",
    "direction_id",
    "matched_to_operations",
}
SUPPLY_REQUIRED_COLUMNS = {
    "reference_date",
    "snapshot_valid_from",
    "snapshot_valid_to",
    "business_unit",
    "ts_code",
    "route_id",
    "direction_id",
    "day_type",
    "period_code",
    "scheduled_departures",
}
KPI_REQUIRED_COLUMNS = {
    "period",
    "reference_date",
    "day_type",
    "route_id",
    "direction_id",
    "period_code",
    "average_boardings",
    "scheduled_departures",
    "diagnostic_status",
}
SOURCE_REQUIRED_COLUMNS = {
    "source_id",
    "route_family",
    "publisher",
    "source_type",
    "url",
    "source_date",
    "observed_at",
    "temporal_scope",
    "supports",
}


class VariantEvidenceError(ValueError):
    """Indica que no puede construirse evidencia reproducible."""


@dataclass(frozen=True)
class VariantEvidenceResult:
    decision_path: str
    crosswalk_path: str
    supply_path: str
    network_kpi_path: str
    gtfs_feed_info_path: str
    source_registry_path: str
    output_path: str
    csv_path: str
    report_path: str
    period: str
    reference_date: str
    day_type: str
    decision_rows: int
    ready_for_human_review_rows: int
    needs_evidence_rows: int
    distinct_technical_service_rows: int
    target_code_supported_rows: int
    operations_snapshot_covers_reference_date: bool
    gtfs_feed_covers_reference_date: bool
    gtfs_feed_version: str
    gtfs_feed_start_date: str
    gtfs_feed_end_date: str
    gtfs_temporal_gap_days: int
    official_source_rows: int
    output_sha256: str
    overall_status: str
    automatic_decision_allowed: bool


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
    raise VariantEvidenceError(
        f"No se pudo interpretar como booleano: {value}"
    )


def _require_columns(
    frame: pd.DataFrame,
    required: set[str],
    label: str,
) -> None:
    missing = sorted(required - set(frame.columns))
    if missing:
        raise VariantEvidenceError(
            f"Faltan columnas en {label}: " + ", ".join(missing)
        )


def _unique_value(
    frame: pd.DataFrame,
    column: str,
    label: str,
) -> str:
    values = sorted(set(frame[column].dropna().astype(str)))
    if len(values) != 1:
        raise VariantEvidenceError(
            f"{label} debe contener un único valor en {column}."
        )
    return values[0]


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _parse_date(value: object, label: str) -> date:
    token = _normalise(value)
    try:
        return date.fromisoformat(token)
    except ValueError:
        raise VariantEvidenceError(
            f"{label} debe usar el formato AAAA-MM-DD: {token}"
        ) from None


def _read_decisions(path: Path) -> pd.DataFrame:
    if not path.exists():
        raise VariantEvidenceError(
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
        raise VariantEvidenceError(
            "El registro contiene decisiones inválidas: " + preview
        )
    return decisions


def _read_feed_info(
    path: Path,
) -> tuple[str, date, date]:
    if not path.exists():
        raise VariantEvidenceError(
            f"No existe feed_info.txt: {path}"
        )
    feed = pd.read_csv(path, dtype="string")
    required = {
        "feed_start_date",
        "feed_end_date",
        "feed_version",
    }
    _require_columns(feed, required, "feed_info.txt")
    if len(feed) != 1:
        raise VariantEvidenceError(
            "feed_info.txt debe contener una única fila."
        )
    row = feed.iloc[0]
    try:
        start = datetime.strptime(
            _normalise(row["feed_start_date"]),
            "%Y%m%d",
        ).date()
        end = datetime.strptime(
            _normalise(row["feed_end_date"]),
            "%Y%m%d",
        ).date()
    except ValueError:
        raise VariantEvidenceError(
            "Las fechas de feed_info.txt deben usar AAAAMMDD."
        ) from None
    if end < start:
        raise VariantEvidenceError(
            "feed_end_date es anterior a feed_start_date."
        )
    return _normalise(row["feed_version"]), start, end


def _read_source_registry(path: Path) -> pd.DataFrame:
    if not path.exists():
        raise VariantEvidenceError(
            f"No existe el registro de fuentes: {path}"
        )
    sources = pd.read_csv(
        path,
        dtype="string",
        keep_default_na=False,
    )
    _require_columns(
        sources,
        SOURCE_REQUIRED_COLUMNS,
        "el registro de fuentes",
    )
    if sources.empty:
        raise VariantEvidenceError(
            "El registro de fuentes está vacío."
        )
    if sources["source_id"].duplicated().any():
        raise VariantEvidenceError(
            "El registro de fuentes contiene source_id duplicados."
        )
    invalid_url = ~sources["url"].str.startswith(
        ("https://www.dtpm.cl/", "https://www.red.cl/")
    )
    if invalid_url.any():
        raise VariantEvidenceError(
            "Las fuentes deben pertenecer a DTPM o Red Movilidad."
        )
    for field in ("source_date", "observed_at"):
        for value in sources[field]:
            if _normalise(value):
                _parse_date(value, field)
    return sources


def _sets(values: pd.Series) -> set[str]:
    return {
        token
        for value in values.dropna().astype(str)
        for token in [_normalise(value)]
        if token
    }


def _joined(values: set[str]) -> str:
    return "|".join(sorted(values))


def _periods(value: object) -> list[str]:
    result = [
        token.strip().upper()
        for token in _normalise(value).split("|")
        if token.strip()
    ]
    if not result:
        raise VariantEvidenceError(
            "Una decisión no contiene períodos complementarios."
        )
    return result


def _gap_days(reference: date, start: date, end: date) -> int:
    if reference < start:
        return (start - reference).days
    if reference > end:
        return (reference - end).days
    return 0


def _family_sources(
    sources: pd.DataFrame,
    family: str,
) -> set[str]:
    selected = sources.loc[
        sources["route_family"].astype(str).str.upper().isin(
            {"ALL", family.upper()}
        )
    ]
    return _sets(selected["source_id"])


def audit_variant_evidence(
    *,
    decision_path: Path,
    crosswalk_path: Path,
    supply_path: Path,
    network_kpi_path: Path,
    gtfs_feed_info_path: Path,
    source_registry_path: Path,
    processed_dir: Path,
    reports_dir: Path,
) -> VariantEvidenceResult:
    """Construye evidencia y recomendaciones sin decidir automáticamente."""
    decisions = _read_decisions(decision_path)
    sources = _read_source_registry(source_registry_path)
    for path, label in (
        (crosswalk_path, "la homologación"),
        (supply_path, "la oferta"),
        (network_kpi_path, "los KPIs"),
    ):
        if not path.exists():
            raise VariantEvidenceError(f"No existe {label}: {path}")
    crosswalk = pd.read_parquet(crosswalk_path)
    supply = pd.read_parquet(supply_path)
    kpis = pd.read_parquet(network_kpi_path)
    _require_columns(
        crosswalk,
        CROSSWALK_REQUIRED_COLUMNS,
        "la homologación",
    )
    _require_columns(supply, SUPPLY_REQUIRED_COLUMNS, "la oferta")
    _require_columns(kpis, KPI_REQUIRED_COLUMNS, "los KPIs")

    period = _unique_value(kpis, "period", "Los KPIs")
    reference_date = _unique_value(
        kpis,
        "reference_date",
        "Los KPIs",
    )
    day_type = _unique_value(kpis, "day_type", "Los KPIs")
    if (
        _unique_value(crosswalk, "period", "La homologación") != period
        or _unique_value(
            crosswalk,
            "reference_date",
            "La homologación",
        )
        != reference_date
        or _unique_value(
            supply,
            "reference_date",
            "La oferta",
        )
        != reference_date
    ):
        raise VariantEvidenceError(
            "Decisiones, homologación, oferta y KPIs no están alineados."
        )

    selected = decisions.loc[
        decisions["period"].astype(str).eq(period)
        & decisions["reference_date"].astype(str).eq(reference_date)
        & decisions["day_type"].astype(str).str.upper().eq(day_type)
        & decisions["active_candidate"].map(_bool_value)
    ].copy()
    if selected.empty:
        raise VariantEvidenceError(
            "No hay decisiones activas alineadas con los KPIs."
        )

    reference = _parse_date(reference_date, "reference_date")
    snapshot_start = _parse_date(
        _unique_value(
            supply,
            "snapshot_valid_from",
            "La oferta",
        ),
        "snapshot_valid_from",
    )
    snapshot_end = _parse_date(
        _unique_value(
            supply,
            "snapshot_valid_to",
            "La oferta",
        ),
        "snapshot_valid_to",
    )
    operations_aligned = snapshot_start <= reference <= snapshot_end
    feed_version, feed_start, feed_end = _read_feed_info(
        gtfs_feed_info_path
    )
    gtfs_aligned = feed_start <= reference <= feed_end
    gtfs_gap = _gap_days(reference, feed_start, feed_end)

    supply = supply.loc[
        supply["day_type"].astype(str).eq(day_type)
    ].copy()
    supply["route_key"] = (
        supply["route_id"].astype(str).str.strip().str.casefold()
    )
    supply["direction_id"] = supply["direction_id"].astype(int)
    crosswalk = crosswalk.loc[
        crosswalk["matched_to_operations"].map(_bool_value)
    ].copy()
    crosswalk["route_key"] = (
        crosswalk["route_id"].astype(str).str.strip().str.casefold()
    )
    crosswalk["direction_id"] = crosswalk["direction_id"].astype(int)
    kpis = kpis.copy()
    kpis["route_key"] = (
        kpis["route_id"].astype(str).str.strip().str.casefold()
    )
    kpis["direction_id"] = kpis["direction_id"].astype(int)

    rows: list[dict[str, object]] = []
    for decision in selected.itertuples(index=False):
        values = decision._asdict()
        decision_id = _normalise(values["decision_id"])
        family = _normalise(values["route_family"])
        source_route = _normalise(
            values["demand_exception_route"]
        )
        target_route = _normalise(
            values["supply_exception_route"]
        )
        direction_id = int(values["direction_id"])
        periods = _periods(values["complementary_periods"])
        source_supply = supply.loc[
            supply["route_key"].eq(source_route.casefold())
            & supply["direction_id"].eq(direction_id)
        ]
        target_supply = supply.loc[
            supply["route_key"].eq(target_route.casefold())
            & supply["direction_id"].eq(direction_id)
        ]
        demand_mapping = crosswalk.loc[
            crosswalk["route_key"].eq(source_route.casefold())
            & crosswalk["direction_id"].eq(direction_id)
        ]
        if source_supply.empty or target_supply.empty:
            raise VariantEvidenceError(
                f"{decision_id}: faltan perfiles de oferta fuente o destino."
            )
        if demand_mapping.empty:
            raise VariantEvidenceError(
                f"{decision_id}: no hay códigos de demanda homologados."
            )

        source_ts = _sets(source_supply["ts_code"])
        target_ts = _sets(target_supply["ts_code"])
        demand_ts = _sets(demand_mapping["matched_ts_code"])
        supports_source = bool(demand_ts & source_ts)
        supports_target = bool(demand_ts & target_ts)
        distinct_services = bool(source_ts and target_ts) and not bool(
            source_ts & target_ts
        )
        source_units = _sets(source_supply["business_unit"])
        target_units = _sets(target_supply["business_unit"])

        selected_kpis = kpis.loc[
            kpis["direction_id"].eq(direction_id)
            & kpis["period_code"].astype(str).isin(periods)
        ]
        source_kpis = selected_kpis.loc[
            selected_kpis["route_key"].eq(source_route.casefold())
        ]
        target_kpis = selected_kpis.loc[
            selected_kpis["route_key"].eq(target_route.casefold())
        ]
        if len(source_kpis) != len(periods) or len(target_kpis) != len(
            periods
        ):
            raise VariantEvidenceError(
                f"{decision_id}: faltan períodos en los KPIs."
            )
        source_confirmed = source_kpis[
            "diagnostic_status"
        ].astype(str).eq(
            "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
        )
        target_confirmed = target_kpis[
            "diagnostic_status"
        ].astype(str).eq(
            "SUPPLY_WITHOUT_OBSERVED_BOARDINGS"
        )

        source_ids = _family_sources(sources, family)
        blockers: list[str] = []
        if not operations_aligned:
            blockers.append("OPERATIONS_SNAPSHOT_NOT_ALIGNED")
        if not gtfs_aligned:
            blockers.append("GTFS_NOT_HISTORICAL_FOR_REFERENCE_DATE")
        if distinct_services:
            blockers.append("DISTINCT_OFFICIAL_TECHNICAL_SERVICES")
        if supports_source and not supports_target:
            blockers.append("DEMAND_CODES_SUPPORT_SOURCE_NOT_TARGET")
        elif not supports_target:
            blockers.append("NO_TARGET_TECHNICAL_CODE_EVIDENCE")
        if not bool(source_confirmed.all()):
            blockers.append("SOURCE_EXCEPTION_NOT_CONFIRMED")
        if not bool(target_confirmed.all()):
            blockers.append("TARGET_EXCEPTION_NOT_CONFIRMED")
        if not _bool_value(values["same_business_unit"]):
            blockers.append("BUSINESS_UNIT_MISMATCH")
        if (
            _normalise(values["destination_a"]).casefold()
            != _normalise(values["destination_b"]).casefold()
        ):
            blockers.append("DESTINATION_MISMATCH")
        if len(source_ids) < 3:
            blockers.append("INSUFFICIENT_OFFICIAL_REFERENCES")

        readiness = (
            "READY_FOR_HUMAN_REVIEW"
            if not blockers
            else "NEEDS_EVIDENCE"
        )
        required_items: list[str] = []
        if distinct_services or not supports_target:
            required_items.append(
                "Confirmación DTPM/AFC que vincule los códigos de "
                f"Etapas {_joined(demand_ts)} con {target_route} en "
                f"{'|'.join(periods)}"
            )
        if not gtfs_aligned:
            required_items.append(
                f"GTFS o trazado vigente al {reference_date}"
            )
        if not _bool_value(values["same_business_unit"]):
            required_items.append(
                "validación de la relación entre unidades de negocio"
            )
        if (
            _normalise(values["destination_a"]).casefold()
            != _normalise(values["destination_b"]).casefold()
        ):
            required_items.append(
                "validación operacional de los destinos distintos"
            )
        if len(source_ids) < 3:
            required_items.append(
                "al menos tres referencias oficiales aplicables"
            )
        required = (
            "; ".join(required_items) + "."
            if required_items
            else (
                "Expediente suficiente para revisión humana; "
                "la aprobación sigue siendo manual."
            )
        )
        rows.append(
            {
                "decision_id": decision_id,
                "period": period,
                "reference_date": reference_date,
                "day_type": day_type,
                "route_family": family,
                "source_route_id": source_route,
                "target_route_id": target_route,
                "direction_id": direction_id,
                "source_destination": _normalise(
                    values["destination_a"]
                ),
                "target_destination": _normalise(
                    values["destination_b"]
                ),
                "same_destination": (
                    _normalise(values["destination_a"]).casefold()
                    == _normalise(values["destination_b"]).casefold()
                ),
                "same_business_unit": _bool_value(
                    values["same_business_unit"]
                ),
                "ordered_stop_containment_pct": round(
                    float(values["ordered_stop_containment_pct"]),
                    4,
                ),
                "relation_score": round(
                    float(values["relation_score"]),
                    4,
                ),
                "relation_level": _normalise(
                    values["relation_level"]
                ),
                "complementary_periods": "|".join(periods),
                "source_supply_ts_codes": _joined(source_ts),
                "target_supply_ts_codes": _joined(target_ts),
                "demand_matched_ts_codes": _joined(demand_ts),
                "demand_codes_support_source": supports_source,
                "demand_codes_support_target": supports_target,
                "official_technical_services_are_distinct": (
                    distinct_services
                ),
                "source_business_units": _joined(source_units),
                "target_business_units": _joined(target_units),
                "source_exception_periods_confirmed": int(
                    source_confirmed.sum()
                ),
                "target_exception_periods_confirmed": int(
                    target_confirmed.sum()
                ),
                "confirmed_average_boardings_without_supply": round(
                    float(source_kpis["average_boardings"].sum()),
                    4,
                ),
                "confirmed_target_scheduled_departures": round(
                    float(target_kpis["scheduled_departures"].sum()),
                    4,
                ),
                "operations_snapshot_valid_from": (
                    snapshot_start.isoformat()
                ),
                "operations_snapshot_valid_to": (
                    snapshot_end.isoformat()
                ),
                "operations_snapshot_covers_reference_date": (
                    operations_aligned
                ),
                "gtfs_feed_version": feed_version,
                "gtfs_feed_start_date": feed_start.isoformat(),
                "gtfs_feed_end_date": feed_end.isoformat(),
                "gtfs_feed_covers_reference_date": gtfs_aligned,
                "gtfs_temporal_gap_days": gtfs_gap,
                "official_source_ids": _joined(source_ids),
                "official_source_count": len(source_ids),
                "evidence_blockers": "|".join(blockers),
                "evidence_blocker_count": len(blockers),
                "evidence_readiness": readiness,
                "suggested_decision_status": (
                    "PENDING"
                    if readiness == "READY_FOR_HUMAN_REVIEW"
                    else "NEEDS_EVIDENCE"
                ),
                "suggested_approved_scope": "NONE",
                "required_next_evidence": required,
                "human_action": (
                    "Revisión humana habilitada; no aprobar "
                    "automáticamente."
                    if readiness == "READY_FOR_HUMAN_REVIEW"
                    else (
                        "Mantener PENDING o registrar NEEDS_EVIDENCE; "
                        "no aprobar un override."
                    )
                ),
                "automatic_decision_allowed": False,
            }
        )

    evidence = pd.DataFrame(rows, columns=EVIDENCE_COLUMNS)
    evidence = evidence.sort_values(
        [
            "evidence_blocker_count",
            "relation_score",
            "route_family",
            "direction_id",
        ],
        ascending=[True, False, True, True],
        kind="stable",
    ).reset_index(drop=True)
    if evidence["decision_id"].duplicated().any():
        raise VariantEvidenceError(
            "El expediente contiene decision_id duplicados."
        )
    if evidence["automatic_decision_allowed"].any():
        raise VariantEvidenceError(
            "El expediente no puede habilitar decisiones automáticas."
        )

    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    period_token = period.replace("-", "_")
    date_token = reference_date.replace("-", "_")
    day_token = day_type.lower()
    stem = (
        f"route_variant_evidence_{period_token}_{date_token}_{day_token}"
    )
    output_path = processed_dir / f"{stem}.parquet"
    csv_path = processed_dir / f"{stem}.csv"
    report_path = reports_dir / f"{stem}.json"
    temporary_path = output_path.with_suffix(".parquet.part")
    evidence.to_parquet(
        temporary_path,
        index=False,
        compression="zstd",
    )
    temporary_path.replace(output_path)
    evidence.to_csv(csv_path, index=False, encoding="utf-8-sig")

    readiness_counts = evidence["evidence_readiness"].value_counts()
    needs_evidence = int(readiness_counts.get("NEEDS_EVIDENCE", 0))
    result = VariantEvidenceResult(
        decision_path=str(decision_path),
        crosswalk_path=str(crosswalk_path),
        supply_path=str(supply_path),
        network_kpi_path=str(network_kpi_path),
        gtfs_feed_info_path=str(gtfs_feed_info_path),
        source_registry_path=str(source_registry_path),
        output_path=str(output_path),
        csv_path=str(csv_path),
        report_path=str(report_path),
        period=period,
        reference_date=reference_date,
        day_type=day_type,
        decision_rows=int(len(evidence)),
        ready_for_human_review_rows=int(
            readiness_counts.get("READY_FOR_HUMAN_REVIEW", 0)
        ),
        needs_evidence_rows=needs_evidence,
        distinct_technical_service_rows=int(
            evidence[
                "official_technical_services_are_distinct"
            ].sum()
        ),
        target_code_supported_rows=int(
            evidence["demand_codes_support_target"].sum()
        ),
        operations_snapshot_covers_reference_date=operations_aligned,
        gtfs_feed_covers_reference_date=gtfs_aligned,
        gtfs_feed_version=feed_version,
        gtfs_feed_start_date=feed_start.isoformat(),
        gtfs_feed_end_date=feed_end.isoformat(),
        gtfs_temporal_gap_days=gtfs_gap,
        official_source_rows=int(len(sources)),
        output_sha256=_sha256(output_path),
        overall_status=(
            "NEEDS_EVIDENCE"
            if needs_evidence
            else "READY_FOR_HUMAN_REVIEW"
        ),
        automatic_decision_allowed=False,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
