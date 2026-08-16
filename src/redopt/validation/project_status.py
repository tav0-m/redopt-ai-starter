from __future__ import annotations

import csv
import json
import math
import re
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from pathlib import Path

from redopt.artifacts import ProfileScope, route_token
from redopt.ingestion.gtfs_snapshots import (
    GtfsSnapshotError,
    select_gtfs_snapshot,
    snapshot_network_dir,
)

MIN_BUS_GTFS_COVERAGE_PCT = 98.0
MIN_OD_STRICT_COVERAGE_PCT = 90.0
MIN_OPERATIONAL_DEMAND_COVERAGE_PCT = 98.0
MIN_NETWORK_MAPPING_COVERAGE_PCT = 98.0
MIN_HIGH_CONFIDENCE_DEMAND_SHARE_PCT = 95.0
MIN_ACTIVE_GTFS_DIRECTION_COVERAGE_PCT = 98.0
MIN_STOP_HOMOLOGY_COVERAGE_PCT = 98.0
MIN_SEQUENCE_COVERAGE_PCT = 90.0
MAX_BALANCE_ERROR = 1e-9
MAX_CIRCULAR_CUT_SENSITIVITY_PCT = 1e-9
VALID_DAY_TYPES = {"LABORAL", "SABADO", "DOMINGO"}
VALID_PROFILE_MODELS = {"LINEAR", "CIRCULAR"}


class ProjectStatusError(ValueError):
    """Indica que no es posible construir el control integral."""


@dataclass(frozen=True)
class ProjectCheck:
    key: str
    category: str
    status: str
    message: str
    actual: object | None = None
    expected: object | None = None


@dataclass(frozen=True)
class ProjectStatusResult:
    generated_at_utc: str
    project_root: str
    period: str
    reference_date: str
    day_type: str
    profile_route: str | None
    profile_direction: int | None
    profile_model: str
    overall_status: str
    passed_checks: int
    warning_checks: int
    failed_checks: int
    report_path: str
    checks: list[dict[str, object]]


class _Checks:
    def __init__(self) -> None:
        self.rows: list[ProjectCheck] = []

    def add(
        self,
        key: str,
        category: str,
        status: str,
        message: str,
        *,
        actual: object | None = None,
        expected: object | None = None,
    ) -> None:
        self.rows.append(
            ProjectCheck(
                key=key,
                category=category,
                status=status,
                message=message,
                actual=actual,
                expected=expected,
            )
        )

    def file(
        self,
        key: str,
        category: str,
        path: Path,
        label: str,
        *,
        required: bool = True,
    ) -> bool:
        exists = path.is_file()
        if exists:
            self.add(
                key,
                category,
                "PASS",
                f"{label}: {path.name}",
                actual=str(path),
                expected="archivo existente",
            )
            return True
        self.add(
            key,
            category,
            "FAIL" if required else "WARN",
            f"No existe {label}: {path}",
            actual=None,
            expected=str(path),
        )
        return False

    def metric_minimum(
        self,
        key: str,
        category: str,
        report: dict[str, object],
        field: str,
        label: str,
        minimum: float,
        *,
        low_status: str = "FAIL",
    ) -> None:
        raw_value = report.get(field)
        try:
            value = float(raw_value)
        except (TypeError, ValueError):
            self.add(
                key,
                category,
                "FAIL",
                f"{label}: campo ausente o no numérico ({field}).",
                actual=raw_value,
                expected=f">= {minimum}",
            )
            return
        status = "PASS" if value >= minimum else low_status
        comparator = "cumple" if status == "PASS" else "no cumple"
        self.add(
            key,
            category,
            status,
            f"{label}: {value:.4f}% ({comparator}).",
            actual=round(value, 4),
            expected=f">= {minimum:.4f}%",
        )

    def metric_maximum(
        self,
        key: str,
        category: str,
        report: dict[str, object],
        field: str,
        label: str,
        maximum: float,
        *,
        high_status: str = "FAIL",
    ) -> None:
        raw_value = report.get(field)
        try:
            value = abs(float(raw_value))
        except (TypeError, ValueError):
            self.add(
                key,
                category,
                "FAIL",
                f"{label}: campo ausente o no numérico ({field}).",
                actual=raw_value,
                expected=f"<= {maximum}",
            )
            return
        status = "PASS" if value <= maximum else high_status
        comparator = "cumple" if status == "PASS" else "no cumple"
        self.add(
            key,
            category,
            status,
            f"{label}: {value:.12g} ({comparator}).",
            actual=value,
            expected=f"<= {maximum:.12g}",
        )


def _load_json(
    path: Path,
    checks: _Checks,
    *,
    key: str,
    label: str,
) -> dict[str, object]:
    if not checks.file(key, "reportes", path, label):
        return {}
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        checks.add(
            f"{key}.json",
            "reportes",
            "FAIL",
            f"{label} no contiene JSON válido: {exc}",
        )
        return {}
    if not isinstance(loaded, dict):
        checks.add(
            f"{key}.schema",
            "reportes",
            "FAIL",
            f"{label} debe contener un objeto JSON.",
        )
        return {}
    return loaded


def _check_exact_value(
    checks: _Checks,
    *,
    key: str,
    category: str,
    report: dict[str, object],
    field: str,
    expected: str,
    label: str,
) -> None:
    actual = report.get(field)
    status = "PASS" if str(actual) == expected else "FAIL"
    checks.add(
        key,
        category,
        status,
        (
            f"{label}: {actual}."
            if status == "PASS"
            else f"{label}: {actual}; se esperaba {expected}."
        ),
        actual=actual,
        expected=expected,
    )


def _check_privacy(
    checks: _Checks,
    *,
    key: str,
    report: dict[str, object],
    label: str,
) -> None:
    persisted = report.get("sensitive_columns_persisted")
    if persisted == []:
        checks.add(
            key,
            "privacidad",
            "PASS",
            f"{label}: no persiste identificadores sensibles.",
            actual=[],
            expected=[],
        )
        return
    checks.add(
        key,
        "privacidad",
        "FAIL",
        f"{label}: se informan columnas sensibles persistidas.",
        actual=persisted,
        expected=[],
    )


def _check_freshness(
    checks: _Checks,
    *,
    key: str,
    output_path: Path,
    dependencies: list[Path],
    label: str,
) -> None:
    if not output_path.exists():
        return
    existing_dependencies = [
        path for path in dependencies if path.exists()
    ]
    if len(existing_dependencies) != len(dependencies):
        return
    newest_dependency = max(
        existing_dependencies,
        key=lambda path: path.stat().st_mtime,
    )
    if output_path.stat().st_mtime + 1 >= newest_dependency.stat().st_mtime:
        checks.add(
            key,
            "vigencia",
            "PASS",
            f"{label} es posterior a sus dependencias.",
            actual=output_path.name,
            expected=f">= {newest_dependency.name}",
        )
        return
    checks.add(
        key,
        "vigencia",
        "WARN",
        (
            f"{label} es anterior a {newest_dependency.name}; "
            "conviene regenerarlo."
        ),
        actual=output_path.name,
        expected=f">= {newest_dependency.name}",
    )


def _check_circular_load_readiness(
    checks: _Checks,
    *,
    confirmed_circular_rows: int,
    readiness_path: Path,
    readiness_csv_path: Path,
    readiness_report_path: Path,
    period: str,
    reference_date: str,
    day_type: str,
    dependencies: list[Path],
) -> None:
    data_exists = checks.file(
        "processed.circular_load_readiness",
        "procesados",
        readiness_path,
        "cartera de perfiles circulares",
        required=False,
    )
    csv_exists = checks.file(
        "report.circular_load_readiness_csv",
        "reportes",
        readiness_csv_path,
        "CSV de preparación circular",
        required=False,
    )
    report_exists = checks.file(
        "report.circular_load_readiness",
        "reportes",
        readiness_report_path,
        "reporte de preparación circular",
        required=False,
    )
    if not report_exists:
        checks.add(
            "model.circular_routes_review",
            "modelado",
            "WARN",
            (
                f"{confirmed_circular_rows} recorrido-sentido circulares "
                "requieren priorización. Ejecuta "
                "audit-circular-load-readiness."
            ),
            actual=confirmed_circular_rows,
            expected=0,
        )
        return
    try:
        report = json.loads(
            readiness_report_path.read_text(encoding="utf-8")
        )
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        checks.add(
            "report.circular_load_readiness.json",
            "reportes",
            "FAIL",
            f"El reporte de preparación circular no es JSON válido: {exc}",
        )
        checks.add(
            "model.circular_routes_review",
            "modelado",
            "FAIL",
            "No se pudo validar la cartera de perfiles circulares.",
        )
        return
    if not isinstance(report, dict):
        checks.add(
            "report.circular_load_readiness.schema",
            "reportes",
            "FAIL",
            "El reporte de preparación circular debe ser un objeto JSON.",
        )
        checks.add(
            "model.circular_routes_review",
            "modelado",
            "FAIL",
            "No se pudo validar la cartera de perfiles circulares.",
        )
        return

    for field, expected, label in (
        ("period", period, "Período de preparación circular"),
        (
            "reference_date",
            reference_date,
            "Fecha de preparación circular",
        ),
        ("day_type", day_type, "Tipo de día de preparación circular"),
    ):
        _check_exact_value(
            checks,
            key=f"alignment.circular_load_readiness_{field}",
            category="alineación",
            report=report,
            field=field,
            expected=expected,
            label=label,
        )

    raw_total = report.get("confirmed_circular_route_directions")
    raw_ready = report.get("ready_route_directions")
    raw_status_counts = report.get("status_counts")
    try:
        total = int(raw_total)
        ready = int(raw_ready)
        status_total = sum(
            int(value)
            for value in (
                raw_status_counts.values()
                if isinstance(raw_status_counts, dict)
                else []
            )
        )
        counts_valid = (
            total == confirmed_circular_rows
            and 0 <= ready <= total
            and status_total == total
        )
    except (TypeError, ValueError):
        total = -1
        ready = -1
        status_total = -1
        counts_valid = False
    checks.add(
        "quality.circular_load_readiness",
        "calidad",
        "PASS" if counts_valid else "FAIL",
        (
            "La cartera circular reconcilia inventario, estados y "
            "prioridades."
            if counts_valid
            else "La cartera circular no reconcilia sus conteos."
        ),
        actual={
            "inventory": confirmed_circular_rows,
            "portfolio": total,
            "ready": ready,
            "status_total": status_total,
        },
        expected={
            "portfolio": confirmed_circular_rows,
            "status_total": confirmed_circular_rows,
        },
    )
    human_review = report.get("human_review_required") is True
    no_automatic_generation = (
        report.get("automatic_profile_generation_allowed") is False
    )
    safety_valid = human_review and no_automatic_generation
    checks.add(
        "safety.circular_load_readiness_no_auto_generation",
        "seguridad",
        "PASS" if safety_valid else "FAIL",
        (
            "La cartera exige revisión humana y no genera perfiles "
            "automáticamente."
            if safety_valid
            else "La cartera no conserva los bloqueos de seguridad."
        ),
        actual={
            "human_review_required": report.get(
                "human_review_required"
            ),
            "automatic_profile_generation_allowed": report.get(
                "automatic_profile_generation_allowed"
            ),
        },
        expected={
            "human_review_required": True,
            "automatic_profile_generation_allowed": False,
        },
    )
    if counts_valid:
        pending = total - ready
        checks.add(
            "model.circular_routes_review",
            "modelado",
            "PASS" if pending == 0 else "WARN",
            (
                f"{ready} recorrido-sentido están priorizados y listos "
                f"para revisión humana; {pending} requieren resolver "
                "brechas."
            ),
            actual={"ready": ready, "pending": pending},
            expected={"pending": 0},
        )
    else:
        checks.add(
            "model.circular_routes_review",
            "modelado",
            "FAIL",
            "No se pudo reconciliar la cartera de perfiles circulares.",
        )

    if data_exists:
        _check_freshness(
            checks,
            key="freshness.circular_load_readiness_data",
            output_path=readiness_path,
            dependencies=dependencies,
            label="Cartera de perfiles circulares",
        )
    if csv_exists:
        _check_freshness(
            checks,
            key="freshness.circular_load_readiness_csv",
            output_path=readiness_csv_path,
            dependencies=dependencies,
            label="CSV de preparación circular",
        )
    _check_freshness(
        checks,
        key="freshness.circular_load_readiness_report",
        output_path=readiness_report_path,
        dependencies=dependencies,
        label="Reporte de preparación circular",
    )


def _check_circular_load_pilot(
    checks: _Checks,
    *,
    pilot_path: Path,
    pilot_csv_path: Path,
    pilot_report_path: Path,
    period: str,
    reference_date: str,
    day_type: str,
    dependencies: list[Path],
) -> None:
    data_exists = checks.file(
        "processed.circular_load_pilot",
        "procesados",
        pilot_path,
        "evaluación del piloto circular",
        required=False,
    )
    csv_exists = checks.file(
        "report.circular_load_pilot_csv",
        "reportes",
        pilot_csv_path,
        "CSV del piloto circular",
        required=False,
    )
    report_exists = checks.file(
        "report.circular_load_pilot",
        "reportes",
        pilot_report_path,
        "reporte del piloto circular",
        required=False,
    )
    if not report_exists:
        checks.add(
            "model.circular_load_pilot",
            "modelado",
            "WARN",
            (
                "La cartera circular está disponible, pero falta ejecutar "
                "circular-load-pilot."
            ),
        )
        return
    try:
        report = json.loads(pilot_report_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        checks.add(
            "report.circular_load_pilot.json",
            "reportes",
            "FAIL",
            f"El reporte del piloto circular no es JSON válido: {exc}",
        )
        return
    if not isinstance(report, dict):
        checks.add(
            "report.circular_load_pilot.schema",
            "reportes",
            "FAIL",
            "El reporte del piloto circular debe ser un objeto JSON.",
        )
        return

    for field, expected, label in (
        ("period", period, "Período del piloto circular"),
        ("reference_date", reference_date, "Fecha del piloto circular"),
        ("day_type", day_type, "Tipo de día del piloto circular"),
    ):
        _check_exact_value(
            checks,
            key=f"alignment.circular_load_pilot_{field}",
            category="alineación",
            report=report,
            field=field,
            expected=expected,
            label=label,
        )

    try:
        selected = int(report.get("selected_route_directions"))
        validated = int(report.get("technically_validated_profiles"))
        failures = int(report.get("technical_failures"))
        missing = int(report.get("missing_profiles"))
        quality_valid = (
            selected > 0
            and validated == selected
            and failures == 0
            and missing == 0
        )
    except (TypeError, ValueError):
        selected = -1
        validated = -1
        failures = -1
        missing = -1
        quality_valid = False
    checks.add(
        "quality.circular_load_pilot",
        "calidad",
        "PASS" if quality_valid else "FAIL",
        (
            f"Los {validated}/{selected} perfiles del piloto aprobaron "
            "la calidad técnica."
            if quality_valid
            else "El piloto circular contiene fallas técnicas o faltantes."
        ),
        actual={
            "selected": selected,
            "validated": validated,
            "failures": failures,
            "missing": missing,
        },
        expected={
            "validated": selected,
            "failures": 0,
            "missing": 0,
        },
    )
    human_review = report.get("human_review_required") is True
    no_auto_rollout = (
        report.get("automatic_network_rollout_allowed") is False
    )
    safety_valid = human_review and no_auto_rollout
    checks.add(
        "safety.circular_load_pilot_no_auto_rollout",
        "seguridad",
        "PASS" if safety_valid else "FAIL",
        (
            "El piloto exige revisión humana y bloquea el despliegue "
            "automático."
            if safety_valid
            else "El piloto no conserva los bloqueos de despliegue."
        ),
        actual={
            "human_review_required": report.get(
                "human_review_required"
            ),
            "automatic_network_rollout_allowed": report.get(
                "automatic_network_rollout_allowed"
            ),
        },
        expected={
            "human_review_required": True,
            "automatic_network_rollout_allowed": False,
        },
    )
    checks.add(
        "model.circular_load_pilot",
        "modelado",
        "PASS" if quality_valid else "FAIL",
        (
            "El piloto circular está técnicamente validado."
            if quality_valid
            else "El piloto circular requiere correcciones técnicas."
        ),
        actual=validated,
        expected=selected,
    )

    operational_fields = (
        "schedule_gap_review_profiles",
        "capacity_review_profiles",
        "capacity_monitor_profiles",
    )
    try:
        operational_counts = {
            field: int(report.get(field, 0))
            for field in operational_fields
        }
        review_total = sum(operational_counts.values())
    except (TypeError, ValueError):
        operational_counts = dict.fromkeys(operational_fields, -1)
        review_total = -1
    checks.add(
        "operations.circular_load_pilot",
        "operación",
        (
            "FAIL"
            if review_total < 0
            else "WARN"
            if review_total > 0
            else "PASS"
        ),
        (
            f"Piloto operacional: brechas de horario="
            f"{operational_counts[
                'schedule_gap_review_profiles'
            ]}, revisiones de capacidad={operational_counts[
                'capacity_review_profiles'
            ]}, monitoreo={operational_counts[
                'capacity_monitor_profiles'
            ]}."
            if review_total >= 0
            else "No se pudieron leer las revisiones operacionales."
        ),
        actual=operational_counts,
        expected=dict.fromkeys(operational_fields, 0),
    )

    if data_exists:
        _check_freshness(
            checks,
            key="freshness.circular_load_pilot_data",
            output_path=pilot_path,
            dependencies=dependencies,
            label="Evaluación del piloto circular",
        )
    if csv_exists:
        _check_freshness(
            checks,
            key="freshness.circular_load_pilot_csv",
            output_path=pilot_csv_path,
            dependencies=dependencies,
            label="CSV del piloto circular",
        )
    _check_freshness(
        checks,
        key="freshness.circular_load_pilot_report",
        output_path=pilot_report_path,
        dependencies=dependencies,
        label="Reporte del piloto circular",
    )


def _check_capacity_scenarios(
    checks: _Checks,
    *,
    report_paths: list[Path],
    expected_scenarios: int,
    period: str,
    reference_date: str,
    day_type: str,
) -> None:
    if not report_paths:
        checks.add(
            "model.capacity_scenarios",
            "modelado",
            "WARN",
            (
                f"El piloto tiene {expected_scenarios} revisiones de "
                "capacidad sin escenarios simulados."
            ),
            actual=0,
            expected=f">= {expected_scenarios}",
        )
        return

    loaded_reports: list[tuple[Path, dict[str, object]]] = []
    invalid_reports = 0
    for path in report_paths:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            invalid_reports += 1
            continue
        if not isinstance(payload, dict):
            invalid_reports += 1
            continue
        loaded_reports.append((path, payload))
    checks.add(
        "report.capacity_scenarios",
        "reportes",
        "PASS" if invalid_reports == 0 else "FAIL",
        (
            f"Hay {len(loaded_reports)} reporte(s) válido(s) de escenarios "
            "de capacidad."
            if invalid_reports == 0
            else f"Hay {invalid_reports} reporte(s) inválido(s)."
        ),
        actual={
            "valid": len(loaded_reports),
            "invalid": invalid_reports,
        },
        expected={"invalid": 0},
    )
    if not loaded_reports:
        return

    aligned = all(
        str(report.get("period")) == period
        and str(report.get("reference_date")) == reference_date
        and str(report.get("day_type")) == day_type
        for _, report in loaded_reports
    )
    checks.add(
        "alignment.capacity_scenarios",
        "alineación",
        "PASS" if aligned else "FAIL",
        (
            "Los escenarios coinciden con período, fecha y tipo de día."
            if aligned
            else "Los escenarios no coinciden con el corte solicitado."
        ),
    )
    safety_valid = all(
        report.get("proposal_only") is True
        and report.get("human_review_required") is True
        and report.get("automatic_supply_change_allowed") is False
        for _, report in loaded_reports
    )
    checks.add(
        "safety.capacity_scenarios_no_auto_supply_change",
        "seguridad",
        "PASS" if safety_valid else "FAIL",
        (
            "Los escenarios son propuestas y no modifican la oferta."
            if safety_valid
            else "Los escenarios no conservan los bloqueos de seguridad."
        ),
    )

    artifact_failures = 0
    stale_artifacts = 0
    quality_failures = 0
    uncertainty_failures = 0
    uncalibrated_reports = 0
    for _, report in loaded_reports:
        profile_path = Path(str(report.get("profile_path", "")))
        output_path = Path(str(report.get("output_path", "")))
        csv_path = Path(str(report.get("csv_path", "")))
        required = report.get("baseline_required_additional_departures")
        conservative = report.get(
            "conservative_required_additional_departures"
        )
        try:
            baseline_required = int(required)
            conservative_required = int(conservative)
            adjusted_baseline_required = int(
                report.get(
                    "uncertainty_adjusted_baseline_required_additional_departures"
                )
            )
            adjusted_conservative_required = int(
                report.get(
                    "uncertainty_adjusted_conservative_required_additional_departures"
                )
            )
            quality_valid = (
                int(report.get("scenario_rows", 0)) > 0
                and baseline_required >= 0
                and conservative_required >= 0
                and adjusted_baseline_required >= baseline_required
                and adjusted_conservative_required
                >= conservative_required
                and 1 <= float(report.get("target_load_factor_pct")) <= 100
                and report.get(
                    "scenario_grid_covers_uncertainty_requirements"
                )
                is True
            )
        except (TypeError, ValueError):
            quality_valid = False
        quality_failures += int(not quality_valid)
        uncertainty_valid = (
            report.get("sampling_uncertainty_method")
            == "STUDENT_T_MEAN_CI_95"
            and report.get("peak_selection_method")
            == "MAX_CI95_UPPER_LOAD_FACTOR"
        )
        uncertainty_failures += int(not uncertainty_valid)
        uncalibrated_reports += int(
            report.get("empirical_calibration_available") is not True
        )
        artifacts_exist = all(
            path.is_file() for path in (profile_path, output_path, csv_path)
        )
        artifact_failures += int(not artifacts_exist)
        if artifacts_exist:
            newest_input = profile_path.stat().st_mtime
            stale_artifacts += int(
                min(output_path.stat().st_mtime, csv_path.stat().st_mtime)
                + 1
                < newest_input
            )
    checks.add(
        "processed.capacity_scenarios",
        "procesados",
        "PASS" if artifact_failures == 0 else "FAIL",
        (
            "Los artefactos de escenarios de capacidad están completos."
            if artifact_failures == 0
            else f"Faltan artefactos en {artifact_failures} escenario(s)."
        ),
        actual=artifact_failures,
        expected=0,
    )
    checks.add(
        "quality.capacity_scenarios",
        "calidad",
        "PASS" if quality_failures == 0 else "FAIL",
        (
            "Los escenarios tienen rangos y recomendaciones válidos."
            if quality_failures == 0
            else f"Hay {quality_failures} escenario(s) inconsistentes."
        ),
        actual=quality_failures,
        expected=0,
    )
    checks.add(
        "model.capacity_uncertainty",
        "modelado",
        "PASS" if uncertainty_failures == 0 else "FAIL",
        (
            "Los escenarios seleccionan el tramo y las salidas con IC95."
            if uncertainty_failures == 0
            else (
                f"Hay {uncertainty_failures} escenario(s) sin contrato "
                "de incertidumbre válido."
            )
        ),
        actual=uncertainty_failures,
        expected=0,
    )
    checks.add(
        "model.capacity_uncertainty_calibration",
        "modelado",
        "PASS" if uncalibrated_reports == 0 else "WARN",
        (
            "Los escenarios usan intervalos calibrados fuera de muestra."
            if uncalibrated_reports == 0
            else (
                f"Hay {uncalibrated_reports} escenario(s) con IC95 "
                "preliminar no calibrado."
            )
        ),
        actual=uncalibrated_reports,
        expected=0,
    )
    checks.add(
        "freshness.capacity_scenarios",
        "vigencia",
        "PASS" if stale_artifacts == 0 else "WARN",
        (
            "Los escenarios son posteriores a sus perfiles de carga."
            if stale_artifacts == 0
            else f"Hay {stale_artifacts} escenario(s) desactualizado(s)."
        ),
        actual=stale_artifacts,
        expected=0,
    )
    checks.add(
        "model.capacity_scenarios",
        "modelado",
        (
            "PASS"
            if len(loaded_reports) >= expected_scenarios
            else "WARN"
        ),
        (
            f"Se simularon {len(loaded_reports)} de "
            f"{expected_scenarios} revisiones de capacidad."
        ),
        actual=len(loaded_reports),
        expected=f">= {expected_scenarios}",
    )


def _check_capacity_feasibility(
    checks: _Checks,
    *,
    report_paths: list[Path],
    expected_route_directions: int,
    period: str,
    reference_date: str,
    day_type: str,
) -> None:
    if not report_paths:
        checks.add(
            "model.capacity_operational_feasibility",
            "modelado",
            "WARN",
            (
                f"Hay {expected_route_directions} revisión(es) de "
                "capacidad sin evaluación operacional."
            ),
            actual=0,
            expected=f">= {expected_route_directions}",
        )
        return

    loaded_reports: list[tuple[Path, dict[str, object]]] = []
    invalid_reports = 0
    for path in report_paths:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            invalid_reports += 1
            continue
        if not isinstance(payload, dict):
            invalid_reports += 1
            continue
        loaded_reports.append((path, payload))
    checks.add(
        "report.capacity_operational_feasibility",
        "reportes",
        "PASS" if invalid_reports == 0 else "FAIL",
        (
            f"Hay {len(loaded_reports)} evaluación(es) operacional(es) "
            "válida(s)."
            if invalid_reports == 0
            else f"Hay {invalid_reports} reporte(s) operacional(es) inválido(s)."
        ),
        actual={"valid": len(loaded_reports), "invalid": invalid_reports},
        expected={"invalid": 0},
    )
    if not loaded_reports:
        return

    aligned = all(
        str(report.get("period")) == period
        and str(report.get("reference_date")) == reference_date
        and str(report.get("day_type")) == day_type
        for _, report in loaded_reports
    )
    checks.add(
        "alignment.capacity_operational_feasibility",
        "alineación",
        "PASS" if aligned else "FAIL",
        (
            "La factibilidad coincide con período, fecha y tipo de día."
            if aligned
            else "La factibilidad no coincide con el corte solicitado."
        ),
    )
    safety_valid = all(
        report.get("proposal_only") is True
        and report.get("human_review_required") is True
        and report.get("automatic_supply_change_allowed") is False
        for _, report in loaded_reports
    )
    checks.add(
        "safety.capacity_feasibility_no_auto_supply_change",
        "seguridad",
        "PASS" if safety_valid else "FAIL",
        (
            "La evaluación no autoriza cambios automáticos de oferta."
            if safety_valid
            else "La evaluación no conserva los bloqueos de seguridad."
        ),
    )

    artifact_failures = 0
    quality_failures = 0
    stale_artifacts = 0
    missing_input_reports = 0
    pending_schedule_reports = 0
    uncertainty_failures = 0
    assessed_route_directions: set[tuple[str, int]] = set()
    for report_path, report in loaded_reports:
        input_paths = [
            Path(str(report.get(field, "")))
            for field in (
                "capacity_scenarios_path",
                "operational_supply_path",
                "trip_sequence_path",
                "route_circularity_path",
            )
        ]
        output_paths = [
            Path(str(report.get(field, "")))
            for field in ("output_path", "csv_path")
        ]
        artifacts_exist = all(
            path.is_file() for path in input_paths + output_paths
        )
        artifact_failures += int(not artifacts_exist)
        if artifacts_exist:
            newest_input = max(path.stat().st_mtime for path in input_paths)
            oldest_output = min(
                path.stat().st_mtime
                for path in [*output_paths, report_path]
            )
            stale_artifacts += int(oldest_output + 1 < newest_input)
        try:
            output_rows = int(report.get("output_rows"))
            affected_periods = int(report.get("affected_periods"))
            departures = int(
                report.get("total_required_additional_departures")
            )
            mean_departures = int(
                report.get("total_mean_required_additional_departures")
            )
            maximum_buses = int(
                report.get("maximum_estimated_additional_buses")
            )
            fallback_periods = int(
                report.get("runtime_fallback_periods")
            )
            recovery = float(report.get("recovery_minutes"))
            reserve = float(report.get("reserve_pct"))
            quality_valid = (
                output_rows == affected_periods
                and output_rows >= 0
                and departures >= 0
                and 0 <= mean_departures <= departures
                and maximum_buses >= 0
                and 0 <= fallback_periods <= affected_periods
                and 0 <= recovery <= 180
                and 0 <= reserve <= 100
                and bool(report.get("overall_status"))
            )
            uncertainty_valid = (
                report.get("departure_requirement_basis")
                == "CI95_UPPER_BOUND"
                and isinstance(
                    report.get("empirical_calibration_available"),
                    bool,
                )
                and bool(report.get("calibration_status"))
            )
            assessed_route_directions.add(
                (
                    str(report.get("route_id")),
                    int(report.get("direction_id")),
                )
            )
        except (TypeError, ValueError):
            quality_valid = False
            uncertainty_valid = False
        quality_failures += int(not quality_valid)
        uncertainty_failures += int(not uncertainty_valid)
        missing_inputs = report.get("missing_operational_inputs")
        missing_input_reports += int(
            not isinstance(missing_inputs, list) or bool(missing_inputs)
        )
        try:
            schedule_affected_periods = int(
                report.get("affected_periods", 0)
            )
        except (TypeError, ValueError):
            schedule_affected_periods = 0
        pending_schedule_reports += int(
            report.get("schedule_status")
            == "REQUIRES_TIMETABLE_SIMULATION"
            and schedule_affected_periods > 0
        )

    checks.add(
        "processed.capacity_operational_feasibility",
        "procesados",
        "PASS" if artifact_failures == 0 else "FAIL",
        (
            "Los artefactos de factibilidad están completos."
            if artifact_failures == 0
            else f"Faltan artefactos en {artifact_failures} evaluación(es)."
        ),
        actual=artifact_failures,
        expected=0,
    )
    checks.add(
        "quality.capacity_operational_feasibility",
        "calidad",
        "PASS" if quality_failures == 0 else "FAIL",
        (
            "Las métricas operacionales tienen contratos válidos."
            if quality_failures == 0
            else f"Hay {quality_failures} evaluación(es) inconsistente(s)."
        ),
        actual=quality_failures,
        expected=0,
    )
    checks.add(
        "model.capacity_feasibility_uncertainty",
        "modelado",
        "PASS" if uncertainty_failures == 0 else "FAIL",
        (
            "La factibilidad dimensiona recursos con el límite superior IC95."
            if uncertainty_failures == 0
            else (
                f"Hay {uncertainty_failures} evaluación(es) que no "
                "usan una base de incertidumbre trazable."
            )
        ),
        actual=uncertainty_failures,
        expected=0,
    )
    checks.add(
        "freshness.capacity_operational_feasibility",
        "vigencia",
        "PASS" if stale_artifacts == 0 else "WARN",
        (
            "La factibilidad es posterior a todos sus insumos."
            if stale_artifacts == 0
            else f"Hay {stale_artifacts} evaluación(es) desactualizada(s)."
        ),
        actual=stale_artifacts,
        expected=0,
    )
    checks.add(
        "operations.capacity_feasibility_inputs",
        "operación",
        "PASS" if missing_input_reports == 0 else "WARN",
        (
            "La flota y los costos unitarios fueron declarados."
            if missing_input_reports == 0
            else (
                f"Hay {missing_input_reports} evaluación(es) sin flota o "
                "costos unitarios confirmados."
            )
        ),
        actual=missing_input_reports,
        expected=0,
    )
    checks.add(
        "operations.capacity_feasibility_schedule",
        "operación",
        "PASS" if pending_schedule_reports == 0 else "WARN",
        (
            "No quedan horarios incrementales por simular."
            if pending_schedule_reports == 0
            else (
                f"Hay {pending_schedule_reports} evaluación(es) que "
                "requieren construir y probar un horario."
            )
        ),
        actual=pending_schedule_reports,
        expected=0,
    )
    assessed = len(assessed_route_directions)
    checks.add(
        "model.capacity_operational_feasibility",
        "modelado",
        (
            "PASS"
            if assessed >= expected_route_directions
            else "WARN"
        ),
        (
            f"Se evaluaron {assessed} de {expected_route_directions} "
            "recorrido(s)-sentido con revisión de capacidad."
        ),
        actual=assessed,
        expected=f">= {expected_route_directions}",
    )


def _check_network_exceptions(
    checks: _Checks,
    report: dict[str, object],
) -> None:
    for field, key, label in (
        (
            "demand_without_supply_rows",
            "network.demand_without_supply",
            "filas con demanda sin salidas programadas",
        ),
        (
            "supply_without_observed_demand_rows",
            "network.supply_without_demand",
            "filas con oferta sin demanda observada",
        ),
    ):
        raw_value = report.get(field)
        try:
            value = int(raw_value)
        except (TypeError, ValueError):
            checks.add(
                key,
                "excepciones",
                "FAIL",
                f"No se pudo leer {label}.",
                actual=raw_value,
                expected="entero >= 0",
            )
            continue
        checks.add(
            key,
            "excepciones",
            "PASS" if value == 0 else "WARN",
            (
                f"No hay {label}."
                if value == 0
                else f"Hay {value} {label}; revisa su auditoría."
            ),
            actual=value,
            expected=0,
        )


def _check_network_uncertainty(
    checks: _Checks,
    report: dict[str, object],
) -> None:
    method = report.get("sampling_uncertainty_method")
    service_dates = report.get("service_dates")
    try:
        minimum_days = int(
            report["sampling_uncertainty_minimum_service_days"]
        )
        nominal_coverage = float(
            report["sampling_uncertainty_nominal_coverage_pct"]
        )
        eligible_rows = int(
            report["sampling_uncertainty_eligible_rows"]
        )
        estimated_rows = int(
            report["sampling_uncertainty_estimated_rows"]
        )
        zero_variance_rows = int(
            report["sampling_uncertainty_zero_variance_rows"]
        )
        insufficient_rows = int(
            report["sampling_uncertainty_insufficient_days_rows"]
        )
        no_demand_rows = int(
            report["sampling_uncertainty_no_observed_demand_rows"]
        )
        output_rows = int(report["output_rows"])
    except (KeyError, TypeError, ValueError):
        checks.add(
            "model.network_sampling_uncertainty",
            "modelado",
            "FAIL",
            "El reporte de red no contiene el contrato de incertidumbre.",
            actual=method,
            expected="STUDENT_T_MEAN_CI_95 con conteos válidos",
        )
        return

    service_days = len(service_dates) if isinstance(service_dates, list) else 0
    method_is_valid = (
        method == "STUDENT_T_MEAN_CI_95"
        and math.isclose(nominal_coverage, 95.0)
        and minimum_days >= 2
    )
    enough_days = service_days >= minimum_days
    intervals_available = eligible_rows > 0
    if not method_is_valid:
        uncertainty_status = "FAIL"
    elif enough_days and intervals_available:
        uncertainty_status = "PASS"
    else:
        uncertainty_status = "WARN"
    checks.add(
        "model.network_sampling_uncertainty",
        "modelado",
        uncertainty_status,
        (
            "El contrato del IC95 de demanda es inválido."
            if uncertainty_status == "FAIL"
            else (
                f"IC95 t de la media disponible para {eligible_rows} "
                f"filas con {service_days} días."
                if uncertainty_status == "PASS"
                else (
                    "La incertidumbre muestral no está disponible para "
                    "filas elegibles o no alcanza el mínimo de días."
                )
            )
        ),
        actual={
            "method": method,
            "nominal_coverage_pct": nominal_coverage,
            "service_days": service_days,
            "eligible_rows": eligible_rows,
        },
        expected={
            "method": "STUDENT_T_MEAN_CI_95",
            "nominal_coverage_pct": 95.0,
            "minimum_service_days": minimum_days,
            "eligible_rows": "> 0",
        },
    )

    count_contract_is_valid = (
        eligible_rows == estimated_rows + zero_variance_rows
        and output_rows
        == eligible_rows + insufficient_rows + no_demand_rows
    )
    checks.add(
        "quality.network_uncertainty_contract",
        "calidad",
        "PASS" if count_contract_is_valid else "FAIL",
        (
            "Los estados de incertidumbre cubren todas las filas del KPI."
            if count_contract_is_valid
            else "Los conteos de incertidumbre no reconcilian con el KPI."
        ),
        actual={
            "output_rows": output_rows,
            "eligible_rows": eligible_rows,
            "insufficient_rows": insufficient_rows,
            "no_demand_rows": no_demand_rows,
        },
        expected="conteos reconciliados",
    )

    calibration_available = report.get(
        "empirical_calibration_available"
    )
    if isinstance(calibration_available, bool):
        calibration_status = "PASS" if calibration_available else "WARN"
        calibration_message = (
            "La cobertura de los intervalos fue calibrada empíricamente."
            if calibration_available
            else (
                "Los IC95 son preliminares: falta validar su cobertura en "
                "períodos futuros fuera de muestra."
            )
        )
    else:
        calibration_status = "FAIL"
        calibration_message = (
            "El reporte no declara si existe calibración empírica."
        )
    checks.add(
        "model.network_uncertainty_calibration",
        "modelado",
        calibration_status,
        calibration_message,
        actual=calibration_available,
        expected=True,
    )


def _check_profile_uncertainty(
    checks: _Checks,
    report: dict[str, object],
) -> None:
    try:
        service_dates = report["service_dates"]
        minimum_days = int(
            report["sampling_uncertainty_minimum_service_days"]
        )
        eligible = int(report["sampling_uncertainty_eligible_rows"])
        estimated = int(report["sampling_uncertainty_estimated_rows"])
        zero_variance = int(
            report["sampling_uncertainty_zero_variance_rows"]
        )
        insufficient = int(
            report["sampling_uncertainty_insufficient_days_rows"]
        )
        no_passengers = int(
            report["sampling_uncertainty_no_mapped_passenger_rows"]
        )
        output_rows = int(report["output_rows"])
        nominal_coverage = float(
            report["sampling_uncertainty_nominal_coverage_pct"]
        )
    except (KeyError, TypeError, ValueError):
        checks.add(
            "model.profile_sampling_uncertainty",
            "modelado",
            "FAIL",
            "El perfil no contiene el contrato de incertidumbre.",
        )
        return

    service_days = len(service_dates) if isinstance(service_dates, list) else 0
    method_valid = (
        report.get("sampling_uncertainty_method")
        == "STUDENT_T_MEAN_CI_95"
        and math.isclose(nominal_coverage, 95.0)
        and minimum_days >= 2
    )
    if not method_valid:
        uncertainty_status = "FAIL"
    elif service_days >= minimum_days and eligible > 0:
        uncertainty_status = "PASS"
    else:
        uncertainty_status = "WARN"
    checks.add(
        "model.profile_sampling_uncertainty",
        "modelado",
        uncertainty_status,
        (
            f"IC95 de carga disponible para {eligible} tramos con "
            f"{service_days} días."
            if uncertainty_status == "PASS"
            else "El IC95 de carga está ausente o tiene muestra insuficiente."
        ),
        actual={"service_days": service_days, "eligible_rows": eligible},
        expected={"minimum_days": minimum_days, "eligible_rows": "> 0"},
    )
    reconciled = (
        eligible == estimated + zero_variance
        and output_rows == eligible + insufficient + no_passengers
    )
    checks.add(
        "quality.profile_uncertainty_contract",
        "calidad",
        "PASS" if reconciled else "FAIL",
        (
            "Los estados de incertidumbre cubren todos los tramos."
            if reconciled
            else "Los estados de incertidumbre no reconcilian el perfil."
        ),
    )
    calibration = report.get("empirical_calibration_available")
    checks.add(
        "model.profile_uncertainty_calibration",
        "modelado",
        "PASS" if calibration is True else "WARN",
        (
            "La cobertura del perfil fue calibrada fuera de muestra."
            if calibration is True
            else "El IC95 del perfil aún no fue calibrado fuera de muestra."
        ),
        actual=calibration,
        expected=True,
    )


def build_project_status(
    *,
    project_root: Path,
    data_dir: Path,
    reports_dir: Path,
    period: str,
    reference_date: str,
    day_type: str,
    profile_route: str | None = None,
    profile_direction: int | None = None,
    profile_model: str = "LINEAR",
) -> ProjectStatusResult:
    """Construye un control integral sin reprocesar las fuentes pesadas."""
    if not re.fullmatch(r"\d{4}-\d{2}", period.strip()):
        raise ProjectStatusError("period debe usar el formato AAAA-MM.")
    if profile_direction not in {None, 0, 1}:
        raise ProjectStatusError(
            "profile_direction debe ser 0, 1 o quedar vacío."
        )
    try:
        selected_reference = date.fromisoformat(reference_date.strip())
    except ValueError:
        raise ProjectStatusError(
            "reference_date debe usar el formato AAAA-MM-DD."
        ) from None
    selected_day_type = day_type.strip().upper()
    if selected_day_type not in VALID_DAY_TYPES:
        raise ProjectStatusError(
            "day_type debe ser LABORAL, SABADO o DOMINGO."
        )
    selected_profile_model = profile_model.strip().upper()
    if selected_profile_model not in VALID_PROFILE_MODELS:
        raise ProjectStatusError(
            "profile_model debe ser LINEAR o CIRCULAR."
        )

    selected_period = period.strip()
    selected_reference_date = reference_date.strip()
    period_token = selected_period.replace("-", "_")
    date_token = selected_reference_date.replace("-", "_")
    day_token = selected_day_type.lower()
    raw_dir = data_dir / "raw"
    processed_dir = data_dir / "processed"
    checks = _Checks()

    checks.file(
        "governance.gtfs_snapshot_registry",
        "gobernanza",
        project_root / "config" / "gtfs_snapshots.csv",
        "registro de snapshots GTFS",
    )
    try:
        selected_gtfs = select_gtfs_snapshot(
            raw_dir,
            selected_reference,
        )
        gtfs_dir = Path(selected_gtfs.path)
        gtfs_network_dir = (
            processed_dir
            if selected_gtfs.storage == "CURRENT"
            else snapshot_network_dir(processed_dir, selected_gtfs)
        )
        checks.add(
            "gtfs.temporal_snapshot",
            "fuentes",
            "PASS",
            (
                f"{selected_gtfs.feed_version} cubre "
                f"{selected_reference_date}."
            ),
            actual={
                "path": selected_gtfs.path,
                "feed_version": selected_gtfs.feed_version,
                "feed_start_date": selected_gtfs.feed_start_date,
                "feed_end_date": selected_gtfs.feed_end_date,
            },
            expected=f"vigencia que cubra {selected_reference_date}",
        )
        if (
            selected_gtfs.storage == "HISTORICAL"
            and not selected_gtfs.directory_date_matches_feed_start
        ):
            checks.add(
                "gtfs.historical_directory_name",
                "fuentes",
                "WARN",
                (
                    "La carpeta histórica no coincide con "
                    "feed_start_date."
                ),
                actual=gtfs_dir.name,
                expected=selected_gtfs.feed_start_date,
            )
    except GtfsSnapshotError as exc:
        gtfs_dir = raw_dir / "gtfs"
        gtfs_network_dir = processed_dir
        checks.add(
            "gtfs.temporal_snapshot",
            "fuentes",
            "FAIL",
            str(exc),
            actual=None,
            expected=f"snapshot GTFS que cubra {selected_reference_date}",
        )

    for filename in (
        "routes.txt",
        "trips.txt",
        "stops.txt",
        "stop_times.txt",
    ):
        checks.file(
            f"gtfs.{filename}",
            "fuentes",
            gtfs_dir / filename,
            f"GTFS {filename}",
        )

    route_catalog_path = gtfs_network_dir / "route_catalog.csv"
    destinations_path = (
        gtfs_network_dir / "route_direction_destinations.csv"
    )
    route_summary_path = gtfs_network_dir / "route_summary.csv"
    route_circularity_path = gtfs_network_dir / "route_circularity.csv"
    trip_sequence_path = (
        gtfs_network_dir / "trip_stop_sequence.parquet"
    )
    demand_path = (
        processed_dir / f"demand_boardings_{period_token}.parquet"
    )
    stage_path = (
        processed_dir / f"stage_boardings_{period_token}.parquet"
    )
    od_path = processed_dir / f"stage_od_{period_token}.parquet"
    crosswalk_path = (
        processed_dir
        / f"stage_service_crosswalk_{date_token}.parquet"
    )
    supply_path = (
        processed_dir / f"operational_supply_{date_token}.parquet"
    )
    network_path = (
        processed_dir
        / (
            f"network_kpis_{period_token}_{date_token}_"
            f"{day_token}.parquet"
        )
    )
    circular_readiness_path = (
        processed_dir
        / f"circular_load_readiness_{date_token}_{day_token}.parquet"
    )
    circular_readiness_csv_path = (
        reports_dir
        / f"circular_load_readiness_{date_token}_{day_token}.csv"
    )
    circular_readiness_report_path = (
        reports_dir
        / f"circular_load_readiness_{date_token}_{day_token}.json"
    )
    circular_pilot_path = (
        processed_dir
        / f"circular_load_pilot_{date_token}_{day_token}.parquet"
    )
    circular_pilot_csv_path = (
        reports_dir / f"circular_load_pilot_{date_token}_{day_token}.csv"
    )
    circular_pilot_report_path = (
        reports_dir / f"circular_load_pilot_{date_token}_{day_token}.json"
    )
    for key, path, label in (
        ("processed.route_catalog", route_catalog_path, "catálogo de rutas"),
        ("processed.destinations", destinations_path, "destinos"),
        ("processed.route_summary", route_summary_path, "resumen de rutas"),
        (
            "processed.route_circularity",
            route_circularity_path,
            "clasificación de circularidad",
        ),
        (
            "processed.trip_sequence",
            trip_sequence_path,
            "secuencia de paradas",
        ),
        ("processed.demand", demand_path, "demanda agregada"),
        ("processed.stages", stage_path, "etapas agregadas"),
        ("processed.od", od_path, "pares OD"),
        (
            "processed.crosswalk",
            crosswalk_path,
            "homologación de servicios",
        ),
        ("processed.supply", supply_path, "oferta operacional"),
        ("processed.network", network_path, "KPIs de red"),
    ):
        checks.file(key, "procesados", path, label)

    circular_rows: list[dict[str, str]] = []
    if route_circularity_path.exists():
        circular_required = {
            "route_id",
            "direction_id",
            "scheduled_trip_templates",
            "circular_trip_templates",
            "circularity_status",
            "load_profile_model_status",
            "automatic_profile_model_change_allowed",
        }
        allowed_circular_statuses = {
            "CONFIRMED_CIRCULAR",
            "MIXED_PATTERN_REVIEW",
            "NON_CIRCULAR",
            "INSUFFICIENT_GEOMETRY",
        }
        try:
            with route_circularity_path.open(
                "r",
                encoding="utf-8-sig",
                newline="",
            ) as source:
                reader = csv.DictReader(source)
                columns = set(reader.fieldnames or [])
                circular_rows = list(reader)
            missing_circular_columns = sorted(
                circular_required - columns
            )
            circular_keys = [
                (
                    str(row.get("route_id", "")).strip().casefold(),
                    str(row.get("direction_id", "")).strip(),
                )
                for row in circular_rows
            ]
            circular_keys_valid = all(
                route_id and direction_id
                for route_id, direction_id in circular_keys
            )
            circular_statuses = {
                str(row.get("circularity_status", "")).strip()
                for row in circular_rows
            }
            unsafe_circular_rows = sum(
                str(
                    row.get(
                        "automatic_profile_model_change_allowed",
                        "",
                    )
                )
                .strip()
                .casefold()
                not in {"false", "0", "no"}
                for row in circular_rows
            )
            confirmed_circular_rows = sum(
                str(row.get("circularity_status", "")).strip()
                == "CONFIRMED_CIRCULAR"
                for row in circular_rows
            )
            mixed_circular_rows = sum(
                str(row.get("circularity_status", "")).strip()
                == "MIXED_PATTERN_REVIEW"
                for row in circular_rows
            )
            circularity_valid = (
                bool(circular_rows)
                and not missing_circular_columns
                and circular_keys_valid
                and len(circular_keys) == len(set(circular_keys))
                and circular_statuses.issubset(
                    allowed_circular_statuses
                )
            )
        except (OSError, csv.Error, TypeError, ValueError):
            circular_rows = []
            missing_circular_columns = []
            unsafe_circular_rows = -1
            confirmed_circular_rows = -1
            mixed_circular_rows = -1
            circularity_valid = False
        checks.add(
            "quality.route_circularity",
            "calidad",
            "PASS" if circularity_valid else "FAIL",
            (
                "La clasificación de circularidad tiene claves y estados "
                "válidos."
                if circularity_valid
                else "La clasificación de circularidad es inconsistente."
            ),
            actual={
                "rows": len(circular_rows),
                "confirmed_circular_rows": confirmed_circular_rows,
                "mixed_pattern_review_rows": mixed_circular_rows,
                "missing_columns": missing_circular_columns,
            },
            expected={
                "rows": "> 0",
                "unique_route_directions": True,
                "allowed_statuses": sorted(allowed_circular_statuses),
            },
        )
        checks.add(
            "safety.circularity_no_auto_profile_change",
            "seguridad",
            "PASS" if unsafe_circular_rows == 0 else "FAIL",
            (
                "La circularidad no cambia modelos de carga "
                "automáticamente."
                if unsafe_circular_rows == 0
                else (
                    f"{unsafe_circular_rows} filas habilitan cambios "
                    "automáticos."
                )
            ),
            actual=unsafe_circular_rows,
            expected=0,
        )
        if not circularity_valid:
            checks.add(
                "model.circular_routes_review",
                "modelado",
                "FAIL",
                "No se pudo evaluar la circularidad.",
            )
        elif confirmed_circular_rows > 0:
            _check_circular_load_readiness(
                checks,
                confirmed_circular_rows=confirmed_circular_rows,
                readiness_path=circular_readiness_path,
                readiness_csv_path=circular_readiness_csv_path,
                readiness_report_path=circular_readiness_report_path,
                period=selected_period,
                reference_date=selected_reference_date,
                day_type=selected_day_type,
                dependencies=[
                    route_circularity_path,
                    crosswalk_path,
                    od_path,
                    demand_path,
                    supply_path,
                    trip_sequence_path,
                ],
            )
            if circular_readiness_report_path.exists():
                _check_circular_load_pilot(
                    checks,
                    pilot_path=circular_pilot_path,
                    pilot_csv_path=circular_pilot_csv_path,
                    pilot_report_path=circular_pilot_report_path,
                    period=selected_period,
                    reference_date=selected_reference_date,
                    day_type=selected_day_type,
                    dependencies=[
                        circular_readiness_path,
                        circular_readiness_report_path,
                    ],
                )
                try:
                    pilot_payload = json.loads(
                        circular_pilot_report_path.read_text(
                            encoding="utf-8"
                        )
                    )
                    expected_capacity_scenarios = int(
                        pilot_payload.get(
                            "capacity_review_profiles",
                            0,
                        )
                    )
                except (
                    OSError,
                    UnicodeError,
                    json.JSONDecodeError,
                    TypeError,
                    ValueError,
                ):
                    expected_capacity_scenarios = 0
                if expected_capacity_scenarios > 0:
                    _check_capacity_scenarios(
                        checks,
                        report_paths=sorted(
                            reports_dir.glob(
                                f"capacity_scenarios_{period_token}_*_"
                                f"{day_token}.json"
                            )
                        ),
                        expected_scenarios=(
                            expected_capacity_scenarios
                        ),
                        period=selected_period,
                        reference_date=selected_reference_date,
                        day_type=selected_day_type,
                    )
                    _check_capacity_feasibility(
                        checks,
                        report_paths=sorted(
                            reports_dir.glob(
                                f"capacity_feasibility_{period_token}_*_"
                                f"{day_token}_demanda_*.json"
                            )
                        ),
                        expected_route_directions=(
                            expected_capacity_scenarios
                        ),
                        period=selected_period,
                        reference_date=selected_reference_date,
                        day_type=selected_day_type,
                    )
        else:
            checks.add(
                "model.circular_routes_review",
                "modelado",
                "PASS",
                "No hay recorridos circulares pendientes.",
                actual=0,
                expected=0,
            )

    gtfs_report_path = (
        reports_dir / "data_quality_report.json"
        if gtfs_dir == raw_dir / "gtfs"
        else gtfs_dir / "_validation" / "data_quality_report.json"
    )
    demand_report_path = reports_dir / "demand_quality_report.json"
    stage_report_path = (
        reports_dir / f"stage_quality_report_{period_token}.json"
    )
    od_report_path = (
        reports_dir / f"stage_od_quality_{period_token}.json"
    )
    crosswalk_report_path = (
        reports_dir
        / f"stage_service_crosswalk_{date_token}.json"
    )
    supply_report_path = (
        reports_dir / f"operational_supply_{date_token}.json"
    )
    network_report_path = (
        reports_dir
        / (
            f"network_kpis_{period_token}_{date_token}_"
            f"{day_token}.json"
        )
    )
    gtfs_report = _load_json(
        gtfs_report_path,
        checks,
        key="report.gtfs",
        label="reporte GTFS",
    )
    demand_report = _load_json(
        demand_report_path,
        checks,
        key="report.demand",
        label="reporte de demanda",
    )
    stage_report = _load_json(
        stage_report_path,
        checks,
        key="report.stages",
        label="reporte de etapas",
    )
    od_report = _load_json(
        od_report_path,
        checks,
        key="report.od",
        label="reporte OD",
    )
    crosswalk_report = _load_json(
        crosswalk_report_path,
        checks,
        key="report.crosswalk",
        label="reporte de homologación",
    )
    supply_report = _load_json(
        supply_report_path,
        checks,
        key="report.supply",
        label="reporte de oferta",
    )
    network_report = _load_json(
        network_report_path,
        checks,
        key="report.network",
        label="reporte de KPIs de red",
    )

    if gtfs_report:
        critical_errors = gtfs_report.get("critical_errors")
        warnings = gtfs_report.get("warnings")
        gtfs_passed = (
            gtfs_report.get("status") == "passed"
            and critical_errors == []
        )
        checks.add(
            "quality.gtfs",
            "calidad",
            "PASS" if gtfs_passed else "FAIL",
            (
                "GTFS aprobado sin errores críticos."
                if gtfs_passed
                else "GTFS no está aprobado o contiene errores críticos."
            ),
            actual={
                "status": gtfs_report.get("status"),
                "critical_errors": critical_errors,
                "warnings": warnings,
            },
            expected={
                "status": "passed",
                "critical_errors": [],
            },
        )

    if demand_report:
        _check_exact_value(
            checks,
            key="alignment.demand_period",
            category="alineación",
            report=demand_report,
            field="period",
            expected=selected_period,
            label="Período de demanda",
        )
        checks.metric_minimum(
            "quality.bus_gtfs_coverage",
            "calidad",
            demand_report,
            "bus_demand_coverage_pct",
            "Cobertura de demanda BUS homologada",
            MIN_BUS_GTFS_COVERAGE_PCT,
        )

    if stage_report:
        _check_exact_value(
            checks,
            key="alignment.stage_period",
            category="alineación",
            report=stage_report,
            field="period",
            expected=selected_period,
            label="Período de etapas",
        )
        _check_privacy(
            checks,
            key="privacy.stages",
            report=stage_report,
            label="Etapas agregadas",
        )

    if od_report:
        _check_exact_value(
            checks,
            key="alignment.od_period",
            category="alineación",
            report=od_report,
            field="period",
            expected=selected_period,
            label="Período OD",
        )
        _check_privacy(
            checks,
            key="privacy.od",
            report=od_report,
            label="Pares OD",
        )
        checks.metric_minimum(
            "quality.od_strict_coverage",
            "calidad",
            od_report,
            "strict_demand_coverage_pct",
            "Cobertura OD estricta",
            MIN_OD_STRICT_COVERAGE_PCT,
        )

    if crosswalk_report:
        _check_exact_value(
            checks,
            key="alignment.crosswalk_period",
            category="alineación",
            report=crosswalk_report,
            field="period",
            expected=selected_period,
            label="Período de homologación",
        )
        _check_exact_value(
            checks,
            key="alignment.crosswalk_date",
            category="alineación",
            report=crosswalk_report,
            field="reference_date",
            expected=selected_reference_date,
            label="Fecha de homologación",
        )
        checks.metric_minimum(
            "quality.operational_mapping",
            "calidad",
            crosswalk_report,
            "operations_demand_coverage_pct",
            "Cobertura operacional de demanda",
            MIN_OPERATIONAL_DEMAND_COVERAGE_PCT,
        )

    if supply_report:
        _check_exact_value(
            checks,
            key="alignment.supply_date",
            category="alineación",
            report=supply_report,
            field="reference_date",
            expected=selected_reference_date,
            label="Fecha de oferta",
        )
        checks.metric_maximum(
            "quality.supply_balance",
            "calidad",
            supply_report,
            "maximum_departure_balance_error",
            "Error máximo de balance de salidas",
            MAX_BALANCE_ERROR,
        )

    if network_report:
        for field, expected, key, label in (
            (
                "period",
                selected_period,
                "alignment.network_period",
                "Período de KPIs",
            ),
            (
                "reference_date",
                selected_reference_date,
                "alignment.network_date",
                "Fecha de KPIs",
            ),
            (
                "day_type",
                selected_day_type,
                "alignment.network_day",
                "Tipo de día de KPIs",
            ),
        ):
            _check_exact_value(
                checks,
                key=key,
                category="alineación",
                report=network_report,
                field=field,
                expected=expected,
                label=label,
            )
        checks.metric_minimum(
            "quality.network_mapping",
            "calidad",
            network_report,
            "demand_mapping_coverage_pct",
            "Cobertura de demanda en KPIs",
            MIN_NETWORK_MAPPING_COVERAGE_PCT,
        )
        checks.metric_minimum(
            "quality.high_confidence_share",
            "calidad",
            network_report,
            "high_confidence_share_of_mapped_demand_pct",
            "Demanda homologada con alta confianza",
            MIN_HIGH_CONFIDENCE_DEMAND_SHARE_PCT,
        )
        checks.metric_minimum(
            "quality.active_gtfs_directions",
            "calidad",
            network_report,
            "active_current_gtfs_direction_coverage_pct",
            "Cobertura de sentidos activos en GTFS",
            MIN_ACTIVE_GTFS_DIRECTION_COVERAGE_PCT,
        )
        _check_network_uncertainty(checks, network_report)
        _check_network_exceptions(checks, network_report)

    _check_freshness(
        checks,
        key="freshness.network",
        output_path=network_path,
        dependencies=[stage_path, crosswalk_path, supply_path],
        label="KPIs de red",
    )

    network_exception_counts: tuple[int, int] | None = None
    if network_report:
        try:
            network_exception_counts = (
                int(network_report["demand_without_supply_rows"]),
                int(
                    network_report[
                        "supply_without_observed_demand_rows"
                    ]
                ),
            )
        except (KeyError, TypeError, ValueError):
            network_exception_counts = None
    if (
        network_exception_counts is not None
        and sum(network_exception_counts) > 0
    ):
        exception_stem = (
            f"network_exceptions_{period_token}_{date_token}_"
            f"{day_token}"
        )
        exception_path = processed_dir / f"{exception_stem}.parquet"
        exception_csv_path = processed_dir / f"{exception_stem}.csv"
        case_stem = (
            f"network_exception_cases_{period_token}_{date_token}_"
            f"{day_token}"
        )
        case_path = processed_dir / f"{case_stem}.parquet"
        case_csv_path = processed_dir / f"{case_stem}.csv"
        exception_report_path = (
            reports_dir / f"{exception_stem}.json"
        )
        exception_review_path = (
            project_root / "config" / "network_exception_reviews.csv"
        )
        exception_review_stem = (
            f"network_exception_reviews_{period_token}_{date_token}_"
            f"{day_token}"
        )
        exception_review_report_path = (
            reports_dir / f"{exception_review_stem}.json"
        )
        checks.file(
            "processed.network_exceptions",
            "procesados",
            exception_path,
            "auditoría de excepciones",
        )
        checks.file(
            "processed.network_exceptions_csv",
            "procesados",
            exception_csv_path,
            "CSV de excepciones",
        )
        checks.file(
            "processed.network_exception_cases",
            "procesados",
            case_path,
            "casos consolidados de excepciones",
        )
        checks.file(
            "processed.network_exception_cases_csv",
            "procesados",
            case_csv_path,
            "CSV de casos de excepciones",
        )
        exception_report = _load_json(
            exception_report_path,
            checks,
            key="report.network_exceptions",
            label="reporte de excepciones",
        )
        if exception_report:
            for field, expected, key, label in (
                (
                    "period",
                    selected_period,
                    "alignment.exceptions_period",
                    "Período de excepciones",
                ),
                (
                    "reference_date",
                    selected_reference_date,
                    "alignment.exceptions_date",
                    "Fecha de excepciones",
                ),
                (
                    "day_type",
                    selected_day_type,
                    "alignment.exceptions_day",
                    "Tipo de día de excepciones",
                ),
                (
                    "demand_without_supply_rows",
                    str(network_exception_counts[0]),
                    "alignment.exceptions_demand_rows",
                    "Filas de demanda sin oferta auditadas",
                ),
                (
                    "supply_without_demand_rows",
                    str(network_exception_counts[1]),
                    "alignment.exceptions_supply_rows",
                    "Filas de oferta sin demanda auditadas",
                ),
                (
                    "exception_rows",
                    str(sum(network_exception_counts)),
                    "alignment.exceptions_total_rows",
                    "Filas excepcionales auditadas",
                ),
            ):
                _check_exact_value(
                    checks,
                    key=key,
                    category="alineación",
                    report=exception_report,
                    field=field,
                    expected=str(expected),
                    label=label,
                )
            cause_summary = exception_report.get("cause_summary")
            has_causes = (
                isinstance(cause_summary, list)
                and len(cause_summary) > 0
            )
            checks.add(
                "quality.exceptions_causes",
                "calidad",
                "PASS" if has_causes else "FAIL",
                (
                    "La auditoría clasifica las excepciones por causa "
                    "probable."
                    if has_causes
                    else (
                        "La auditoría no contiene una clasificación "
                        "de causas."
                    )
                ),
                actual=(
                    len(cause_summary)
                    if isinstance(cause_summary, list)
                    else None
                ),
                expected="al menos una causa",
            )
            try:
                case_rows = int(
                    exception_report.get("exception_case_rows")
                )
                case_priority_counts = exception_report.get(
                    "case_priority_counts"
                )
                case_priority_total = sum(
                    int(case_priority_counts[priority])
                    for priority in ("HIGH", "MEDIUM", "LOW")
                )
                decision_ready = int(
                    exception_report.get(
                        "operational_decision_ready_rows"
                    )
                )
                automatic_action = str(
                    exception_report.get(
                        "automatic_action_allowed"
                    )
                ).casefold() == "true"
                valid_cases = (
                    0 < case_rows <= sum(network_exception_counts)
                    and case_priority_total == case_rows
                    and decision_ready == 0
                    and not automatic_action
                )
            except (KeyError, TypeError, ValueError):
                case_rows = -1
                case_priority_total = -1
                decision_ready = -1
                automatic_action = True
                valid_cases = False
            checks.add(
                "quality.network_exception_cases",
                "calidad",
                "PASS" if valid_cases else "FAIL",
                (
                    f"Las excepciones se consolidaron en {case_rows} "
                    "casos sin habilitar decisiones automáticas."
                    if valid_cases
                    else (
                        "Los casos consolidados no concilian con las "
                        "excepciones o incumplen el bloqueo automático."
                    )
                ),
                actual={
                    "case_rows": case_rows,
                    "case_priority_total": case_priority_total,
                    "operational_decision_ready_rows": decision_ready,
                    "automatic_action_allowed": automatic_action,
                },
                expected={
                    "case_rows": (
                        f"1 a {sum(network_exception_counts)}"
                    ),
                    "priorities_sum": "case_rows",
                    "operational_decision_ready_rows": 0,
                    "automatic_action_allowed": False,
                },
            )
            checks.file(
                "governance.network_exception_reviews",
                "gobernanza",
                exception_review_path,
                "registro humano de excepciones",
            )
            review_report = _load_json(
                exception_review_report_path,
                checks,
                key="report.network_exception_reviews",
                label="reporte de revisión de excepciones",
            )
            if review_report:
                for field, expected, key, label in (
                    (
                        "period",
                        selected_period,
                        "alignment.exception_reviews_period",
                        "Período de revisión de excepciones",
                    ),
                    (
                        "reference_date",
                        selected_reference_date,
                        "alignment.exception_reviews_date",
                        "Fecha de revisión de excepciones",
                    ),
                    (
                        "day_type",
                        selected_day_type,
                        "alignment.exception_reviews_day",
                        "Tipo de día de revisión de excepciones",
                    ),
                ):
                    _check_exact_value(
                        checks,
                        key=key,
                        category="alineación",
                        report=review_report,
                        field=field,
                        expected=str(expected),
                        label=label,
                    )
                try:
                    high_cases = int(
                        exception_report.get("high_priority_case_rows")
                    )
                    active_reviews = int(
                        review_report.get("active_case_rows")
                    )
                    night_reviews = int(
                        review_report.get("night_only_rows")
                    )
                    day_reviews = int(
                        review_report.get("day_or_mixed_rows")
                    )
                    invalid_reviews = int(
                        review_report.get("invalid_review_rows")
                    )
                    operational_action = str(
                        review_report.get("operational_action_allowed")
                    ).casefold() == "true"
                    automatic_review_action = str(
                        review_report.get("automatic_action_allowed")
                    ).casefold() == "true"
                    valid_review_queue = (
                        active_reviews == high_cases
                        and night_reviews + day_reviews == active_reviews
                        and invalid_reviews == 0
                        and not operational_action
                        and not automatic_review_action
                    )
                except (TypeError, ValueError):
                    high_cases = -1
                    active_reviews = -1
                    night_reviews = -1
                    day_reviews = -1
                    invalid_reviews = -1
                    operational_action = True
                    automatic_review_action = True
                    valid_review_queue = False
                checks.add(
                    "governance.network_exception_review_coverage",
                    "gobernanza",
                    "PASS" if valid_review_queue else "FAIL",
                    (
                        f"La cola cubre los {high_cases} casos HIGH; "
                        f"{night_reviews} son sólo nocturnos y "
                        f"{day_reviews} diurnos o mixtos."
                        if valid_review_queue
                        else (
                            "La cola humana no cubre todos los casos HIGH "
                            "o incumple sus bloqueos de seguridad."
                        )
                    ),
                    actual={
                        "high_priority_cases": high_cases,
                        "active_reviews": active_reviews,
                        "night_only": night_reviews,
                        "day_or_mixed": day_reviews,
                        "invalid_reviews": invalid_reviews,
                        "operational_action_allowed": operational_action,
                        "automatic_action_allowed": automatic_review_action,
                    },
                    expected={
                        "active_reviews": "high_priority_cases",
                        "night_plus_day": "active_reviews",
                        "invalid_reviews": 0,
                        "operational_action_allowed": False,
                        "automatic_action_allowed": False,
                    },
                )
        _check_freshness(
            checks,
            key="freshness.network_exceptions_data",
            output_path=exception_path,
            dependencies=[network_path],
            label="Dataset de excepciones",
        )
        _check_freshness(
            checks,
            key="freshness.network_exceptions_report",
            output_path=exception_report_path,
            dependencies=[network_path],
            label="Reporte de excepciones",
        )
        _check_freshness(
            checks,
            key="freshness.network_exception_cases",
            output_path=case_path,
            dependencies=[exception_path],
            label="Casos consolidados de excepciones",
        )
        _check_freshness(
            checks,
            key="freshness.network_exception_reviews",
            output_path=exception_review_report_path,
            dependencies=[case_path, exception_review_path],
            label="Reporte de revisión humana de excepciones",
        )
        variant_stem = (
            f"route_variant_candidates_{period_token}_{date_token}_"
            f"{day_token}"
        )
        variant_path = processed_dir / f"{variant_stem}.parquet"
        variant_csv_path = processed_dir / f"{variant_stem}.csv"
        variant_report_path = reports_dir / f"{variant_stem}.json"
        checks.file(
            "processed.route_variant_candidates",
            "procesados",
            variant_path,
            "candidatos de variantes",
        )
        checks.file(
            "processed.route_variant_candidates_csv",
            "procesados",
            variant_csv_path,
            "CSV de variantes",
        )
        variant_report = _load_json(
            variant_report_path,
            checks,
            key="report.route_variant_candidates",
            label="reporte de variantes",
        )
        if variant_report:
            for field, expected, key, label in (
                (
                    "period",
                    selected_period,
                    "alignment.variants_period",
                    "Período de variantes",
                ),
                (
                    "reference_date",
                    selected_reference_date,
                    "alignment.variants_date",
                    "Fecha de variantes",
                ),
                (
                    "day_type",
                    selected_day_type,
                    "alignment.variants_day",
                    "Tipo de día de variantes",
                ),
                (
                    "automatic_reassignment_allowed",
                    "False",
                    "safety.variants_no_automatic_reassignment",
                    "Reasignación automática de variantes",
                ),
            ):
                _check_exact_value(
                    checks,
                    key=key,
                    category=(
                        "seguridad"
                        if key.startswith("safety.")
                        else "alineación"
                    ),
                    report=variant_report,
                    field=field,
                    expected=str(expected),
                    label=label,
                )
            candidate_rows = variant_report.get("candidate_rows")
            try:
                candidate_count = int(candidate_rows)
            except (TypeError, ValueError):
                candidate_count = -1
            checks.add(
                "quality.variant_candidates",
                "calidad",
                "PASS" if candidate_count > 0 else "FAIL",
                (
                    f"La auditoría contiene {candidate_count} "
                    "candidatos recorrido-par-sentido."
                    if candidate_count > 0
                    else (
                        "La auditoría no contiene candidatos de "
                        "variantes utilizables."
                    )
                ),
                actual=candidate_rows,
                expected="entero > 0",
            )
        variant_dependencies = [
            trip_sequence_path,
            route_catalog_path,
            crosswalk_path,
            supply_path,
            exception_path,
        ]
        _check_freshness(
            checks,
            key="freshness.route_variant_candidates_data",
            output_path=variant_path,
            dependencies=variant_dependencies,
            label="Dataset de variantes",
        )
        _check_freshness(
            checks,
            key="freshness.route_variant_candidates_report",
            output_path=variant_report_path,
            dependencies=variant_dependencies,
            label="Reporte de variantes",
        )
        decision_path = (
            project_root / "config" / "route_variant_decisions.csv"
        )
        decision_report_path = (
            reports_dir
            / (
                f"route_variant_decisions_{period_token}_{date_token}_"
                f"{day_token}.json"
            )
        )
        checks.file(
            "governance.route_variant_decisions",
            "gobernanza",
            decision_path,
            "registro humano de variantes",
        )
        decision_report = _load_json(
            decision_report_path,
            checks,
            key="report.route_variant_decisions",
            label="reporte de decisiones de variantes",
        )
        if decision_report:
            for field, expected, key, label in (
                (
                    "period",
                    selected_period,
                    "alignment.variant_decisions_period",
                    "Período de decisiones",
                ),
                (
                    "reference_date",
                    selected_reference_date,
                    "alignment.variant_decisions_date",
                    "Fecha de decisiones",
                ),
                (
                    "day_type",
                    selected_day_type,
                    "alignment.variant_decisions_day",
                    "Tipo de día de decisiones",
                ),
                (
                    "automatic_reassignment_allowed",
                    "False",
                    "safety.variant_decisions_no_reassignment",
                    "Reasignación desde decisiones",
                ),
            ):
                _check_exact_value(
                    checks,
                    key=key,
                    category=(
                        "seguridad"
                        if key.startswith("safety.")
                        else "alineación"
                    ),
                    report=decision_report,
                    field=field,
                    expected=str(expected),
                    label=label,
                )
            try:
                invalid_decisions = int(
                    decision_report.get("invalid_decision_rows")
                )
                pending_decisions = int(
                    decision_report.get("pending_rows")
                )
                needs_evidence = int(
                    decision_report.get("needs_evidence_rows")
                )
                evidence_changed = int(
                    decision_report.get("evidence_changed_rows")
                )
            except (TypeError, ValueError):
                invalid_decisions = -1
                pending_decisions = -1
                needs_evidence = -1
                evidence_changed = -1
            structurally_valid = (
                invalid_decisions == 0 and evidence_changed == 0
            )
            checks.add(
                "quality.variant_decisions_valid",
                "gobernanza",
                "PASS" if structurally_valid else "FAIL",
                (
                    "El registro no contiene decisiones inválidas ni "
                    "evidencia desactualizada."
                    if structurally_valid
                    else (
                        "El registro contiene decisiones inválidas o "
                        "evidencia que cambió."
                    )
                ),
                actual={
                    "invalid_decision_rows": invalid_decisions,
                    "evidence_changed_rows": evidence_changed,
                },
                expected={
                    "invalid_decision_rows": 0,
                    "evidence_changed_rows": 0,
                },
            )
            review_metrics_valid = (
                pending_decisions >= 0 and needs_evidence >= 0
            )
            review_remaining = (
                pending_decisions + needs_evidence
                if review_metrics_valid
                else -1
            )
            review_status = (
                "FAIL"
                if not review_metrics_valid
                else "PASS"
                if review_remaining == 0
                else "WARN"
            )
            checks.add(
                "governance.variant_decisions_review",
                "gobernanza",
                review_status,
                (
                    "Todas las decisiones activas fueron revisadas."
                    if review_remaining == 0
                    else (
                        "No se pudieron leer los conteos de revisión."
                        if not review_metrics_valid
                        else (
                            f"Quedan {pending_decisions} decisiones "
                            "pendientes y "
                            f"{needs_evidence} que requieren evidencia."
                        )
                    )
                ),
                actual={
                    "pending_rows": pending_decisions,
                    "needs_evidence_rows": needs_evidence,
                },
                expected={
                    "pending_rows": 0,
                    "needs_evidence_rows": 0,
                },
            )
        _check_freshness(
            checks,
            key="freshness.route_variant_decisions_data",
            output_path=decision_path,
            dependencies=[variant_path],
            label="Registro de decisiones",
        )
        _check_freshness(
            checks,
            key="freshness.route_variant_decisions_report",
            output_path=decision_report_path,
            dependencies=[variant_path, decision_path],
            label="Reporte de decisiones",
        )
        evidence_stem = (
            f"route_variant_evidence_{period_token}_{date_token}_"
            f"{day_token}"
        )
        evidence_path = processed_dir / f"{evidence_stem}.parquet"
        evidence_csv_path = processed_dir / f"{evidence_stem}.csv"
        evidence_report_path = reports_dir / f"{evidence_stem}.json"
        evidence_sources_path = (
            project_root / "config" / "variant_evidence_sources.csv"
        )
        checks.file(
            "governance.variant_evidence_sources",
            "gobernanza",
            evidence_sources_path,
            "registro de fuentes de evidencia",
        )
        checks.file(
            "processed.variant_evidence",
            "procesados",
            evidence_path,
            "expediente de evidencia de variantes",
        )
        checks.file(
            "processed.variant_evidence_csv",
            "procesados",
            evidence_csv_path,
            "CSV de evidencia de variantes",
        )
        evidence_report = _load_json(
            evidence_report_path,
            checks,
            key="report.variant_evidence",
            label="reporte de evidencia de variantes",
        )
        if evidence_report:
            for field, expected, key, label in (
                (
                    "period",
                    selected_period,
                    "alignment.variant_evidence_period",
                    "Período de evidencia",
                ),
                (
                    "reference_date",
                    selected_reference_date,
                    "alignment.variant_evidence_date",
                    "Fecha de evidencia",
                ),
                (
                    "day_type",
                    selected_day_type,
                    "alignment.variant_evidence_day",
                    "Tipo de día de evidencia",
                ),
                (
                    "automatic_decision_allowed",
                    "False",
                    "safety.variant_evidence_no_auto_decision",
                    "Decisión automática desde evidencia",
                ),
            ):
                _check_exact_value(
                    checks,
                    key=key,
                    category=(
                        "seguridad"
                        if key.startswith("safety.")
                        else "alineación"
                    ),
                    report=evidence_report,
                    field=field,
                    expected=str(expected),
                    label=label,
                )
            try:
                evidence_rows = int(
                    evidence_report.get("decision_rows")
                )
                ready_evidence = int(
                    evidence_report.get(
                        "ready_for_human_review_rows"
                    )
                )
                missing_evidence = int(
                    evidence_report.get("needs_evidence_rows")
                )
                gtfs_gap = int(
                    evidence_report.get("gtfs_temporal_gap_days")
                )
            except (TypeError, ValueError):
                evidence_rows = -1
                ready_evidence = -1
                missing_evidence = -1
                gtfs_gap = -1
            evidence_status = str(
                evidence_report.get("overall_status", "")
            )
            evidence_consistent = (
                evidence_rows >= 0
                and ready_evidence >= 0
                and missing_evidence >= 0
                and ready_evidence + missing_evidence == evidence_rows
                and (
                    (
                        evidence_status == "NEEDS_EVIDENCE"
                        and missing_evidence > 0
                    )
                    or (
                        evidence_status == "READY_FOR_HUMAN_REVIEW"
                        and missing_evidence == 0
                    )
                )
            )
            checks.add(
                "quality.variant_evidence",
                "gobernanza",
                "PASS" if evidence_consistent else "FAIL",
                (
                    "El expediente mantiene conteos y estado "
                    "consistentes."
                    if evidence_consistent
                    else (
                        "El expediente tiene conteos o un estado "
                        "inconsistentes."
                    )
                ),
                actual={
                    "overall_status": evidence_status,
                    "decision_rows": evidence_rows,
                    "ready_for_human_review_rows": ready_evidence,
                    "needs_evidence_rows": missing_evidence,
                },
                expected={
                    "ready_plus_needs": "decision_rows",
                    "allowed_statuses": [
                        "NEEDS_EVIDENCE",
                        "READY_FOR_HUMAN_REVIEW",
                    ],
                },
            )
            checks.add(
                "governance.variant_evidence_readiness",
                "gobernanza",
                (
                    "FAIL"
                    if not evidence_consistent
                    else "WARN"
                    if missing_evidence > 0
                    else "PASS"
                ),
                (
                    f"{missing_evidence} decisiones requieren nueva "
                    f"evidencia; brecha temporal GTFS: {gtfs_gap} días."
                    if evidence_consistent and missing_evidence > 0
                    else (
                        "Todas las decisiones están listas para revisión "
                        "humana, no para aprobación automática."
                        if evidence_consistent
                        else "No se pudo validar la preparación probatoria."
                    )
                ),
                actual={
                    "needs_evidence_rows": missing_evidence,
                    "gtfs_temporal_gap_days": gtfs_gap,
                },
                expected={
                    "needs_evidence_rows": 0,
                    "gtfs_temporal_gap_days": 0,
                },
            )
        evidence_dependencies = [
            decision_path,
            crosswalk_path,
            supply_path,
            network_path,
            gtfs_dir / "feed_info.txt",
            evidence_sources_path,
        ]
        _check_freshness(
            checks,
            key="freshness.variant_evidence_data",
            output_path=evidence_path,
            dependencies=evidence_dependencies,
            label="Expediente de evidencia",
        )
        _check_freshness(
            checks,
            key="freshness.variant_evidence_report",
            output_path=evidence_report_path,
            dependencies=evidence_dependencies,
            label="Reporte de evidencia",
        )
        request_stem = (
            f"variant_evidence_requests_{period_token}_{date_token}_"
            f"{day_token}"
        )
        request_path = processed_dir / f"{request_stem}.parquet"
        request_csv_path = processed_dir / f"{request_stem}.csv"
        request_report_path = reports_dir / f"{request_stem}.json"
        checks.file(
            "processed.variant_evidence_requests",
            "procesados",
            request_path,
            "cola de solicitudes de evidencia",
        )
        checks.file(
            "processed.variant_evidence_requests_csv",
            "procesados",
            request_csv_path,
            "CSV de solicitudes de evidencia",
        )
        request_report = _load_json(
            request_report_path,
            checks,
            key="report.variant_evidence_requests",
            label="reporte de solicitudes de evidencia",
        )
        if request_report:
            for field, expected, key, label in (
                (
                    "period",
                    selected_period,
                    "alignment.variant_evidence_requests_period",
                    "Período de solicitudes de evidencia",
                ),
                (
                    "reference_date",
                    selected_reference_date,
                    "alignment.variant_evidence_requests_date",
                    "Fecha de solicitudes de evidencia",
                ),
                (
                    "day_type",
                    selected_day_type,
                    "alignment.variant_evidence_requests_day",
                    "Tipo de día de solicitudes de evidencia",
                ),
                (
                    "automatic_decision_allowed",
                    "False",
                    "safety.variant_evidence_requests_no_auto_decision",
                    "Decisión automática desde solicitudes",
                ),
            ):
                _check_exact_value(
                    checks,
                    key=key,
                    category=(
                        "seguridad"
                        if key.startswith("safety.")
                        else "alineación"
                    ),
                    report=request_report,
                    field=field,
                    expected=str(expected),
                    label=label,
                )
            try:
                request_evidence_rows = int(
                    request_report.get("evidence_rows")
                )
                request_needs_evidence = int(
                    request_report.get("needs_evidence_rows")
                )
                request_rows = int(
                    request_report.get("request_rows")
                )
                open_requests = int(
                    request_report.get("open_request_rows")
                )
                blocked_decisions = int(
                    request_report.get("blocked_decision_rows")
                )
                high_requests = int(
                    request_report.get("high_priority_requests")
                )
                medium_requests = int(
                    request_report.get("medium_priority_requests")
                )
            except (TypeError, ValueError):
                request_evidence_rows = -1
                request_needs_evidence = -1
                request_rows = -1
                open_requests = -1
                blocked_decisions = -1
                high_requests = -1
                medium_requests = -1
            request_status = str(request_report.get("status", ""))
            human_review_required = request_report.get(
                "human_review_required"
            )
            requests_consistent = (
                request_evidence_rows >= 0
                and request_needs_evidence >= 0
                and request_rows >= 0
                and open_requests == request_rows
                and blocked_decisions == request_needs_evidence
                and high_requests >= 0
                and medium_requests >= 0
                and high_requests + medium_requests == request_rows
                and human_review_required is (request_rows > 0)
                and (
                    (
                        request_status == "OPEN_REQUESTS"
                        and request_rows > 0
                        and request_rows >= blocked_decisions
                    )
                    or (
                        request_status == "NO_OPEN_REQUESTS"
                        and request_rows == 0
                        and blocked_decisions == 0
                    )
                )
            )
            checks.add(
                "quality.variant_evidence_requests",
                "gobernanza",
                "PASS" if requests_consistent else "FAIL",
                (
                    "La cola cubre todas las decisiones bloqueadas y "
                    "mantiene prioridades conciliadas."
                    if requests_consistent
                    else (
                        "La cola no concilia con las decisiones que "
                        "requieren evidencia."
                    )
                ),
                actual={
                    "status": request_status,
                    "evidence_rows": request_evidence_rows,
                    "needs_evidence_rows": request_needs_evidence,
                    "request_rows": request_rows,
                    "open_request_rows": open_requests,
                    "blocked_decision_rows": blocked_decisions,
                    "high_priority_requests": high_requests,
                    "medium_priority_requests": medium_requests,
                    "human_review_required": human_review_required,
                },
                expected={
                    "open_request_rows": "request_rows",
                    "blocked_decision_rows": "needs_evidence_rows",
                    "priorities": "request_rows",
                    "human_review_required": "request_rows > 0",
                },
            )
            checks.add(
                "governance.variant_evidence_requests_open",
                "gobernanza",
                (
                    "FAIL"
                    if not requests_consistent
                    else "WARN"
                    if open_requests > 0
                    else "PASS"
                ),
                (
                    f"Hay {open_requests} solicitudes abiertas para "
                    f"{blocked_decisions} decisiones bloqueadas."
                    if requests_consistent and open_requests > 0
                    else (
                        "No hay solicitudes de evidencia abiertas."
                        if requests_consistent
                        else "No se pudo validar la cola de solicitudes."
                    )
                ),
                actual=open_requests,
                expected=0,
            )
        request_dependencies = [
            evidence_path,
            evidence_report_path,
        ]
        _check_freshness(
            checks,
            key="freshness.variant_evidence_requests_data",
            output_path=request_path,
            dependencies=request_dependencies,
            label="Cola de solicitudes de evidencia",
        )
        _check_freshness(
            checks,
            key="freshness.variant_evidence_requests_report",
            output_path=request_report_path,
            dependencies=request_dependencies,
            label="Reporte de solicitudes de evidencia",
        )
        override_stem = (
            f"route_variant_override_proposals_{period_token}_"
            f"{date_token}_{day_token}"
        )
        override_path = processed_dir / f"{override_stem}.parquet"
        override_csv_path = processed_dir / f"{override_stem}.csv"
        override_report_path = reports_dir / f"{override_stem}.json"
        checks.file(
            "processed.variant_override_proposals",
            "procesados",
            override_path,
            "propuestas de override",
        )
        checks.file(
            "processed.variant_override_proposals_csv",
            "procesados",
            override_csv_path,
            "CSV de propuestas de override",
        )
        override_report = _load_json(
            override_report_path,
            checks,
            key="report.variant_override_proposals",
            label="reporte de propuestas de override",
        )
        if override_report:
            for field, expected, key, label in (
                (
                    "period",
                    selected_period,
                    "alignment.variant_overrides_period",
                    "Período de propuestas",
                ),
                (
                    "reference_date",
                    selected_reference_date,
                    "alignment.variant_overrides_date",
                    "Fecha de propuestas",
                ),
                (
                    "day_type",
                    selected_day_type,
                    "alignment.variant_overrides_day",
                    "Tipo de día de propuestas",
                ),
                (
                    "proposal_only",
                    "True",
                    "safety.variant_overrides_proposal_only",
                    "Modo propuesta",
                ),
                (
                    "automatic_application_allowed",
                    "False",
                    "safety.variant_overrides_no_application",
                    "Aplicación automática de overrides",
                ),
            ):
                _check_exact_value(
                    checks,
                    key=key,
                    category=(
                        "seguridad"
                        if key.startswith("safety.")
                        else "alineación"
                    ),
                    report=override_report,
                    field=field,
                    expected=str(expected),
                    label=label,
                )
            override_status = str(
                override_report.get("status", "")
            )
            try:
                proposal_rows = int(
                    override_report.get("proposal_rows")
                )
                applicable_decisions = int(
                    override_report.get(
                        "applicable_override_decisions"
                    )
                )
            except (TypeError, ValueError):
                proposal_rows = -1
                applicable_decisions = -1
            allowed_statuses = {
                "BLOCKED_PENDING_GOVERNANCE",
                "NO_APPLICABLE_OVERRIDES",
                "READY_FOR_REVIEW",
            }
            status_consistent = (
                override_status in allowed_statuses
                and proposal_rows >= 0
                and applicable_decisions >= 0
                and (
                    (
                        override_status == "READY_FOR_REVIEW"
                        and proposal_rows > 0
                        and applicable_decisions > 0
                    )
                    or (
                        override_status
                        != "READY_FOR_REVIEW"
                        and proposal_rows == 0
                    )
                )
            )
            checks.add(
                "quality.variant_override_proposals",
                "gobernanza",
                "PASS" if status_consistent else "FAIL",
                (
                    "El generador respetó el bloqueo de gobernanza y "
                    "produjo un artefacto consistente."
                    if status_consistent
                    else (
                        "El reporte de propuestas tiene un estado o "
                        "conteos inconsistentes."
                    )
                ),
                actual={
                    "status": override_status,
                    "proposal_rows": proposal_rows,
                    "applicable_override_decisions": (
                        applicable_decisions
                    ),
                },
                expected={
                    "allowed_statuses": sorted(allowed_statuses),
                    "proposal_rows": (
                        "> 0 sólo para READY_FOR_REVIEW"
                    ),
                },
            )
            checks.add(
                "governance.variant_override_proposals_review",
                "gobernanza",
                "WARN" if proposal_rows > 0 else "PASS",
                (
                    f"Hay {proposal_rows} propuestas que requieren "
                    "revisión humana antes de cualquier aplicación."
                    if proposal_rows > 0
                    else (
                        "No hay propuestas pendientes de revisión; el "
                        "bloqueo de gobernanza se mantiene."
                    )
                ),
                actual=proposal_rows,
                expected=0,
            )
        override_dependencies = [
            decision_path,
            crosswalk_path,
            network_path,
        ]
        _check_freshness(
            checks,
            key="freshness.variant_override_proposals_data",
            output_path=override_path,
            dependencies=override_dependencies,
            label="Dataset de propuestas de override",
        )
        _check_freshness(
            checks,
            key="freshness.variant_override_proposals_report",
            output_path=override_report_path,
            dependencies=override_dependencies,
            label="Reporte de propuestas de override",
        )

    selected_profile_route = (
        profile_route.strip() if profile_route else None
    )
    if selected_profile_route:
        profile_scope = ProfileScope(
            period=selected_period,
            route_id=selected_profile_route,
            day_type=selected_day_type,
            direction_id=profile_direction,
            profile_model=selected_profile_model,
        )
        profile_path = profile_scope.path(processed_dir, ".parquet")
        profile_report_path = profile_scope.path(reports_dir, ".json")
        checks.file(
            "processed.profile",
            "procesados",
            profile_path,
            f"perfil de carga {selected_profile_route}",
        )
        profile_report = _load_json(
            profile_report_path,
            checks,
            key="report.profile",
            label=f"reporte de perfil {selected_profile_route}",
        )
        if profile_report:
            _check_exact_value(
                checks,
                key="alignment.profile_route",
                category="alineación",
                report=profile_report,
                field="route_id",
                expected=selected_profile_route,
                label="Recorrido del perfil",
            )
            _check_exact_value(
                checks,
                key="alignment.profile_model",
                category="alineación",
                report=profile_report,
                field="profile_model",
                expected=selected_profile_model,
                label="Modelo del perfil",
            )
            checks.metric_minimum(
                "quality.stop_homology",
                "calidad",
                profile_report,
                "stop_homology_coverage_pct",
                "Cobertura de homologación de paradas",
                MIN_STOP_HOMOLOGY_COVERAGE_PCT,
            )
            checks.metric_minimum(
                "quality.sequence_coverage",
                "calidad",
                profile_report,
                "sequence_coverage_pct",
                "Cobertura de secuencia del perfil",
                MIN_SEQUENCE_COVERAGE_PCT,
                low_status="WARN",
            )
            checks.metric_maximum(
                "quality.profile_balance",
                "calidad",
                profile_report,
                "maximum_balance_error",
                "Error de balance del perfil",
                MAX_BALANCE_ERROR,
            )
            _check_profile_uncertainty(checks, profile_report)
            if selected_profile_model == "CIRCULAR":
                checks.metric_maximum(
                    "quality.circular_cut_sensitivity",
                    "calidad",
                    profile_report,
                    "cut_sensitivity_max_coverage_delta_pct",
                    "Sensibilidad del perfil al punto de corte",
                    MAX_CIRCULAR_CUT_SENSITIVITY_PCT,
                )
                try:
                    coverage_gain = float(
                        profile_report.get(
                            "coverage_gain_pct_points"
                        )
                    )
                except (TypeError, ValueError):
                    coverage_gain = float("nan")
                gain_valid = math.isfinite(coverage_gain)
                checks.add(
                    "quality.circular_profile_gain",
                    "calidad",
                    (
                        "FAIL"
                        if not gain_valid or coverage_gain < 0
                        else "PASS"
                        if coverage_gain > 0
                        else "WARN"
                    ),
                    (
                        f"El modelo circular mejora la cobertura en "
                        f"{coverage_gain:.4f} puntos porcentuales."
                        if gain_valid and coverage_gain > 0
                        else (
                            "El modelo circular conserva la cobertura "
                            "lineal, sin mejora."
                            if gain_valid and coverage_gain == 0
                            else "La ganancia de cobertura es inválida."
                        )
                    ),
                    actual=(
                        coverage_gain if gain_valid else None
                    ),
                    expected=">= 0",
                )
                directions = profile_report.get("directions", [])
                confirmed_inventory_keys = {
                    (
                        str(row.get("route_id", ""))
                        .strip()
                        .casefold(),
                        str(row.get("direction_id", "")).strip(),
                    )
                    for row in circular_rows
                    if str(
                        row.get("circularity_status", "")
                    ).strip()
                    == "CONFIRMED_CIRCULAR"
                }
                circular_directions_valid = (
                    isinstance(directions, list)
                    and bool(directions)
                    and all(
                        isinstance(row, dict)
                        and (
                            selected_profile_route.casefold(),
                            str(row.get("direction_id", "")).strip(),
                        )
                        in confirmed_inventory_keys
                        and row.get("profile_model") == "CIRCULAR"
                        and row.get("circularity_status")
                        == "CONFIRMED_CIRCULAR"
                        and row.get("closing_segment_included") is True
                        for row in directions
                    )
                )
                checks.add(
                    "safety.circular_profile_explicit",
                    "seguridad",
                    (
                        "PASS"
                        if circular_directions_valid
                        and profile_report.get(
                            "model_selection_method"
                        )
                        == "EXPLICIT_CIRCULAR"
                        else "FAIL"
                    ),
                    (
                        "El perfil circular fue solicitado explícitamente "
                        "e incluye el tramo de cierre."
                        if circular_directions_valid
                        and profile_report.get(
                            "model_selection_method"
                        )
                        == "EXPLICIT_CIRCULAR"
                        else (
                            "El perfil circular no conserva sus controles "
                            "de selección y cierre."
                        )
                    ),
                    actual={
                        "model_selection_method": profile_report.get(
                            "model_selection_method"
                        ),
                        "directions_valid": circular_directions_valid,
                    },
                    expected={
                        "model_selection_method": "EXPLICIT_CIRCULAR",
                        "directions_valid": True,
                    },
                )
        profile_dependencies = [
            od_path,
            demand_path,
            crosswalk_path,
            supply_path,
            trip_sequence_path,
        ]
        if selected_profile_model == "CIRCULAR":
            profile_dependencies.append(route_circularity_path)
        _check_freshness(
            checks,
            key="freshness.profile",
            output_path=profile_path,
            dependencies=profile_dependencies,
            label=f"Perfil de carga {selected_profile_route}",
        )
        map_candidates = sorted(
            (reports_dir / "maps").glob(
                f"route_{route_token(selected_profile_route)}_*.html"
            )
        )
        checks.add(
            "map.profile_route",
            "visualización",
            "PASS" if map_candidates else "WARN",
            (
                f"Hay {len(map_candidates)} mapa(s) de "
                f"{selected_profile_route}."
                if map_candidates
                else (
                    f"No existe un mapa de {selected_profile_route}; "
                    "ejecuta map-route."
                )
            ),
            actual=[str(path) for path in map_candidates],
            expected="al menos un mapa HTML",
        )

    duplicate_gtfs = (
        (raw_dir / "gtfs_extracted").exists() and gtfs_dir.exists()
    )
    checks.add(
        "efficiency.duplicate_gtfs_tree",
        "eficiencia",
        "WARN" if duplicate_gtfs else "PASS",
        (
            "Existen gtfs/ y gtfs_extracted/; conservan una copia "
            "duplicada del feed."
            if duplicate_gtfs
            else "El almacenamiento conserva una sola copia GTFS canónica."
        ),
        actual=(
            [str(gtfs_dir), str(raw_dir / "gtfs_extracted")]
            if duplicate_gtfs
            else str(gtfs_dir)
        ),
        expected="una sola copia canónica",
    )
    data_in_onedrive = "onedrive" in str(data_dir).casefold()
    checks.add(
        "efficiency.onedrive_data",
        "eficiencia",
        "WARN" if data_in_onedrive else "PASS",
        (
            "Los datos pesados están dentro de OneDrive; la "
            "sincronización puede aumentar tiempos y bloqueos."
            if data_in_onedrive
            else "Los datos pesados están en almacenamiento local no sincronizado."
        ),
        actual=str(data_dir),
        expected="directorio local no sincronizado",
    )

    counts = {
        status: sum(row.status == status for row in checks.rows)
        for status in ("PASS", "WARN", "FAIL")
    }
    overall_status = (
        "FAIL"
        if counts["FAIL"]
        else "WARN"
        if counts["WARN"]
        else "PASS"
    )
    reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = (
        reports_dir
        / (
            f"project_status_{period_token}_{date_token}_"
            f"{day_token}.json"
        )
    )
    result = ProjectStatusResult(
        generated_at_utc=datetime.now(UTC).isoformat(),
        project_root=str(project_root.resolve()),
        period=selected_period,
        reference_date=selected_reference_date,
        day_type=selected_day_type,
        profile_route=selected_profile_route,
        profile_direction=profile_direction,
        profile_model=selected_profile_model,
        overall_status=overall_status,
        passed_checks=counts["PASS"],
        warning_checks=counts["WARN"],
        failed_checks=counts["FAIL"],
        report_path=str(report_path),
        checks=[asdict(row) for row in checks.rows],
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
