from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from redopt.analysis.circular_load_readiness import (
    MAXIMUM_CUT_SENSITIVITY_PCT,
    MINIMUM_CIRCULAR_SEQUENCE_COVERAGE_PCT,
    MINIMUM_COVERAGE_GAIN_PCT_POINTS,
    MINIMUM_STOP_HOMOLOGY_COVERAGE_PCT,
)
from redopt.analysis.load_profiles import build_route_load_profile
from redopt.analysis.route_demand import _safe_report_token


MAXIMUM_BALANCE_ERROR = 1e-9
CAPACITY_REVIEW_THRESHOLD_PCT = 100.0
CAPACITY_MONITOR_THRESHOLD_PCT = 85.0


PILOT_SCHEMA = pa.schema(
    [
        ("period", pa.string()),
        ("reference_date", pa.string()),
        ("day_type", pa.string()),
        ("pilot_rank", pa.int16()),
        ("route_id", pa.string()),
        ("direction_id", pa.int8()),
        ("destination", pa.string()),
        ("priority_tier", pa.string()),
        ("profile_path", pa.string()),
        ("profile_report_path", pa.string()),
        ("profile_artifact_status", pa.string()),
        ("profile_fresh", pa.bool_()),
        ("model_quality_status", pa.string()),
        ("quality_issues", pa.string()),
        ("operational_review_status", pa.string()),
        ("strict_od_trips_per_day", pa.float64()),
        ("mapped_od_trips_per_day", pa.float64()),
        ("recovered_od_trips_per_day", pa.float64()),
        ("stop_homology_coverage_pct", pa.float64()),
        ("linear_sequence_coverage_pct", pa.float64()),
        ("circular_sequence_coverage_pct", pa.float64()),
        ("coverage_gain_pct_points", pa.float64()),
        ("maximum_balance_error", pa.float64()),
        ("cut_sensitivity_max_coverage_delta_pct", pa.float64()),
        ("output_rows", pa.int32()),
        ("operating_periods", pa.int16()),
        ("segments_per_period", pa.int16()),
        ("closing_segment_structure_valid", pa.bool_()),
        ("negative_load_rows", pa.int32()),
        ("comparable_rows", pa.int32()),
        ("demand_without_departures_rows", pa.int32()),
        ("supply_without_mapped_demand_rows", pa.int32()),
        ("inactive_rows", pa.int32()),
        ("peak_period_code", pa.string()),
        ("peak_from_stop_id", pa.string()),
        ("peak_to_stop_id", pa.string()),
        ("peak_passenger_crossings_per_day", pa.float64()),
        ("peak_passengers_per_departure", pa.float64()),
        ("peak_estimated_load_factor_pct", pa.float64()),
        ("capacity_exceedance_periods", pa.int16()),
        ("capacity_monitor_periods", pa.int16()),
        ("human_review_required", pa.bool_()),
        ("automatic_network_rollout_allowed", pa.bool_()),
    ]
)


class CircularLoadPilotError(ValueError):
    """Indica que el piloto circular no puede ejecutarse o evaluarse."""


@dataclass(frozen=True)
class CircularLoadPilotResult:
    readiness_path: str
    output_path: str
    csv_path: str
    report_path: str
    period: str
    reference_date: str
    day_type: str
    requested_top_n: int
    selected_route_directions: int
    generated_profiles: int
    regenerated_profiles: int
    reused_fresh_profiles: int
    missing_profiles: int
    technically_validated_profiles: int
    technical_failures: int
    schedule_gap_review_profiles: int
    capacity_review_profiles: int
    capacity_monitor_profiles: int
    within_planning_threshold_profiles: int
    thresholds: dict[str, float]
    pilot_routes: list[dict[str, object]]
    overall_status: str
    execution_mode: str
    human_review_required: bool
    automatic_network_rollout_allowed: bool


def _round_optional(value: object, decimals: int = 4) -> float | None:
    if value is None or pd.isna(value):
        return None
    return round(float(value), decimals)


def _readiness_candidates(
    path: Path,
    top_n: int,
) -> tuple[pd.DataFrame, str, str, str]:
    if not path.exists():
        raise CircularLoadPilotError(
            f"No existe la cartera circular: {path}"
        )
    frame = pd.read_parquet(path)
    required = {
        "period",
        "reference_date",
        "day_type",
        "priority_rank",
        "route_id",
        "direction_id",
        "destination",
        "priority_tier",
        "readiness_status",
        "strict_od_trips_per_day",
        "recovered_od_trips_per_day",
        "human_review_required",
        "automatic_profile_generation_allowed",
    }
    missing = sorted(required - set(frame.columns))
    if missing:
        raise CircularLoadPilotError(
            "Faltan columnas en la cartera circular: "
            + ", ".join(missing)
        )
    periods = sorted(set(frame["period"].dropna().astype(str)))
    dates = sorted(set(frame["reference_date"].dropna().astype(str)))
    day_types = sorted(set(frame["day_type"].dropna().astype(str)))
    if len(periods) != 1 or len(dates) != 1 or len(day_types) != 1:
        raise CircularLoadPilotError(
            "La cartera debe contener período, fecha y tipo de día únicos."
        )
    unsafe = (
        ~frame["human_review_required"].fillna(False).astype(bool)
        | frame["automatic_profile_generation_allowed"]
        .fillna(True)
        .astype(bool)
    )
    if unsafe.any():
        raise CircularLoadPilotError(
            "La cartera no conserva los bloqueos de revisión humana."
        )
    ready = frame.loc[
        frame["readiness_status"].eq("READY")
        & frame["priority_rank"].notna()
    ].copy()
    ready["priority_rank"] = pd.to_numeric(
        ready["priority_rank"],
        errors="coerce",
    )
    ready = ready.dropna(subset=["priority_rank"]).sort_values(
        ["priority_rank", "route_id", "direction_id"],
        kind="stable",
    )
    if ready.empty:
        raise CircularLoadPilotError(
            "No hay candidatos READY con prioridad."
        )
    return (
        ready.head(top_n),
        periods[0],
        dates[0],
        day_types[0],
    )


def _profile_paths(
    processed_dir: Path,
    reports_dir: Path,
    *,
    period: str,
    day_type: str,
    route_id: str,
    direction_id: int,
) -> tuple[Path, Path]:
    period_token = period.replace("-", "_")
    day_token = day_type.lower()
    route_token = _safe_report_token(route_id)
    stem = (
        f"route_load_profile_{period_token}_{route_token}_"
        f"sentido_{direction_id}_circular_{day_token}"
    )
    return processed_dir / f"{stem}.parquet", reports_dir / f"{stem}.json"


def _is_fresh(outputs: list[Path], dependencies: list[Path]) -> bool:
    if not all(path.exists() for path in outputs):
        return False
    existing_dependencies = [
        path for path in dependencies if path.exists()
    ]
    if len(existing_dependencies) != len(dependencies):
        return False
    newest_dependency = max(
        path.stat().st_mtime for path in existing_dependencies
    )
    return min(path.stat().st_mtime for path in outputs) + 1 >= (
        newest_dependency
    )


def _diagnostic_count(frame: pd.DataFrame, status: str) -> int:
    return int(frame["diagnostic_status"].astype(str).eq(status).sum())


def _evaluate_profile(
    profile_path: Path,
    report_path: Path,
    *,
    candidate: object,
    period: str,
    reference_date: str,
    day_type: str,
    artifact_status: str,
    profile_fresh: bool,
) -> dict[str, object]:
    route_id = str(candidate.route_id)
    direction_id = int(candidate.direction_id)
    base = {
        "period": period,
        "reference_date": reference_date,
        "day_type": day_type,
        "pilot_rank": int(candidate.priority_rank),
        "route_id": route_id,
        "direction_id": direction_id,
        "destination": str(candidate.destination),
        "priority_tier": str(candidate.priority_tier),
        "profile_path": str(profile_path),
        "profile_report_path": str(report_path),
        "profile_artifact_status": artifact_status,
        "profile_fresh": profile_fresh,
        "human_review_required": True,
        "automatic_network_rollout_allowed": False,
    }
    if not profile_path.exists() or not report_path.exists():
        return {
            **base,
            "model_quality_status": "MISSING_PROFILE",
            "quality_issues": "MISSING_PROFILE_ARTIFACT",
            "operational_review_status": "NOT_EVALUATED",
            **{
                field.name: None
                for field in PILOT_SCHEMA
                if field.name not in base
                and field.name
                not in {
                    "model_quality_status",
                    "quality_issues",
                    "operational_review_status",
                }
            },
        }
    try:
        report = json.loads(report_path.read_text(encoding="utf-8"))
        profile = pd.read_parquet(profile_path)
    except (
        OSError,
        UnicodeError,
        json.JSONDecodeError,
        ValueError,
    ) as exc:
        return {
            **base,
            "model_quality_status": "INVALID_PROFILE",
            "quality_issues": f"UNREADABLE_PROFILE:{exc}",
            "operational_review_status": "NOT_EVALUATED",
            **{
                field.name: None
                for field in PILOT_SCHEMA
                if field.name not in base
                and field.name
                not in {
                    "model_quality_status",
                    "quality_issues",
                    "operational_review_status",
                }
            },
        }
    required_columns = {
        "route_id",
        "direction_id",
        "profile_model",
        "period_code",
        "segment_index",
        "sequence_stops",
        "closing_segment_included",
        "from_stop_id",
        "to_stop_id",
        "average_passenger_crossings_per_day",
        "estimated_passengers_per_departure",
        "estimated_load_factor_pct",
        "diagnostic_status",
    }
    missing_columns = sorted(required_columns - set(profile.columns))
    issues: list[str] = []
    if missing_columns:
        issues.append("MISSING_COLUMNS:" + "|".join(missing_columns))
        profile = profile.reindex(
            columns=sorted(required_columns | set(profile.columns))
        )

    homology = _round_optional(
        report.get("stop_homology_coverage_pct")
    )
    sequence_coverage = _round_optional(
        report.get("sequence_coverage_pct")
    )
    linear_coverage = _round_optional(
        report.get("linear_baseline_sequence_coverage_pct")
    )
    gain = _round_optional(report.get("coverage_gain_pct_points"))
    balance = _round_optional(
        report.get("maximum_balance_error"),
        10,
    )
    sensitivity = _round_optional(
        report.get("cut_sensitivity_max_coverage_delta_pct"),
        10,
    )
    checks = (
        (
            str(report.get("route_id")) == route_id,
            "REPORT_ROUTE_MISMATCH",
        ),
        (
            report.get("selected_direction_id") == direction_id,
            "REPORT_DIRECTION_MISMATCH",
        ),
        (
            str(report.get("profile_model")) == "CIRCULAR",
            "REPORT_MODEL_NOT_CIRCULAR",
        ),
        (
            homology is not None
            and homology >= MINIMUM_STOP_HOMOLOGY_COVERAGE_PCT,
            "LOW_STOP_HOMOLOGY",
        ),
        (
            sequence_coverage is not None
            and sequence_coverage
            >= MINIMUM_CIRCULAR_SEQUENCE_COVERAGE_PCT,
            "LOW_SEQUENCE_COVERAGE",
        ),
        (
            gain is not None
            and gain >= MINIMUM_COVERAGE_GAIN_PCT_POINTS,
            "LOW_CIRCULAR_GAIN",
        ),
        (
            balance is not None and abs(balance) <= MAXIMUM_BALANCE_ERROR,
            "BALANCE_ERROR",
        ),
        (
            sensitivity is not None
            and abs(sensitivity) <= MAXIMUM_CUT_SENSITIVITY_PCT,
            "CUT_SENSITIVITY",
        ),
        (profile_fresh, "STALE_PROFILE"),
    )
    issues.extend(issue for valid, issue in checks if not valid)

    if profile.empty:
        issues.append("EMPTY_PROFILE")
    direction_values = set(
        pd.to_numeric(
            profile.get("direction_id"),
            errors="coerce",
        ).dropna()
    )
    if direction_values != {direction_id}:
        issues.append("PROFILE_DIRECTION_MISMATCH")
    if set(profile.get("profile_model", pd.Series(dtype=str))) != {
        "CIRCULAR"
    }:
        issues.append("PROFILE_MODEL_NOT_CIRCULAR")
    closing_flags = (
        profile.get(
            "closing_segment_included",
            pd.Series(dtype=bool),
        )
        .fillna(False)
        .astype(bool)
    )
    period_sizes = profile.groupby("period_code").size()
    sequence_stops = pd.to_numeric(
        profile.get("sequence_stops"),
        errors="coerce",
    ).dropna()
    expected_segments = (
        None if sequence_stops.empty else int(sequence_stops.iloc[0])
    )
    closing_structure_valid = bool(
        not profile.empty
        and closing_flags.all()
        and expected_segments is not None
        and period_sizes.eq(expected_segments).all()
    )
    if not closing_structure_valid:
        issues.append("INVALID_CLOSING_SEGMENT_STRUCTURE")
    loads = pd.to_numeric(
        profile.get("average_passenger_crossings_per_day"),
        errors="coerce",
    )
    negative_load_rows = int(loads.lt(-MAXIMUM_BALANCE_ERROR).sum())
    if negative_load_rows:
        issues.append("NEGATIVE_LOADS")

    load_factors = pd.to_numeric(
        profile.get("estimated_load_factor_pct"),
        errors="coerce",
    )
    comparable = profile.loc[load_factors.notna()].copy()
    comparable["_load_factor"] = load_factors.loc[
        load_factors.notna()
    ]
    if comparable.empty:
        peak = None
        peak_load_factor = None
        peak_passengers_per_departure = None
        peak_load = None
        peak_period = None
        peak_from = None
        peak_to = None
    else:
        peak = comparable.sort_values(
            "_load_factor",
            ascending=False,
            kind="stable",
        ).iloc[0]
        peak_load_factor = _round_optional(peak["_load_factor"])
        peak_passengers_per_departure = _round_optional(
            peak["estimated_passengers_per_departure"]
        )
        peak_load = _round_optional(
            peak["average_passenger_crossings_per_day"]
        )
        peak_period = str(peak["period_code"])
        peak_from = str(peak["from_stop_id"])
        peak_to = str(peak["to_stop_id"])
    period_maxima = (
        comparable.groupby("period_code")["_load_factor"].max()
        if not comparable.empty
        else pd.Series(dtype=float)
    )
    exceedance_periods = int(
        period_maxima.gt(CAPACITY_REVIEW_THRESHOLD_PCT).sum()
    )
    monitor_periods = int(
        (
            period_maxima.ge(CAPACITY_MONITOR_THRESHOLD_PCT)
            & period_maxima.le(CAPACITY_REVIEW_THRESHOLD_PCT)
        ).sum()
    )
    demand_without_departures = _diagnostic_count(
        profile,
        "DEMAND_WITHOUT_SCHEDULED_DEPARTURES",
    )
    if demand_without_departures:
        operational_status = "REVIEW_SCHEDULE_GAP"
    elif exceedance_periods:
        operational_status = "REVIEW_CAPACITY_EXCEEDANCE"
    elif monitor_periods:
        operational_status = "MONITOR_CAPACITY"
    else:
        operational_status = "WITHIN_PLANNING_THRESHOLD"

    model_status = "PASS" if not issues else "FAIL"
    return {
        **base,
        "model_quality_status": model_status,
        "quality_issues": "|".join(issues),
        "operational_review_status": operational_status,
        "strict_od_trips_per_day": _round_optional(
            report.get("average_strict_passenger_trips")
        ),
        "mapped_od_trips_per_day": _round_optional(
            report.get("average_mapped_passenger_trips")
        ),
        "recovered_od_trips_per_day": _round_optional(
            report.get("average_recovered_passenger_trips")
        ),
        "stop_homology_coverage_pct": homology,
        "linear_sequence_coverage_pct": linear_coverage,
        "circular_sequence_coverage_pct": sequence_coverage,
        "coverage_gain_pct_points": gain,
        "maximum_balance_error": balance,
        "cut_sensitivity_max_coverage_delta_pct": sensitivity,
        "output_rows": int(len(profile)),
        "operating_periods": int(profile["period_code"].nunique()),
        "segments_per_period": expected_segments,
        "closing_segment_structure_valid": closing_structure_valid,
        "negative_load_rows": negative_load_rows,
        "comparable_rows": _diagnostic_count(profile, "COMPARABLE"),
        "demand_without_departures_rows": demand_without_departures,
        "supply_without_mapped_demand_rows": _diagnostic_count(
            profile,
            "SUPPLY_WITHOUT_MAPPED_PASSENGERS",
        ),
        "inactive_rows": _diagnostic_count(profile, "INACTIVE"),
        "peak_period_code": peak_period,
        "peak_from_stop_id": peak_from,
        "peak_to_stop_id": peak_to,
        "peak_passenger_crossings_per_day": peak_load,
        "peak_passengers_per_departure": peak_passengers_per_departure,
        "peak_estimated_load_factor_pct": peak_load_factor,
        "capacity_exceedance_periods": exceedance_periods,
        "capacity_monitor_periods": monitor_periods,
    }


def _pilot_routes(frame: pd.DataFrame) -> list[dict[str, object]]:
    return [
        {
            "pilot_rank": int(row.pilot_rank),
            "route_id": str(row.route_id),
            "direction_id": int(row.direction_id),
            "destination": str(row.destination),
            "model_quality_status": str(row.model_quality_status),
            "operational_review_status": str(
                row.operational_review_status
            ),
            "recovered_od_trips_per_day": _round_optional(
                row.recovered_od_trips_per_day
            ),
            "peak_period_code": (
                None
                if pd.isna(row.peak_period_code)
                else str(row.peak_period_code)
            ),
            "peak_from_stop_id": (
                None
                if pd.isna(row.peak_from_stop_id)
                else str(row.peak_from_stop_id)
            ),
            "peak_to_stop_id": (
                None
                if pd.isna(row.peak_to_stop_id)
                else str(row.peak_to_stop_id)
            ),
            "peak_estimated_load_factor_pct": _round_optional(
                row.peak_estimated_load_factor_pct
            ),
        }
        for row in frame.sort_values("pilot_rank").itertuples(index=False)
    ]


def run_circular_load_pilot(
    *,
    readiness_path: Path,
    processed_dir: Path,
    reports_dir: Path,
    top_n: int = 5,
    generate_profiles: bool = False,
    force: bool = False,
    expected_period: str | None = None,
    expected_reference_date: str | None = None,
    expected_day_type: str | None = None,
    od_path: Path | None = None,
    stop_crosswalk_path: Path | None = None,
    service_crosswalk_path: Path | None = None,
    supply_path: Path | None = None,
    trip_sequence_path: Path | None = None,
    route_catalog_path: Path | None = None,
    route_circularity_path: Path | None = None,
    historical_gtfs_dirs: list[Path] | None = None,
) -> CircularLoadPilotResult:
    """Genera por solicitud explícita y evalúa un piloto circular."""
    if top_n < 1 or top_n > 20:
        raise CircularLoadPilotError("top_n debe estar entre 1 y 20.")
    if force and not generate_profiles:
        raise CircularLoadPilotError(
            "force requiere generate_profiles=True."
        )
    candidates, period, reference_date, day_type = (
        _readiness_candidates(readiness_path, top_n)
    )
    expected_values = (
        ("period", period, expected_period),
        ("reference_date", reference_date, expected_reference_date),
        ("day_type", day_type, expected_day_type),
    )
    mismatches = []
    for field, actual, expected in expected_values:
        if expected is None:
            continue
        normalised_expected = str(expected).strip()
        if field == "day_type":
            normalised_expected = normalised_expected.upper()
        if actual != normalised_expected:
            mismatches.append(
                f"{field}={actual}; esperado={normalised_expected}"
            )
    if mismatches:
        raise CircularLoadPilotError(
            "La cartera no coincide con la solicitud: "
            + "; ".join(mismatches)
        )
    dependencies = [
        path
        for path in (
            od_path,
            stop_crosswalk_path,
            service_crosswalk_path,
            supply_path,
            trip_sequence_path,
            route_catalog_path,
            route_circularity_path,
            readiness_path,
        )
        if path is not None
    ]
    if generate_profiles:
        required_generation_paths = [
            path
            for path in (
                od_path,
                stop_crosswalk_path,
                service_crosswalk_path,
                supply_path,
                trip_sequence_path,
                route_catalog_path,
                route_circularity_path,
            )
            if path is not None
        ]
        if len(required_generation_paths) != 7 or not all(
            path.exists() for path in required_generation_paths
        ):
            raise CircularLoadPilotError(
                "Faltan dependencias para generar los perfiles."
            )

    rows: list[dict[str, object]] = []
    generated = 0
    regenerated = 0
    reused_fresh = 0
    for candidate in candidates.itertuples(index=False):
        route_id = str(candidate.route_id)
        direction_id = int(candidate.direction_id)
        profile_path, profile_report_path = _profile_paths(
            processed_dir,
            reports_dir,
            period=period,
            day_type=day_type,
            route_id=route_id,
            direction_id=direction_id,
        )
        fresh_before = _is_fresh(
            [profile_path, profile_report_path],
            dependencies,
        )
        existed_before = (
            profile_path.exists() and profile_report_path.exists()
        )
        should_generate = generate_profiles and (
            force or not fresh_before
        )
        if should_generate:
            build_route_load_profile(
                od_path=od_path,  # type: ignore[arg-type]
                stop_crosswalk_path=stop_crosswalk_path,  # type: ignore[arg-type]
                crosswalk_path=service_crosswalk_path,  # type: ignore[arg-type]
                supply_path=supply_path,  # type: ignore[arg-type]
                trip_sequence_path=trip_sequence_path,  # type: ignore[arg-type]
                route_catalog_path=route_catalog_path,  # type: ignore[arg-type]
                processed_dir=processed_dir,
                reports_dir=reports_dir,
                route_query=route_id,
                day_type=day_type,
                direction_id=direction_id,
                profile_model="CIRCULAR",
                route_circularity_path=route_circularity_path,
                historical_gtfs_dirs=historical_gtfs_dirs,
            )
            if existed_before:
                regenerated += 1
                artifact_status = "REGENERATED"
            else:
                generated += 1
                artifact_status = "GENERATED"
        elif fresh_before:
            reused_fresh += 1
            artifact_status = "REUSED_FRESH"
        elif existed_before:
            artifact_status = "STALE"
        else:
            artifact_status = "MISSING"
        fresh_after = _is_fresh(
            [profile_path, profile_report_path],
            dependencies,
        )
        rows.append(
            _evaluate_profile(
                profile_path,
                profile_report_path,
                candidate=candidate,
                period=period,
                reference_date=reference_date,
                day_type=day_type,
                artifact_status=artifact_status,
                profile_fresh=fresh_after,
            )
        )

    output = pd.DataFrame(rows)
    output = output[[field.name for field in PILOT_SCHEMA]]
    processed_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    date_token = reference_date.replace("-", "_")
    day_token = day_type.lower()
    stem = f"circular_load_pilot_{date_token}_{day_token}"
    output_path = processed_dir / f"{stem}.parquet"
    csv_path = reports_dir / f"{stem}.csv"
    report_path = reports_dir / f"{stem}.json"
    pq.write_table(
        pa.Table.from_pandas(
            output,
            schema=PILOT_SCHEMA,
            preserve_index=False,
            safe=True,
        ),
        output_path,
        compression="zstd",
    )
    output.to_csv(csv_path, index=False, encoding="utf-8-sig")

    missing_profiles = int(
        output["model_quality_status"].eq("MISSING_PROFILE").sum()
    )
    technical_passes = int(
        output["model_quality_status"].eq("PASS").sum()
    )
    technical_failures = int(len(output) - technical_passes)
    capacity_reviews = int(
        output["operational_review_status"]
        .eq("REVIEW_CAPACITY_EXCEEDANCE")
        .sum()
    )
    schedule_gap_reviews = int(
        output["operational_review_status"].eq("REVIEW_SCHEDULE_GAP").sum()
    )
    capacity_monitors = int(
        output["operational_review_status"].eq("MONITOR_CAPACITY").sum()
    )
    within_threshold = int(
        output["operational_review_status"]
        .eq("WITHIN_PLANNING_THRESHOLD")
        .sum()
    )
    thresholds = {
        "minimum_stop_homology_coverage_pct": (
            MINIMUM_STOP_HOMOLOGY_COVERAGE_PCT
        ),
        "minimum_circular_sequence_coverage_pct": (
            MINIMUM_CIRCULAR_SEQUENCE_COVERAGE_PCT
        ),
        "minimum_coverage_gain_pct_points": (
            MINIMUM_COVERAGE_GAIN_PCT_POINTS
        ),
        "maximum_balance_error": MAXIMUM_BALANCE_ERROR,
        "maximum_cut_sensitivity_pct": (
            MAXIMUM_CUT_SENSITIVITY_PCT
        ),
        "capacity_monitor_threshold_pct": (
            CAPACITY_MONITOR_THRESHOLD_PCT
        ),
        "capacity_review_threshold_pct": (
            CAPACITY_REVIEW_THRESHOLD_PCT
        ),
    }
    if missing_profiles:
        overall_status = "INCOMPLETE"
    elif technical_failures:
        overall_status = "TECHNICAL_VALIDATION_FAILED"
    else:
        overall_status = "TECHNICALLY_VALIDATED_FOR_HUMAN_REVIEW"
    result = CircularLoadPilotResult(
        readiness_path=str(readiness_path),
        output_path=str(output_path),
        csv_path=str(csv_path),
        report_path=str(report_path),
        period=period,
        reference_date=reference_date,
        day_type=day_type,
        requested_top_n=top_n,
        selected_route_directions=int(len(output)),
        generated_profiles=generated,
        regenerated_profiles=regenerated,
        reused_fresh_profiles=reused_fresh,
        missing_profiles=missing_profiles,
        technically_validated_profiles=technical_passes,
        technical_failures=technical_failures,
        schedule_gap_review_profiles=schedule_gap_reviews,
        capacity_review_profiles=capacity_reviews,
        capacity_monitor_profiles=capacity_monitors,
        within_planning_threshold_profiles=within_threshold,
        thresholds=thresholds,
        pilot_routes=_pilot_routes(output),
        overall_status=overall_status,
        execution_mode=(
            "EXPLICIT_GENERATION"
            if generate_profiles
            else "EVALUATE_EXISTING_ONLY"
        ),
        human_review_required=True,
        automatic_network_rollout_allowed=False,
    )
    report_path.write_text(
        json.dumps(asdict(result), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
