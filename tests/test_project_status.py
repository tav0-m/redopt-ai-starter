from __future__ import annotations

import json
from pathlib import Path

from redopt.validation.project_status import build_project_status


def _write_json(path: Path, payload: dict[str, object]) -> None:
    path.write_text(
        json.dumps(payload, ensure_ascii=False),
        encoding="utf-8",
    )


def _profile_uncertainty_payload(
    *,
    output_rows: int = 2,
) -> dict[str, object]:
    return {
        "service_dates": [
            "2026-04-13",
            "2026-04-14",
            "2026-04-15",
            "2026-04-16",
            "2026-04-17",
        ],
        "output_rows": output_rows,
        "sampling_uncertainty_method": "STUDENT_T_MEAN_CI_95",
        "sampling_uncertainty_nominal_coverage_pct": 95.0,
        "sampling_uncertainty_minimum_service_days": 5,
        "sampling_uncertainty_eligible_rows": output_rows,
        "sampling_uncertainty_estimated_rows": output_rows,
        "sampling_uncertainty_zero_variance_rows": 0,
        "sampling_uncertainty_insufficient_days_rows": 0,
        "sampling_uncertainty_no_mapped_passenger_rows": 0,
        "empirical_calibration_available": False,
    }


def _write_healthy_project(path: Path) -> tuple[Path, Path]:
    data_dir = path / "data"
    raw_gtfs = data_dir / "raw" / "gtfs"
    processed = data_dir / "processed"
    reports = path / "reports"
    config = path / "config"
    raw_gtfs.mkdir(parents=True)
    processed.mkdir(parents=True)
    reports.mkdir()
    config.mkdir()
    (config / "gtfs_snapshots.csv").write_text(
        "snapshot_id\nTEST\n",
        encoding="utf-8",
    )

    for filename in (
        "routes.txt",
        "trips.txt",
        "stops.txt",
        "stop_times.txt",
    ):
        (raw_gtfs / filename).write_text("test", encoding="utf-8")
    (raw_gtfs / "feed_info.txt").write_text(
        (
            "feed_version,feed_start_date,feed_end_date\n"
            "VTEST,20260321,20261231\n"
        ),
        encoding="utf-8",
    )

    for filename in (
        "route_catalog.csv",
        "route_direction_destinations.csv",
        "route_summary.csv",
        "trip_stop_sequence.parquet",
        "demand_boardings_2026_04.parquet",
        "stage_boardings_2026_04.parquet",
        "stage_od_2026_04.parquet",
        "stage_service_crosswalk_2026_04_13.parquet",
        "operational_supply_2026_04_13.parquet",
        "network_kpis_2026_04_2026_04_13_laboral.parquet",
    ):
        (processed / filename).write_bytes(b"test")
    (processed / "route_circularity.csv").write_text(
        (
            "route_id,direction_id,scheduled_trip_templates,"
            "circular_trip_templates,circularity_status,"
            "load_profile_model_status,"
            "automatic_profile_model_change_allowed\n"
            "R1,0,1,0,NON_CIRCULAR,LINEAR_MODEL_SUPPORTED,False\n"
        ),
        encoding="utf-8",
    )

    _write_json(
        reports / "data_quality_report.json",
        {
            "status": "passed",
            "critical_errors": [],
            "warnings": [],
        },
    )
    _write_json(
        reports / "demand_quality_report.json",
        {
            "period": "2026-04",
            "bus_demand_coverage_pct": 99.9,
        },
    )
    _write_json(
        reports / "stage_quality_report_2026_04.json",
        {
            "period": "2026-04",
            "sensitive_columns_persisted": [],
        },
    )
    _write_json(
        reports / "stage_od_quality_2026_04.json",
        {
            "period": "2026-04",
            "sensitive_columns_persisted": [],
            "strict_demand_coverage_pct": 93.0,
        },
    )
    _write_json(
        reports / "stage_service_crosswalk_2026_04_13.json",
        {
            "period": "2026-04",
            "reference_date": "2026-04-13",
            "operations_demand_coverage_pct": 99.0,
        },
    )
    _write_json(
        reports / "operational_supply_2026_04_13.json",
        {
            "reference_date": "2026-04-13",
            "maximum_departure_balance_error": 0.0,
        },
    )
    _write_json(
        reports / "network_kpis_2026_04_2026_04_13_laboral.json",
        {
            "period": "2026-04",
            "reference_date": "2026-04-13",
            "day_type": "LABORAL",
            "demand_mapping_coverage_pct": 99.0,
            "high_confidence_share_of_mapped_demand_pct": 98.0,
            "active_current_gtfs_direction_coverage_pct": 99.0,
            "service_dates": [
                "2026-04-13",
                "2026-04-14",
                "2026-04-15",
                "2026-04-16",
                "2026-04-17",
            ],
            "output_rows": 10,
            "sampling_uncertainty_method": "STUDENT_T_MEAN_CI_95",
            "sampling_uncertainty_nominal_coverage_pct": 95.0,
            "sampling_uncertainty_minimum_service_days": 5,
            "sampling_uncertainty_eligible_rows": 8,
            "sampling_uncertainty_estimated_rows": 7,
            "sampling_uncertainty_zero_variance_rows": 1,
            "sampling_uncertainty_insufficient_days_rows": 0,
            "sampling_uncertainty_no_observed_demand_rows": 2,
            "empirical_calibration_available": False,
            "demand_without_supply_rows": 0,
            "supply_without_observed_demand_rows": 0,
        },
    )
    return data_dir, reports


def test_project_status_passes_all_critical_controls(
    workspace_tmp_path: Path,
) -> None:
    data_dir, reports_dir = _write_healthy_project(
        workspace_tmp_path
    )

    result = build_project_status(
        project_root=workspace_tmp_path,
        data_dir=data_dir,
        reports_dir=reports_dir,
        period="2026-04",
        reference_date="2026-04-13",
        day_type="laboral",
    )

    assert result.failed_checks == 0
    assert result.passed_checks > 30
    assert Path(result.report_path).exists()
    assert not [
        check
        for check in result.checks
        if check["status"] == "FAIL"
    ]
    assert any(
        check["key"] == "gtfs.temporal_snapshot"
        and check["status"] == "PASS"
        for check in result.checks
    )


def test_project_status_fails_when_required_artifact_is_missing(
    workspace_tmp_path: Path,
) -> None:
    data_dir, reports_dir = _write_healthy_project(
        workspace_tmp_path
    )
    (
        data_dir
        / "processed"
        / "stage_od_2026_04.parquet"
    ).unlink()

    result = build_project_status(
        project_root=workspace_tmp_path,
        data_dir=data_dir,
        reports_dir=reports_dir,
        period="2026-04",
        reference_date="2026-04-13",
        day_type="LABORAL",
    )

    assert result.overall_status == "FAIL"
    assert result.failed_checks == 1
    failed_keys = {
        check["key"]
        for check in result.checks
        if check["status"] == "FAIL"
    }
    assert failed_keys == {"processed.od"}


def test_project_status_requires_network_uncertainty_contract(
    workspace_tmp_path: Path,
) -> None:
    data_dir, reports_dir = _write_healthy_project(workspace_tmp_path)
    report_path = (
        reports_dir / "network_kpis_2026_04_2026_04_13_laboral.json"
    )
    report = json.loads(report_path.read_text(encoding="utf-8"))
    report.pop("sampling_uncertainty_method")
    _write_json(report_path, report)

    result = build_project_status(
        project_root=workspace_tmp_path,
        data_dir=data_dir,
        reports_dir=reports_dir,
        period="2026-04",
        reference_date="2026-04-13",
        day_type="LABORAL",
    )

    checks = {check["key"]: check for check in result.checks}
    assert checks["model.network_sampling_uncertainty"]["status"] == "FAIL"


def test_project_status_warns_when_intervals_are_not_calibrated(
    workspace_tmp_path: Path,
) -> None:
    data_dir, reports_dir = _write_healthy_project(workspace_tmp_path)

    result = build_project_status(
        project_root=workspace_tmp_path,
        data_dir=data_dir,
        reports_dir=reports_dir,
        period="2026-04",
        reference_date="2026-04-13",
        day_type="LABORAL",
    )

    checks = {check["key"]: check for check in result.checks}
    assert (
        checks["model.network_uncertainty_calibration"]["status"]
        == "WARN"
    )


def test_project_status_warns_for_low_route_sequence_coverage(
    workspace_tmp_path: Path,
) -> None:
    data_dir, reports_dir = _write_healthy_project(
        workspace_tmp_path
    )
    processed = data_dir / "processed"
    profile_path = (
        processed
        / "route_load_profile_2026_04_B03_laboral.parquet"
    )
    profile_path.write_bytes(b"test")
    _write_json(
        reports_dir / "route_load_profile_2026_04_B03_laboral.json",
        {
            **_profile_uncertainty_payload(),
            "route_id": "B03",
            "profile_model": "LINEAR",
            "stop_homology_coverage_pct": 100.0,
            "sequence_coverage_pct": 75.6,
            "maximum_balance_error": 0.0,
        },
    )
    maps_dir = reports_dir / "maps"
    maps_dir.mkdir()
    (maps_dir / "route_B03_direction_0.html").write_text(
        "map",
        encoding="utf-8",
    )

    result = build_project_status(
        project_root=workspace_tmp_path,
        data_dir=data_dir,
        reports_dir=reports_dir,
        period="2026-04",
        reference_date="2026-04-13",
        day_type="LABORAL",
        profile_route="B03",
    )

    sequence_check = next(
        check
        for check in result.checks
        if check["key"] == "quality.sequence_coverage"
    )
    assert sequence_check["status"] == "WARN"
    assert result.failed_checks == 0


def test_project_status_validates_explicit_circular_profile(
    workspace_tmp_path: Path,
) -> None:
    data_dir, reports_dir = _write_healthy_project(
        workspace_tmp_path
    )
    processed = data_dir / "processed"
    (processed / "route_circularity.csv").write_text(
        (
            "route_id,direction_id,scheduled_trip_templates,"
            "circular_trip_templates,circularity_status,"
            "load_profile_model_status,"
            "automatic_profile_model_change_allowed\n"
            "B03,0,25,25,CONFIRMED_CIRCULAR,"
            "CIRCULAR_REVIEW_REQUIRED,False\n"
        ),
        encoding="utf-8",
    )
    (
        processed
        / (
            "route_load_profile_2026_04_B03_sentido_0_"
            "circular_laboral.parquet"
        )
    ).write_bytes(b"test")
    _write_json(
        reports_dir
        / (
            "route_load_profile_2026_04_B03_sentido_0_"
            "circular_laboral.json"
        ),
        {
            **_profile_uncertainty_payload(),
            "route_id": "B03",
            "profile_model": "CIRCULAR",
            "model_selection_method": "EXPLICIT_CIRCULAR",
            "stop_homology_coverage_pct": 100.0,
            "sequence_coverage_pct": 100.0,
            "maximum_balance_error": 0.0,
            "cut_sensitivity_max_coverage_delta_pct": 0.0,
            "coverage_gain_pct_points": 24.3673,
            "directions": [
                {
                    "direction_id": 0,
                    "profile_model": "CIRCULAR",
                    "circularity_status": "CONFIRMED_CIRCULAR",
                    "closing_segment_included": True,
                }
            ],
        },
    )
    maps_dir = reports_dir / "maps"
    maps_dir.mkdir()
    (maps_dir / "route_B03_direction_0.html").write_text(
        "map",
        encoding="utf-8",
    )

    result = build_project_status(
        project_root=workspace_tmp_path,
        data_dir=data_dir,
        reports_dir=reports_dir,
        period="2026-04",
        reference_date="2026-04-13",
        day_type="LABORAL",
        profile_route="B03",
        profile_direction=0,
        profile_model="CIRCULAR",
    )

    assert result.failed_checks == 0
    assert result.profile_model == "CIRCULAR"
    assert result.profile_direction == 0
    checks = {check["key"]: check for check in result.checks}
    assert checks["alignment.profile_model"]["status"] == "PASS"
    assert (
        checks["quality.circular_cut_sensitivity"]["status"]
        == "PASS"
    )
    assert checks["quality.circular_profile_gain"]["status"] == "PASS"
    assert (
        checks["safety.circular_profile_explicit"]["status"]
        == "PASS"
    )


def test_project_status_reconciles_circular_readiness_portfolio(
    workspace_tmp_path: Path,
) -> None:
    data_dir, reports_dir = _write_healthy_project(
        workspace_tmp_path
    )
    processed = data_dir / "processed"
    (processed / "route_circularity.csv").write_text(
        (
            "route_id,direction_id,scheduled_trip_templates,"
            "circular_trip_templates,circularity_status,"
            "load_profile_model_status,"
            "automatic_profile_model_change_allowed\n"
            "B03,0,25,25,CONFIRMED_CIRCULAR,"
            "CIRCULAR_REVIEW_REQUIRED,False\n"
        ),
        encoding="utf-8",
    )
    readiness_stem = "circular_load_readiness_2026_04_13_laboral"
    (processed / f"{readiness_stem}.parquet").write_bytes(b"test")
    (reports_dir / f"{readiness_stem}.csv").write_text(
        "route_id,readiness_status\nB03,READY\n",
        encoding="utf-8",
    )
    _write_json(
        reports_dir / f"{readiness_stem}.json",
        {
            "period": "2026-04",
            "reference_date": "2026-04-13",
            "day_type": "LABORAL",
            "confirmed_circular_route_directions": 1,
            "ready_route_directions": 1,
            "status_counts": {"READY": 1},
            "human_review_required": True,
            "automatic_profile_generation_allowed": False,
        },
    )
    pilot_stem = "circular_load_pilot_2026_04_13_laboral"
    (processed / f"{pilot_stem}.parquet").write_bytes(b"test")
    (reports_dir / f"{pilot_stem}.csv").write_text(
        "route_id,model_quality_status\nB03,PASS\n",
        encoding="utf-8",
    )
    _write_json(
        reports_dir / f"{pilot_stem}.json",
        {
            "period": "2026-04",
            "reference_date": "2026-04-13",
            "day_type": "LABORAL",
            "selected_route_directions": 1,
            "technically_validated_profiles": 1,
            "technical_failures": 0,
            "missing_profiles": 0,
            "schedule_gap_review_profiles": 0,
            "capacity_review_profiles": 1,
            "capacity_monitor_profiles": 0,
            "human_review_required": True,
            "automatic_network_rollout_allowed": False,
        },
    )
    capacity_stem = (
        "capacity_scenarios_2026_04_B03_sentido_0_circular_laboral"
    )
    capacity_profile = processed / "capacity_profile.parquet"
    capacity_output = processed / f"{capacity_stem}.parquet"
    capacity_csv = reports_dir / f"{capacity_stem}.csv"
    capacity_profile.write_bytes(b"profile")
    capacity_output.write_bytes(b"scenarios")
    capacity_csv.write_text("scenario\nbase\n", encoding="utf-8")
    _write_json(
        reports_dir / f"{capacity_stem}.json",
        {
            "profile_path": str(capacity_profile),
            "output_path": str(capacity_output),
            "csv_path": str(capacity_csv),
            "period": "2026-04",
            "reference_date": "2026-04-13",
            "day_type": "LABORAL",
            "target_load_factor_pct": 85.0,
            "scenario_rows": 15,
            "baseline_required_additional_departures": 3,
            "conservative_required_additional_departures": 4,
            "uncertainty_adjusted_baseline_required_additional_departures": 4,
            "uncertainty_adjusted_conservative_required_additional_departures": 5,
            "scenario_grid_covers_uncertainty_requirements": True,
            "sampling_uncertainty_method": "STUDENT_T_MEAN_CI_95",
            "peak_selection_method": "MAX_CI95_UPPER_LOAD_FACTOR",
            "empirical_calibration_available": False,
            "proposal_only": True,
            "human_review_required": True,
            "automatic_supply_change_allowed": False,
        },
    )
    feasibility_stem = (
        "capacity_feasibility_2026_04_B03_sentido_0_"
        "circular_laboral_demanda_0"
    )
    feasibility_supply = processed / "feasibility_supply.parquet"
    feasibility_trips = processed / "feasibility_trips.parquet"
    feasibility_circularity = processed / "feasibility_circularity.csv"
    feasibility_output = processed / f"{feasibility_stem}.parquet"
    feasibility_csv = reports_dir / f"{feasibility_stem}.csv"
    feasibility_supply.write_bytes(b"supply")
    feasibility_trips.write_bytes(b"trips")
    feasibility_circularity.write_text("circular", encoding="utf-8")
    feasibility_output.write_bytes(b"feasibility")
    feasibility_csv.write_text("period_code\nPMA\n", encoding="utf-8")
    _write_json(
        reports_dir / f"{feasibility_stem}.json",
        {
            "capacity_scenarios_path": str(capacity_output),
            "operational_supply_path": str(feasibility_supply),
            "trip_sequence_path": str(feasibility_trips),
            "route_circularity_path": str(feasibility_circularity),
            "output_path": str(feasibility_output),
            "csv_path": str(feasibility_csv),
            "period": "2026-04",
            "reference_date": "2026-04-13",
            "day_type": "LABORAL",
            "route_id": "B03",
            "direction_id": 0,
            "output_rows": 1,
            "affected_periods": 1,
            "total_required_additional_departures": 3,
            "total_mean_required_additional_departures": 2,
            "departure_requirement_basis": "CI95_UPPER_BOUND",
            "empirical_calibration_available": False,
            "calibration_status": "NOT_EMPIRICALLY_CALIBRATED",
            "maximum_estimated_additional_buses": 4,
            "runtime_fallback_periods": 0,
            "recovery_minutes": 10.0,
            "reserve_pct": 15.0,
            "overall_status": (
                "CONDITIONALLY_FEASIBLE_PENDING_TIMETABLE_VALIDATION"
            ),
            "missing_operational_inputs": [],
            "schedule_status": "SCHEDULE_VALIDATED",
            "proposal_only": True,
            "human_review_required": True,
            "automatic_supply_change_allowed": False,
        },
    )

    result = build_project_status(
        project_root=workspace_tmp_path,
        data_dir=data_dir,
        reports_dir=reports_dir,
        period="2026-04",
        reference_date="2026-04-13",
        day_type="LABORAL",
    )

    checks = {check["key"]: check for check in result.checks}
    assert result.failed_checks == 0
    assert checks["quality.circular_load_readiness"]["status"] == "PASS"
    assert (
        checks[
            "safety.circular_load_readiness_no_auto_generation"
        ]["status"]
        == "PASS"
    )
    assert checks["model.circular_routes_review"]["status"] == "PASS"
    assert checks["quality.circular_load_pilot"]["status"] == "PASS"
    assert checks["model.circular_load_pilot"]["status"] == "PASS"
    assert checks["operations.circular_load_pilot"]["status"] == "WARN"
    assert checks["quality.capacity_scenarios"]["status"] == "PASS"
    assert (
        checks["safety.capacity_scenarios_no_auto_supply_change"][
            "status"
        ]
        == "PASS"
    )
    assert checks["model.capacity_scenarios"]["status"] == "PASS"
    assert (
        checks["quality.capacity_operational_feasibility"]["status"]
        == "PASS"
    )
    assert (
        checks["safety.capacity_feasibility_no_auto_supply_change"][
            "status"
        ]
        == "PASS"
    )
    assert (
        checks["model.capacity_operational_feasibility"]["status"]
        == "PASS"
    )
    assert checks["operations.capacity_feasibility_inputs"]["status"] == (
        "PASS"
    )


def test_project_status_requires_audit_for_network_exceptions(
    workspace_tmp_path: Path,
) -> None:
    data_dir, reports_dir = _write_healthy_project(
        workspace_tmp_path
    )
    processed = data_dir / "processed"
    network_report_path = (
        reports_dir
        / "network_kpis_2026_04_2026_04_13_laboral.json"
    )
    network_report = json.loads(
        network_report_path.read_text(encoding="utf-8")
    )
    network_report["demand_without_supply_rows"] = 2
    network_report["supply_without_observed_demand_rows"] = 1
    _write_json(network_report_path, network_report)

    missing_audit = build_project_status(
        project_root=workspace_tmp_path,
        data_dir=data_dir,
        reports_dir=reports_dir,
        period="2026-04",
        reference_date="2026-04-13",
        day_type="LABORAL",
    )

    failed_keys = {
        check["key"]
        for check in missing_audit.checks
        if check["status"] == "FAIL"
    }
    assert {
        "processed.network_exceptions",
        "processed.network_exceptions_csv",
        "processed.network_exception_cases",
        "processed.network_exception_cases_csv",
        "report.network_exceptions",
    }.issubset(failed_keys)

    exception_stem = (
        "network_exceptions_2026_04_2026_04_13_laboral"
    )
    (processed / f"{exception_stem}.parquet").write_bytes(b"test")
    (processed / f"{exception_stem}.csv").write_text(
        "test",
        encoding="utf-8",
    )
    case_stem = (
        "network_exception_cases_2026_04_2026_04_13_laboral"
    )
    (processed / f"{case_stem}.parquet").write_bytes(b"test")
    (processed / f"{case_stem}.csv").write_text(
        "test",
        encoding="utf-8",
    )
    _write_json(
        reports_dir / f"{exception_stem}.json",
        {
            "period": "2026-04",
            "reference_date": "2026-04-13",
            "day_type": "LABORAL",
            "demand_without_supply_rows": 2,
            "supply_without_demand_rows": 1,
            "exception_rows": 3,
            "cause_summary": [{"probable_cause_code": "TEST"}],
            "exception_case_rows": 2,
            "case_priority_counts": {
                "HIGH": 1,
                "MEDIUM": 1,
                "LOW": 0,
            },
            "high_priority_case_rows": 1,
            "operational_decision_ready_rows": 0,
            "automatic_action_allowed": False,
        },
    )
    config_dir = workspace_tmp_path / "config"
    config_dir.mkdir(exist_ok=True)
    (config_dir / "network_exception_reviews.csv").write_text(
        "case_id,review_status\nEXC-TEST,PENDING\n",
        encoding="utf-8",
    )
    _write_json(
        reports_dir
        / "network_exception_reviews_2026_04_2026_04_13_laboral.json",
        {
            "period": "2026-04",
            "reference_date": "2026-04-13",
            "day_type": "LABORAL",
            "active_case_rows": 1,
            "night_only_rows": 0,
            "day_or_mixed_rows": 1,
            "invalid_review_rows": 0,
            "operational_action_allowed": False,
            "automatic_action_allowed": False,
        },
    )
    variant_stem = (
        "route_variant_candidates_2026_04_2026_04_13_laboral"
    )
    (processed / f"{variant_stem}.parquet").write_bytes(b"test")
    (processed / f"{variant_stem}.csv").write_text(
        "test",
        encoding="utf-8",
    )
    _write_json(
        reports_dir / f"{variant_stem}.json",
        {
            "period": "2026-04",
            "reference_date": "2026-04-13",
            "day_type": "LABORAL",
            "automatic_reassignment_allowed": False,
            "candidate_rows": 2,
        },
    )
    (
        config_dir / "route_variant_decisions.csv"
    ).write_text("decision_id\nVAR-TEST\n", encoding="utf-8")
    (
        config_dir / "variant_evidence_sources.csv"
    ).write_text("source_id\nSOURCE-TEST\n", encoding="utf-8")
    _write_json(
        reports_dir
        / "route_variant_decisions_2026_04_2026_04_13_laboral.json",
        {
            "period": "2026-04",
            "reference_date": "2026-04-13",
            "day_type": "LABORAL",
            "automatic_reassignment_allowed": False,
            "invalid_decision_rows": 0,
            "pending_rows": 0,
            "needs_evidence_rows": 0,
            "evidence_changed_rows": 0,
        },
    )
    evidence_stem = (
        "route_variant_evidence_2026_04_2026_04_13_laboral"
    )
    (processed / f"{evidence_stem}.parquet").write_bytes(b"test")
    (processed / f"{evidence_stem}.csv").write_text(
        "decision_id\nVAR-TEST\n",
        encoding="utf-8",
    )
    _write_json(
        reports_dir / f"{evidence_stem}.json",
        {
            "period": "2026-04",
            "reference_date": "2026-04-13",
            "day_type": "LABORAL",
            "automatic_decision_allowed": False,
            "decision_rows": 1,
            "ready_for_human_review_rows": 0,
            "needs_evidence_rows": 1,
            "gtfs_temporal_gap_days": 82,
            "overall_status": "NEEDS_EVIDENCE",
        },
    )
    request_stem = (
        "variant_evidence_requests_2026_04_2026_04_13_laboral"
    )
    (processed / f"{request_stem}.parquet").write_bytes(b"test")
    (processed / f"{request_stem}.csv").write_text(
        "request_id\nREQ-TEST\n",
        encoding="utf-8",
    )
    _write_json(
        reports_dir / f"{request_stem}.json",
        {
            "period": "2026-04",
            "reference_date": "2026-04-13",
            "day_type": "LABORAL",
            "evidence_rows": 1,
            "needs_evidence_rows": 1,
            "request_rows": 1,
            "open_request_rows": 1,
            "blocked_decision_rows": 1,
            "high_priority_requests": 1,
            "medium_priority_requests": 0,
            "status": "OPEN_REQUESTS",
            "human_review_required": True,
            "automatic_decision_allowed": False,
        },
    )
    override_stem = (
        "route_variant_override_proposals_"
        "2026_04_2026_04_13_laboral"
    )
    (processed / f"{override_stem}.parquet").write_bytes(b"test")
    (processed / f"{override_stem}.csv").write_text(
        "proposal_id\n",
        encoding="utf-8",
    )
    _write_json(
        reports_dir / f"{override_stem}.json",
        {
            "period": "2026-04",
            "reference_date": "2026-04-13",
            "day_type": "LABORAL",
            "proposal_only": True,
            "automatic_application_allowed": False,
            "status": "BLOCKED_PENDING_GOVERNANCE",
            "proposal_rows": 0,
            "applicable_override_decisions": 0,
        },
    )

    audited = build_project_status(
        project_root=workspace_tmp_path,
        data_dir=data_dir,
        reports_dir=reports_dir,
        period="2026-04",
        reference_date="2026-04-13",
        day_type="LABORAL",
    )

    assert audited.failed_checks == 0
    audit_checks = {
        check["key"]: check["status"]
        for check in audited.checks
        if any(
            token in str(check["key"])
            for token in (
                "exceptions",
                "exception_review",
                "variants",
                "variant_candidates",
                "variant_decisions",
                "variant_evidence",
                "variant_evidence_requests",
                "variant_overrides",
                "variant_override_proposals",
            )
        )
    }
    assert audit_checks["alignment.exceptions_total_rows"] == "PASS"
    assert audit_checks["quality.exceptions_causes"] == "PASS"
    assert (
        audit_checks["governance.network_exception_review_coverage"]
        == "PASS"
    )
    assert (
        audit_checks["safety.variants_no_automatic_reassignment"]
        == "PASS"
    )
    assert (
        audit_checks["quality.variant_evidence_requests"]
        == "PASS"
    )
