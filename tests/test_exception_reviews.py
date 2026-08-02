from __future__ import annotations

from pathlib import Path

import pandas as pd

from redopt.governance.exception_reviews import (
    prepare_exception_reviews,
    validate_exception_reviews,
)


def _case(
    case_id: str,
    *,
    priority: str,
    workstream: str,
    cause: str,
    periods: str,
    boardings: float,
    departures: float,
) -> dict[str, object]:
    return {
        "case_id": case_id,
        "period": "2026-04",
        "reference_date": "2026-04-13",
        "day_type": "LABORAL",
        "review_workstream": workstream,
        "exception_type": (
            "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
            if boardings
            else "SUPPLY_WITHOUT_OBSERVED_BOARDINGS"
        ),
        "probable_cause_code": cause,
        "evidence_level": "DIRECT_SIGNAL",
        "audit_priority": priority,
        "route_id": case_id,
        "direction_id": 0,
        "destination": f"Terminal {case_id}",
        "exception_periods": periods,
        "average_boardings": boardings,
        "scheduled_departures": departures,
        "impact_value": boardings if boardings else departures,
        "impact_unit": "AVERAGE_BOARDINGS" if boardings else "SCHEDULED_DEPARTURES",
        "recommended_action": "Revisar evidencia oficial.",
    }


def _write_cases(path: Path) -> Path:
    case_path = path / "cases.parquet"
    pd.DataFrame(
        [
            _case(
                "EXC-NIGHT",
                priority="HIGH",
                workstream="DEMAND_COVERAGE_REVIEW",
                cause="NO_OBSERVED_DEMAND_FOR_DIRECTION",
                periods="PRENOC1|NOC|PRENOC2",
                boardings=0.0,
                departures=15.0,
            ),
            _case(
                "EXC-DAY",
                priority="HIGH",
                workstream="DATA_INTEGRATION_REVIEW",
                cause="SERVICE_MAPPING_REVIEW_REQUIRED",
                periods="PMA|FPMA",
                boardings=250.0,
                departures=0.0,
            ),
            _case(
                "EXC-MEDIUM",
                priority="MEDIUM",
                workstream="TEMPORAL_ALIGNMENT_REVIEW",
                cause="PERIOD_SCHEDULE_MISMATCH",
                periods="PMA",
                boardings=50.0,
                departures=0.0,
            ),
        ]
    ).to_parquet(case_path, index=False)
    return case_path


def test_prepare_exception_reviews_builds_high_priority_human_queue(
    workspace_tmp_path: Path,
) -> None:
    case_path = _write_cases(workspace_tmp_path)
    review_path = workspace_tmp_path / "config" / "reviews.csv"

    result = prepare_exception_reviews(
        case_path=case_path,
        review_path=review_path,
        reports_dir=workspace_tmp_path / "reports",
    )
    reviews = pd.read_csv(review_path)

    assert result.active_case_rows == 2
    assert result.pending_rows == 2
    assert result.night_only_rows == 1
    assert result.day_or_mixed_rows == 1
    assert result.invalid_review_rows == 0
    assert result.status == "OPEN"
    assert set(reviews["case_id"]) == {"EXC-NIGHT", "EXC-DAY"}
    assert set(reviews["review_status"]) == {"PENDING"}
    assert not reviews["operational_action_allowed"].any()
    assert not reviews["automatic_action_allowed"].any()
    assert review_path.read_bytes().startswith(b"\xef\xbb\xbf")


def test_review_is_preserved_and_evidence_change_requires_revalidation(
    workspace_tmp_path: Path,
) -> None:
    case_path = _write_cases(workspace_tmp_path)
    review_path = workspace_tmp_path / "config" / "reviews.csv"
    reports_dir = workspace_tmp_path / "reports"
    prepare_exception_reviews(
        case_path=case_path,
        review_path=review_path,
        reports_dir=reports_dir,
    )
    reviews = pd.read_csv(review_path, dtype="string", keep_default_na=False)
    reviewed = reviews["case_id"].eq("EXC-DAY")
    reviews.loc[reviewed, "review_status"] = "RESOLVED"
    reviews.loc[reviewed, "resolution_code"] = "CROSSWALK_CORRECTED"
    reviews.loc[reviewed, "reviewer"] = "analista"
    reviews.loc[reviewed, "reviewed_at"] = "2026-08-01"
    reviews.loc[reviewed, "evidence_reference"] = "EVIDENCIA-1"
    reviews.loc[reviewed, "rationale"] = "Homologación corregida."
    reviews.to_csv(review_path, index=False, encoding="utf-8-sig")

    stable = prepare_exception_reviews(
        case_path=case_path,
        review_path=review_path,
        reports_dir=reports_dir,
    )
    assert stable.resolved_rows == 1
    assert stable.invalid_review_rows == 0

    cases = pd.read_parquet(case_path)
    cases.loc[cases["case_id"].eq("EXC-DAY"), "impact_value"] = 275.0
    cases.to_parquet(case_path, index=False)
    changed = prepare_exception_reviews(
        case_path=case_path,
        review_path=review_path,
        reports_dir=reports_dir,
    )
    updated = pd.read_csv(review_path)

    assert changed.status == "FAIL"
    assert changed.invalid_review_rows == 1
    assert updated.loc[
        updated["case_id"].eq("EXC-DAY"),
        "case_evidence_changed",
    ].iloc[0]


def test_validation_rejects_operational_or_automatic_action(
    workspace_tmp_path: Path,
) -> None:
    case_path = _write_cases(workspace_tmp_path)
    review_path = workspace_tmp_path / "reviews.csv"
    prepare_exception_reviews(
        case_path=case_path,
        review_path=review_path,
        reports_dir=workspace_tmp_path / "reports",
    )
    reviews = pd.read_csv(review_path)
    reviews.loc[0, "operational_action_allowed"] = True
    reviews.loc[1, "automatic_action_allowed"] = True

    errors = validate_exception_reviews(reviews)

    assert {
        error["field"] for error in errors
    } == {"operational_action_allowed", "automatic_action_allowed"}


def test_prepare_exception_reviews_handles_no_high_priority_cases(
    workspace_tmp_path: Path,
) -> None:
    case_path = workspace_tmp_path / "medium-cases.parquet"
    pd.DataFrame(
        [
            _case(
                "EXC-MEDIUM",
                priority="MEDIUM",
                workstream="TEMPORAL_ALIGNMENT_REVIEW",
                cause="PERIOD_SCHEDULE_MISMATCH",
                periods="PMA",
                boardings=50.0,
                departures=0.0,
            )
        ]
    ).to_parquet(case_path, index=False)

    result = prepare_exception_reviews(
        case_path=case_path,
        review_path=workspace_tmp_path / "reviews.csv",
        reports_dir=workspace_tmp_path / "reports",
    )

    assert result.active_case_rows == 0
    assert result.pending_rows == 0
    assert result.status == "COMPLETE"
