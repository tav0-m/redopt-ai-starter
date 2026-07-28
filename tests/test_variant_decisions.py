from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.governance.variant_decisions import (
    VariantDecisionError,
    prepare_variant_decisions,
)


def _candidate(
    route_a: str,
    route_b: str,
    direction_id: int,
    *,
    recommended_use: str,
    score: float,
) -> dict[str, object]:
    return {
        "period": "2026-04",
        "reference_date": "2026-04-13",
        "day_type": "LABORAL",
        "route_family": "100",
        "route_a": route_a,
        "route_b": route_b,
        "direction_id": direction_id,
        "destination_a": "Terminal A",
        "destination_b": "Terminal B",
        "ordered_stop_containment_pct": 85.0,
        "stop_jaccard_pct": 40.0,
        "operational_code_family_match": True,
        "same_business_unit": True,
        "demand_exception_route": route_a,
        "supply_exception_route": route_b,
        "complementary_periods": "PMA|FPMA",
        "complementary_average_boardings": 120.0,
        "complementary_scheduled_departures": 15.0,
        "relation_score": score,
        "relation_level": "HIGH",
        "recommended_use": recommended_use,
    }


def _write_candidates(path: Path) -> Path:
    candidate_path = path / "candidates.parquet"
    pd.DataFrame(
        [
            _candidate(
                "100e",
                "100v",
                0,
                recommended_use="REVIEW_VARIANT_CROSSWALK",
                score=82.0,
            ),
            _candidate(
                "100",
                "100e",
                0,
                recommended_use="CATALOG_RELATED_SERVICE",
                score=78.0,
            ),
        ]
    ).to_parquet(candidate_path, index=False)
    return candidate_path


def test_prepare_variant_decisions_creates_stable_pending_template(
    workspace_tmp_path: Path,
) -> None:
    candidate_path = _write_candidates(workspace_tmp_path)
    decision_path = workspace_tmp_path / "config" / "decisions.csv"
    reports_dir = workspace_tmp_path / "reports"

    first = prepare_variant_decisions(
        candidate_path=candidate_path,
        decision_path=decision_path,
        reports_dir=reports_dir,
    )
    first_bytes = decision_path.read_bytes()
    second = prepare_variant_decisions(
        candidate_path=candidate_path,
        decision_path=decision_path,
        reports_dir=reports_dir,
    )

    assert first.overall_status == "PENDING"
    assert first.active_candidate_rows == 1
    assert first.pending_rows == 1
    assert first.invalid_decision_rows == 0
    assert second.decision_path == first.decision_path
    assert decision_path.read_bytes() == first_bytes

    decisions = pd.read_csv(
        decision_path,
        dtype="string",
        keep_default_na=False,
    )
    assert len(decisions) == 1
    assert decisions.iloc[0]["decision_id"].startswith("VAR-")
    assert decisions.iloc[0]["decision_status"] == "PENDING"
    assert decisions.iloc[0]["approved_scope"] == "NONE"
    assert (
        decisions.iloc[0]["automatic_reassignment_allowed"]
        == "False"
    )
    report = json.loads(
        Path(first.report_path).read_text(encoding="utf-8")
    )
    assert report["automatic_reassignment_allowed"] is False


def test_prepare_variant_decisions_validates_review_and_evidence_changes(
    workspace_tmp_path: Path,
) -> None:
    candidate_path = _write_candidates(workspace_tmp_path)
    decision_path = workspace_tmp_path / "config" / "decisions.csv"
    reports_dir = workspace_tmp_path / "reports"
    prepare_variant_decisions(
        candidate_path=candidate_path,
        decision_path=decision_path,
        reports_dir=reports_dir,
    )
    decisions = pd.read_csv(
        decision_path,
        dtype="string",
        keep_default_na=False,
    )
    decisions.loc[0, "decision_status"] = "APPROVED"
    decisions.loc[0, "approved_scope"] = "RELATED_SERVICE_ONLY"
    decisions.loc[0, "reviewer"] = "Analista"
    decisions.loc[0, "reviewed_at"] = "2026-07-28"
    decisions.loc[0, "valid_from"] = "2026-04-13"
    decisions.loc[0, "evidence_reference"] = "Informe operacional 1"
    decisions.loc[0, "rationale"] = "Comparte trazado y código."
    decisions.to_csv(
        decision_path,
        index=False,
        encoding="utf-8-sig",
    )

    approved = prepare_variant_decisions(
        candidate_path=candidate_path,
        decision_path=decision_path,
        reports_dir=reports_dir,
    )

    assert approved.overall_status == "READY"
    assert approved.approved_rows == 1
    assert approved.invalid_decision_rows == 0

    candidates = pd.read_parquet(candidate_path)
    candidates.loc[
        candidates["recommended_use"].eq(
            "REVIEW_VARIANT_CROSSWALK"
        ),
        "relation_score",
    ] = 70.0
    candidates.to_parquet(candidate_path, index=False)
    changed = prepare_variant_decisions(
        candidate_path=candidate_path,
        decision_path=decision_path,
        reports_dir=reports_dir,
    )

    assert changed.overall_status == "FAIL"
    assert changed.evidence_changed_rows == 1
    assert changed.invalid_decision_rows == 1
    assert any(
        error["field"] == "candidate_evidence_changed"
        for error in changed.validation_errors
    )


def test_prepare_variant_decisions_rejects_incomplete_approval(
    workspace_tmp_path: Path,
) -> None:
    candidate_path = _write_candidates(workspace_tmp_path)
    decision_path = workspace_tmp_path / "decisions.csv"
    reports_dir = workspace_tmp_path / "reports"
    prepare_variant_decisions(
        candidate_path=candidate_path,
        decision_path=decision_path,
        reports_dir=reports_dir,
    )
    decisions = pd.read_csv(
        decision_path,
        dtype="string",
        keep_default_na=False,
    )
    decisions.loc[0, "decision_status"] = "APPROVED"
    decisions.to_csv(
        decision_path,
        index=False,
        encoding="utf-8-sig",
    )

    result = prepare_variant_decisions(
        candidate_path=candidate_path,
        decision_path=decision_path,
        reports_dir=reports_dir,
    )

    assert result.overall_status == "FAIL"
    assert result.invalid_decision_rows == 1
    invalid_fields = {
        error["field"] for error in result.validation_errors
    }
    assert {
        "approved_scope",
        "reviewer",
        "reviewed_at",
        "valid_from",
        "evidence_reference",
        "rationale",
    }.issubset(invalid_fields)


def test_prepare_variant_decisions_invalidates_needs_evidence_after_change(
    workspace_tmp_path: Path,
) -> None:
    candidate_path = _write_candidates(workspace_tmp_path)
    decision_path = workspace_tmp_path / "decisions.csv"
    reports_dir = workspace_tmp_path / "reports"
    prepare_variant_decisions(
        candidate_path=candidate_path,
        decision_path=decision_path,
        reports_dir=reports_dir,
    )
    decisions = pd.read_csv(
        decision_path,
        dtype="string",
        keep_default_na=False,
    )
    decisions.loc[0, "decision_status"] = "NEEDS_EVIDENCE"
    decisions.loc[0, "reviewer"] = "Analista"
    decisions.loc[0, "reviewed_at"] = "2026-07-28"
    decisions.loc[0, "evidence_reference"] = "Revisión preliminar"
    decisions.loc[0, "rationale"] = "Falta evidencia operacional."
    decisions.to_csv(
        decision_path,
        index=False,
        encoding="utf-8-sig",
    )
    reviewed = prepare_variant_decisions(
        candidate_path=candidate_path,
        decision_path=decision_path,
        reports_dir=reports_dir,
    )
    assert reviewed.overall_status == "PENDING"
    assert reviewed.invalid_decision_rows == 0

    candidates = pd.read_parquet(candidate_path)
    candidates.loc[
        candidates["recommended_use"].eq(
            "REVIEW_VARIANT_CROSSWALK"
        ),
        "destination_b",
    ] = "Terminal C"
    candidates.to_parquet(candidate_path, index=False)
    changed = prepare_variant_decisions(
        candidate_path=candidate_path,
        decision_path=decision_path,
        reports_dir=reports_dir,
    )

    assert changed.overall_status == "FAIL"
    assert changed.evidence_changed_rows == 1
    assert changed.invalid_decision_rows == 1


def test_prepare_variant_decisions_requires_candidates(
    workspace_tmp_path: Path,
) -> None:
    with pytest.raises(VariantDecisionError, match="No existe"):
        prepare_variant_decisions(
            candidate_path=workspace_tmp_path / "missing.parquet",
            decision_path=workspace_tmp_path / "decisions.csv",
            reports_dir=workspace_tmp_path / "reports",
        )
