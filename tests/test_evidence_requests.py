from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.governance.evidence_requests import (
    EvidenceRequestError,
    prepare_evidence_requests,
)


def _evidence_row(
    decision_id: str,
    *,
    blockers: str,
    readiness: str = "NEEDS_EVIDENCE",
) -> dict[str, object]:
    return {
        "decision_id": decision_id,
        "period": "2026-04",
        "reference_date": "2026-04-13",
        "day_type": "LABORAL",
        "route_family": "506",
        "source_route_id": "506e",
        "target_route_id": "506v",
        "direction_id": 0,
        "source_destination": "Peñalolén",
        "target_destination": "Peñalolén",
        "complementary_periods": "FPMA|PMD",
        "demand_matched_ts_codes": "1506e|506e",
        "source_business_units": "15",
        "target_business_units": "5",
        "confirmed_average_boardings_without_supply": 4959.2213,
        "confirmed_target_scheduled_departures": 47.0,
        "official_source_ids": "SOURCE-1|SOURCE-2|SOURCE-3",
        "evidence_blockers": blockers,
        "evidence_readiness": readiness,
        "required_next_evidence": "Confirmación oficial.",
        "automatic_decision_allowed": False,
    }


def test_prepare_evidence_requests_groups_related_blockers(
    workspace_tmp_path: Path,
) -> None:
    evidence_path = workspace_tmp_path / "evidence.parquet"
    pd.DataFrame(
        [
            _evidence_row(
                "VAR-506-0",
                blockers=(
                    "DISTINCT_OFFICIAL_TECHNICAL_SERVICES|"
                    "DEMAND_CODES_SUPPORT_SOURCE_NOT_TARGET|"
                    "BUSINESS_UNIT_MISMATCH"
                ),
            ),
            _evidence_row(
                "VAR-READY",
                blockers="",
                readiness="READY_FOR_HUMAN_REVIEW",
            ),
        ]
    ).to_parquet(evidence_path, index=False)

    result = prepare_evidence_requests(
        evidence_path=evidence_path,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
    )

    assert result.evidence_rows == 2
    assert result.needs_evidence_rows == 1
    assert result.request_rows == 2
    assert result.open_request_rows == 2
    assert result.blocked_decision_rows == 1
    assert result.high_priority_requests == 1
    assert result.medium_priority_requests == 1
    assert result.unique_impacted_average_boardings == 4959.2213
    assert result.unique_impacted_scheduled_departures == 47.0
    assert result.status == "OPEN_REQUESTS"
    assert result.human_review_required is True
    assert result.automatic_decision_allowed is False

    requests = pd.read_parquet(result.output_path)
    assert requests["request_id"].is_unique
    assert set(requests["request_type"]) == {
        "TECHNICAL_SERVICE_ATTRIBUTION",
        "BUSINESS_UNIT_RELATION",
    }
    technical = requests.loc[
        requests["request_type"].eq(
            "TECHNICAL_SERVICE_ATTRIBUTION"
        )
    ].iloc[0]
    assert technical["blocker_count"] == 2
    assert technical["request_priority"] == "HIGH"
    assert technical["evidence_owner"] == "DTPM_AFC"
    assert bool(technical["human_review_required"])
    assert not bool(technical["automatic_decision_allowed"])

    csv_bytes = Path(result.csv_path).read_bytes()
    assert csv_bytes.startswith(b"\xef\xbb\xbf")
    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["request_rows"] == 2
    assert report["automatic_decision_allowed"] is False


def test_prepare_evidence_requests_rejects_unknown_blocker(
    workspace_tmp_path: Path,
) -> None:
    evidence_path = workspace_tmp_path / "evidence.parquet"
    pd.DataFrame(
        [_evidence_row("VAR-UNKNOWN", blockers="UNKNOWN_BLOCKER")]
    ).to_parquet(evidence_path, index=False)

    with pytest.raises(
        EvidenceRequestError,
        match="bloqueadores desconocidos",
    ):
        prepare_evidence_requests(
            evidence_path=evidence_path,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
        )


def test_prepare_evidence_requests_writes_empty_safe_queue(
    workspace_tmp_path: Path,
) -> None:
    evidence_path = workspace_tmp_path / "evidence.parquet"
    pd.DataFrame(
        [
            _evidence_row(
                "VAR-READY",
                blockers="",
                readiness="READY_FOR_HUMAN_REVIEW",
            )
        ]
    ).to_parquet(evidence_path, index=False)

    result = prepare_evidence_requests(
        evidence_path=evidence_path,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
    )

    assert result.needs_evidence_rows == 0
    assert result.request_rows == 0
    assert result.status == "NO_OPEN_REQUESTS"
    assert result.human_review_required is False
    assert pd.read_parquet(result.output_path).empty


def test_prepare_evidence_requests_rejects_automatic_decision(
    workspace_tmp_path: Path,
) -> None:
    evidence_path = workspace_tmp_path / "evidence.parquet"
    row = _evidence_row(
        "VAR-UNSAFE",
        blockers="DISTINCT_OFFICIAL_TECHNICAL_SERVICES",
    )
    row["automatic_decision_allowed"] = True
    pd.DataFrame([row]).to_parquet(evidence_path, index=False)

    with pytest.raises(
        EvidenceRequestError,
        match="decisiones automáticas",
    ):
        prepare_evidence_requests(
            evidence_path=evidence_path,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
        )
