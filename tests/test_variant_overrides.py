from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.governance.variant_overrides import (
    VariantOverrideError,
    propose_variant_overrides,
)


def _decision(*, status: str, scope: str) -> dict[str, object]:
    reviewed = status != "PENDING"
    return {
        "decision_id": "VAR-TEST100",
        "period": "2026-04",
        "reference_date": "2026-04-13",
        "day_type": "LABORAL",
        "route_family": "100",
        "route_a": "100e",
        "route_b": "100v",
        "direction_id": 0,
        "destination_a": "Terminal A",
        "destination_b": "Terminal B",
        "ordered_stop_containment_pct": 85.0,
        "stop_jaccard_pct": 40.0,
        "operational_code_family_match": True,
        "same_business_unit": True,
        "demand_exception_route": "100e",
        "supply_exception_route": "100v",
        "complementary_periods": "FPMA|PMD",
        "complementary_average_boardings": 150.0,
        "complementary_scheduled_departures": 15.0,
        "relation_score": 82.0,
        "relation_level": "HIGH",
        "recommended_use": "REVIEW_VARIANT_CROSSWALK",
        "decision_status": status,
        "approved_scope": scope,
        "reviewer": "Analista" if reviewed else "",
        "reviewed_at": "2026-07-28" if reviewed else "",
        "valid_from": "2026-04-13" if status == "APPROVED" else "",
        "valid_to": "",
        "evidence_reference": "Informe 1" if reviewed else "",
        "rationale": "Relación operacional confirmada." if reviewed else "",
        "active_candidate": True,
        "candidate_evidence_changed": False,
        "automatic_reassignment_allowed": False,
    }


def _write_inputs(
    path: Path,
    *,
    status: str,
    scope: str,
) -> tuple[Path, Path, Path]:
    decision_path = path / "decisions.csv"
    pd.DataFrame([_decision(status=status, scope=scope)]).to_csv(
        decision_path,
        index=False,
        encoding="utf-8-sig",
    )
    crosswalk_path = path / "crosswalk.parquet"
    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "technical_service_code": "T100 E0 00I",
                "route_id": "100e",
                "direction_id": 0,
                "mapping_method": "PARAMETERS_EXACT",
                "matched_to_operations": True,
            },
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "technical_service_code": "T100 E1 00I",
                "route_id": "100e",
                "direction_id": 0,
                "mapping_method": "PARAMETERS_EXTENDED",
                "matched_to_operations": True,
            },
        ]
    ).to_parquet(crosswalk_path, index=False)
    kpi_path = path / "network.parquet"
    rows: list[dict[str, object]] = []
    for order, (period_code, boardings, departures, capacity) in enumerate(
        [
            ("FPMA", 100.0, 10.0, 1000.0),
            ("PMD", 50.0, 5.0, 500.0),
        ],
        start=5,
    ):
        rows.extend(
            [
                {
                    "period": "2026-04",
                    "reference_date": "2026-04-13",
                    "day_type": "LABORAL",
                    "route_id": "100e",
                    "direction_id": 0,
                    "destination": "Terminal A",
                    "period_code": period_code,
                    "period_order": order,
                    "start_time": "09:30",
                    "end_time": "12:29",
                    "scheduled_departures": 0.0,
                    "scheduled_capacity_places": 0.0,
                    "average_boardings": boardings,
                    "diagnostic_status": (
                        "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
                    ),
                },
                {
                    "period": "2026-04",
                    "reference_date": "2026-04-13",
                    "day_type": "LABORAL",
                    "route_id": "100v",
                    "direction_id": 0,
                    "destination": "Terminal B",
                    "period_code": period_code,
                    "period_order": order,
                    "start_time": "09:30",
                    "end_time": "12:29",
                    "scheduled_departures": departures,
                    "scheduled_capacity_places": capacity,
                    "average_boardings": 0.0,
                    "diagnostic_status": (
                        "SUPPLY_WITHOUT_OBSERVED_BOARDINGS"
                    ),
                },
            ]
        )
    pd.DataFrame(rows).to_parquet(kpi_path, index=False)
    return decision_path, crosswalk_path, kpi_path


def test_propose_variant_overrides_blocks_pending_decisions(
    workspace_tmp_path: Path,
) -> None:
    decision, crosswalk, kpis = _write_inputs(
        workspace_tmp_path,
        status="PENDING",
        scope="NONE",
    )

    result = propose_variant_overrides(
        decision_path=decision,
        crosswalk_path=crosswalk,
        network_kpi_path=kpis,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
    )

    assert result.status == "BLOCKED_PENDING_GOVERNANCE"
    assert result.pending_decisions == 1
    assert result.approved_override_decisions == 0
    assert result.proposal_rows == 0
    assert result.automatic_application_allowed is False
    proposals = pd.read_parquet(result.output_path)
    assert proposals.empty
    assert list(proposals.columns)


def test_propose_variant_overrides_simulates_period_impact(
    workspace_tmp_path: Path,
) -> None:
    decision, crosswalk, kpis = _write_inputs(
        workspace_tmp_path,
        status="APPROVED",
        scope="CROSSWALK_OVERRIDE_CANDIDATE",
    )

    result = propose_variant_overrides(
        decision_path=decision,
        crosswalk_path=crosswalk,
        network_kpi_path=kpis,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
    )

    assert result.status == "READY_FOR_REVIEW"
    assert result.applicable_override_decisions == 1
    assert result.proposal_rows == 2
    assert result.source_technical_service_codes == 2
    assert result.projected_average_boardings_transferred == 150.0
    assert result.projected_supply_without_demand_resolved_rows == 2
    assert result.maximum_projected_capacity_intensity_pct == 10.0

    proposals = pd.read_parquet(result.output_path)
    assert set(proposals["period_code"]) == {"FPMA", "PMD"}
    assert proposals["source_route_id"].eq("100e").all()
    assert proposals["proposed_route_id"].eq("100v").all()
    assert proposals["proposal_only"].all()
    assert not proposals["automatic_application_allowed"].any()
    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["automatic_application_allowed"] is False


def test_propose_variant_overrides_ignores_related_service_approval(
    workspace_tmp_path: Path,
) -> None:
    decision, crosswalk, kpis = _write_inputs(
        workspace_tmp_path,
        status="APPROVED",
        scope="RELATED_SERVICE_ONLY",
    )

    result = propose_variant_overrides(
        decision_path=decision,
        crosswalk_path=crosswalk,
        network_kpi_path=kpis,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
    )

    assert result.status == "NO_APPLICABLE_OVERRIDES"
    assert result.approved_related_service_decisions == 1
    assert result.approved_override_decisions == 0
    assert result.proposal_rows == 0


def test_propose_variant_overrides_excludes_non_applicable_validity(
    workspace_tmp_path: Path,
) -> None:
    decision, crosswalk, kpis = _write_inputs(
        workspace_tmp_path,
        status="APPROVED",
        scope="CROSSWALK_OVERRIDE_CANDIDATE",
    )
    decisions = pd.read_csv(
        decision,
        dtype="string",
        keep_default_na=False,
    )
    decisions.loc[0, "valid_from"] = "2026-05-01"
    decisions.to_csv(
        decision,
        index=False,
        encoding="utf-8-sig",
    )

    result = propose_variant_overrides(
        decision_path=decision,
        crosswalk_path=crosswalk,
        network_kpi_path=kpis,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
    )

    assert result.status == "NO_APPLICABLE_OVERRIDES"
    assert result.approved_override_decisions == 1
    assert result.applicable_override_decisions == 0
    assert result.expired_override_decisions == 1
    assert result.proposal_rows == 0


def test_propose_variant_overrides_rejects_invalid_governance(
    workspace_tmp_path: Path,
) -> None:
    decision, crosswalk, kpis = _write_inputs(
        workspace_tmp_path,
        status="APPROVED",
        scope="CROSSWALK_OVERRIDE_CANDIDATE",
    )
    decisions = pd.read_csv(
        decision,
        dtype="string",
        keep_default_na=False,
    )
    decisions.loc[0, "candidate_evidence_changed"] = "True"
    decisions.to_csv(
        decision,
        index=False,
        encoding="utf-8-sig",
    )

    with pytest.raises(
        VariantOverrideError,
        match="decisiones inválidas",
    ):
        propose_variant_overrides(
            decision_path=decision,
            crosswalk_path=crosswalk,
            network_kpi_path=kpis,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
        )


def test_propose_variant_overrides_rejects_changed_source_state(
    workspace_tmp_path: Path,
) -> None:
    decision, crosswalk, kpis = _write_inputs(
        workspace_tmp_path,
        status="APPROVED",
        scope="CROSSWALK_OVERRIDE_CANDIDATE",
    )
    network = pd.read_parquet(kpis)
    network.loc[
        network["route_id"].eq("100e"),
        "scheduled_departures",
    ] = 1.0
    network.to_parquet(kpis, index=False)

    with pytest.raises(
        VariantOverrideError,
        match="ya no representa demanda sin oferta",
    ):
        propose_variant_overrides(
            decision_path=decision,
            crosswalk_path=crosswalk,
            network_kpi_path=kpis,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
        )
