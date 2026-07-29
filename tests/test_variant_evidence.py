from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from redopt.governance.variant_evidence import (
    VariantEvidenceError,
    audit_variant_evidence,
)


def _decision() -> dict[str, object]:
    return {
        "decision_id": "VAR-EVIDENCE",
        "period": "2026-04",
        "reference_date": "2026-04-13",
        "day_type": "LABORAL",
        "route_family": "100",
        "route_a": "100e",
        "route_b": "100v",
        "direction_id": 0,
        "destination_a": "Terminal",
        "destination_b": "Terminal",
        "ordered_stop_containment_pct": 90.0,
        "stop_jaccard_pct": 50.0,
        "operational_code_family_match": True,
        "same_business_unit": True,
        "demand_exception_route": "100e",
        "supply_exception_route": "100v",
        "complementary_periods": "FPMA|PMD",
        "complementary_average_boardings": 150.0,
        "complementary_scheduled_departures": 15.0,
        "relation_score": 85.0,
        "relation_level": "HIGH",
        "recommended_use": "REVIEW_VARIANT_CROSSWALK",
        "decision_status": "PENDING",
        "approved_scope": "NONE",
        "reviewer": "",
        "reviewed_at": "",
        "valid_from": "",
        "valid_to": "",
        "evidence_reference": "",
        "rationale": "",
        "active_candidate": True,
        "candidate_evidence_changed": False,
        "automatic_reassignment_allowed": False,
    }


def _write_inputs(
    path: Path,
    *,
    aligned_feed: bool,
    common_technical_service: bool,
) -> dict[str, Path]:
    decision_path = path / "decisions.csv"
    pd.DataFrame([_decision()]).to_csv(
        decision_path,
        index=False,
        encoding="utf-8-sig",
    )
    source_ts = "100v" if common_technical_service else "100e"
    target_ts = "100v"
    crosswalk_path = path / "crosswalk.parquet"
    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "matched_ts_code": source_ts,
                "route_id": "100e",
                "direction_id": 0,
                "matched_to_operations": True,
            }
        ]
    ).to_parquet(crosswalk_path, index=False)

    supply_rows: list[dict[str, object]] = []
    kpi_rows: list[dict[str, object]] = []
    for period_code, boardings, departures in (
        ("FPMA", 100.0, 10.0),
        ("PMD", 50.0, 5.0),
    ):
        for route_id, ts_code, business_unit in (
            ("100e", source_ts, "1"),
            ("100v", target_ts, "1"),
        ):
            supply_rows.append(
                {
                    "reference_date": "2026-04-13",
                    "snapshot_valid_from": "2026-04-01",
                    "snapshot_valid_to": "2026-04-30",
                    "business_unit": business_unit,
                    "ts_code": ts_code,
                    "route_id": route_id,
                    "direction_id": 0,
                    "day_type": "LABORAL",
                    "period_code": period_code,
                    "scheduled_departures": (
                        0.0 if route_id == "100e" else departures
                    ),
                }
            )
        kpi_rows.extend(
            [
                {
                    "period": "2026-04",
                    "reference_date": "2026-04-13",
                    "day_type": "LABORAL",
                    "route_id": "100e",
                    "direction_id": 0,
                    "period_code": period_code,
                    "average_boardings": boardings,
                    "scheduled_departures": 0.0,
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
                    "period_code": period_code,
                    "average_boardings": 0.0,
                    "scheduled_departures": departures,
                    "diagnostic_status": (
                        "SUPPLY_WITHOUT_OBSERVED_BOARDINGS"
                    ),
                },
            ]
        )
    supply_path = path / "supply.parquet"
    pd.DataFrame(supply_rows).to_parquet(supply_path, index=False)
    kpi_path = path / "kpis.parquet"
    pd.DataFrame(kpi_rows).to_parquet(kpi_path, index=False)

    feed_path = path / "feed_info.txt"
    feed_dates = (
        ("20260401", "20260430")
        if aligned_feed
        else ("20260704", "20261231")
    )
    pd.DataFrame(
        [
            {
                "feed_start_date": feed_dates[0],
                "feed_end_date": feed_dates[1],
                "feed_version": "TEST",
            }
        ]
    ).to_csv(feed_path, index=False)

    sources_path = path / "sources.csv"
    pd.DataFrame(
        [
            {
                "source_id": f"SOURCE-{index}",
                "route_family": family,
                "publisher": "DTPM",
                "source_type": "MACHINE_DATA",
                "url": (
                    "https://www.dtpm.cl/descargas/test/source"
                    f"{index}.zip"
                ),
                "source_date": "2026-04-01",
                "observed_at": "2026-07-28",
                "temporal_scope": "Prueba",
                "supports": "Prueba",
            }
            for index, family in enumerate(
                ["ALL", "ALL", "100"],
                start=1,
            )
        ]
    ).to_csv(sources_path, index=False)
    return {
        "decision_path": decision_path,
        "crosswalk_path": crosswalk_path,
        "supply_path": supply_path,
        "network_kpi_path": kpi_path,
        "gtfs_feed_info_path": feed_path,
        "source_registry_path": sources_path,
    }


def test_audit_variant_evidence_recommends_more_evidence(
    workspace_tmp_path: Path,
) -> None:
    inputs = _write_inputs(
        workspace_tmp_path,
        aligned_feed=False,
        common_technical_service=False,
    )
    decision_bytes = inputs["decision_path"].read_bytes()

    result = audit_variant_evidence(
        **inputs,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
    )

    assert result.overall_status == "NEEDS_EVIDENCE"
    assert result.needs_evidence_rows == 1
    assert result.ready_for_human_review_rows == 0
    assert result.gtfs_feed_covers_reference_date is False
    assert result.gtfs_feed_start_date == "2026-07-04"
    assert result.gtfs_feed_end_date == "2026-12-31"
    assert result.gtfs_temporal_gap_days == 82
    assert result.automatic_decision_allowed is False
    assert inputs["decision_path"].read_bytes() == decision_bytes

    evidence = pd.read_parquet(result.output_path)
    row = evidence.iloc[0]
    assert row["suggested_decision_status"] == "NEEDS_EVIDENCE"
    assert row["suggested_approved_scope"] == "NONE"
    assert not bool(row["demand_codes_support_target"])
    assert "GTFS_NOT_HISTORICAL" in row["evidence_blockers"]
    assert "DISTINCT_OFFICIAL_TECHNICAL_SERVICES" in row[
        "evidence_blockers"
    ]


def test_audit_variant_evidence_can_enable_human_review(
    workspace_tmp_path: Path,
) -> None:
    inputs = _write_inputs(
        workspace_tmp_path,
        aligned_feed=True,
        common_technical_service=True,
    )

    result = audit_variant_evidence(
        **inputs,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
    )

    assert result.overall_status == "READY_FOR_HUMAN_REVIEW"
    assert result.ready_for_human_review_rows == 1
    assert result.needs_evidence_rows == 0
    evidence = pd.read_parquet(result.output_path)
    assert evidence.iloc[0]["evidence_blocker_count"] == 0
    assert (
        evidence.iloc[0]["suggested_decision_status"] == "PENDING"
    )
    assert not bool(evidence.iloc[0]["automatic_decision_allowed"])


def test_audit_variant_evidence_rejects_unofficial_sources(
    workspace_tmp_path: Path,
) -> None:
    inputs = _write_inputs(
        workspace_tmp_path,
        aligned_feed=True,
        common_technical_service=True,
    )
    sources = pd.read_csv(inputs["source_registry_path"])
    sources.loc[0, "url"] = "https://example.test/source"
    sources.to_csv(inputs["source_registry_path"], index=False)

    with pytest.raises(
        VariantEvidenceError,
        match="DTPM o Red Movilidad",
    ):
        audit_variant_evidence(
            **inputs,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
        )
