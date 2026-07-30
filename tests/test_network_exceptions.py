from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.analysis.network_exceptions import (
    NetworkExceptionAuditError,
    audit_network_exceptions,
)


def _row(
    route_id: str,
    period_code: str,
    *,
    average_boardings: float,
    scheduled_departures: float,
    diagnostic_status: str,
    mapping_confidence: str = "HIGH",
    matched_to_current_gtfs: bool = True,
    direction_in_current_gtfs: bool = True,
) -> dict[str, object]:
    return {
        "period": "2026-04",
        "reference_date": "2026-04-13",
        "day_type": "LABORAL",
        "route_id": route_id,
        "direction_id": 0,
        "destination": f"Terminal {route_id}",
        "period_code": period_code,
        "period_order": 0 if period_code == "PMA" else 1,
        "start_time": "06:30",
        "end_time": "07:59",
        "average_boardings": average_boardings,
        "high_confidence_average_boardings": (
            average_boardings if mapping_confidence == "HIGH" else 0.0
        ),
        "high_confidence_demand_share_pct": (
            100.0
            if average_boardings > 0 and mapping_confidence == "HIGH"
            else 0.0
            if average_boardings > 0
            else None
        ),
        "mapping_confidence": mapping_confidence,
        "scheduled_departures": scheduled_departures,
        "diagnostic_status": diagnostic_status,
        "matched_to_current_gtfs": matched_to_current_gtfs,
        "direction_in_current_gtfs": direction_in_current_gtfs,
    }


def _write_kpis(path: Path) -> Path:
    rows = [
        _row(
            "A",
            "PMA",
            average_boardings=50.0,
            scheduled_departures=10.0,
            diagnostic_status="COMPARABLE",
        ),
        _row(
            "A",
            "FPMA",
            average_boardings=150.0,
            scheduled_departures=0.0,
            diagnostic_status=(
                "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
            ),
        ),
        _row(
            "B",
            "PMA",
            average_boardings=25.0,
            scheduled_departures=0.0,
            diagnostic_status=(
                "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
            ),
            mapping_confidence="LOW",
        ),
        _row(
            "C",
            "PMA",
            average_boardings=5.0,
            scheduled_departures=0.0,
            diagnostic_status=(
                "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
            ),
            direction_in_current_gtfs=False,
        ),
        _row(
            "D",
            "PMA",
            average_boardings=0.0,
            scheduled_departures=12.0,
            diagnostic_status="SUPPLY_WITHOUT_OBSERVED_BOARDINGS",
            mapping_confidence="NO_OBSERVED_DEMAND",
        ),
        _row(
            "E",
            "PMA",
            average_boardings=10.0,
            scheduled_departures=2.0,
            diagnostic_status="COMPARABLE",
        ),
        _row(
            "E",
            "FPMA",
            average_boardings=0.0,
            scheduled_departures=6.0,
            diagnostic_status="SUPPLY_WITHOUT_OBSERVED_BOARDINGS",
            mapping_confidence="NO_OBSERVED_DEMAND",
        ),
        _row(
            "F",
            "PMA",
            average_boardings=0.0,
            scheduled_departures=1.0,
            diagnostic_status="SUPPLY_WITHOUT_OBSERVED_BOARDINGS",
            mapping_confidence="NO_OBSERVED_DEMAND",
            matched_to_current_gtfs=False,
            direction_in_current_gtfs=False,
        ),
        _row(
            "G",
            "PMA",
            average_boardings=10.0,
            scheduled_departures=0.0,
            diagnostic_status=(
                "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
            ),
        ),
    ]
    kpi_path = path / "network_kpis.parquet"
    pd.DataFrame(rows).to_parquet(kpi_path, index=False)
    return kpi_path


def test_audit_network_exceptions_classifies_and_prioritises(
    workspace_tmp_path: Path,
) -> None:
    kpi_path = _write_kpis(workspace_tmp_path)

    result = audit_network_exceptions(
        kpi_path=kpi_path,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        top_n=10,
    )

    assert result.source_rows == 9
    assert result.exception_rows == 7
    assert result.exception_case_rows == 7
    assert result.demand_without_supply_rows == 4
    assert result.demand_without_supply_average_boardings == 190.0
    assert result.demand_without_supply_share_of_network_pct == 76.0
    assert result.high_confidence_demand_without_supply_rows == 3
    assert result.supply_without_demand_rows == 3
    assert result.supply_without_demand_scheduled_departures == 19.0
    assert result.priority_counts == {
        "HIGH": 2,
        "MEDIUM": 2,
        "LOW": 3,
    }
    assert result.case_priority_counts == result.priority_counts
    assert result.operational_decision_ready_rows == 0
    assert result.automatic_action_allowed is False

    audited = pd.read_parquet(result.output_path)
    assert set(audited["probable_cause_code"]) == {
        "DIRECTION_NOT_IN_REFERENCE_GTFS",
        "SERVICE_MAPPING_REVIEW_REQUIRED",
        "NO_ACTIVE_SCHEDULE_FOR_DIRECTION",
        "PERIOD_SCHEDULE_MISMATCH",
        "SUPPLY_NOT_IN_REFERENCE_GTFS",
        "NO_OBSERVED_DEMAND_FOR_DIRECTION",
        "PERIOD_WITHOUT_OBSERVED_DEMAND",
    }
    assert "matched_to_reference_gtfs" in audited.columns
    assert "direction_in_reference_gtfs" in audited.columns
    assert audited.iloc[0]["audit_priority"] == "HIGH"
    assert Path(result.csv_path).read_bytes().startswith(
        b"\xef\xbb\xbf"
    )
    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["priority_thresholds"][
        "high_average_boardings"
    ] == 100.0
    cases = pd.read_parquet(result.case_output_path)
    assert len(cases) == 7
    assert cases["case_id"].is_unique
    assert not cases["operational_decision_ready"].any()
    assert not cases["automatic_action_allowed"].any()
    assert cases.iloc[0]["priority_threshold_multiple"] == 1.5
    assert Path(result.case_csv_path).read_bytes().startswith(
        b"\xef\xbb\xbf"
    )


def test_audit_network_exceptions_handles_a_clean_network(
    workspace_tmp_path: Path,
) -> None:
    kpi_path = workspace_tmp_path / "clean.parquet"
    pd.DataFrame(
        [
            _row(
                "A",
                "PMA",
                average_boardings=50.0,
                scheduled_departures=10.0,
                diagnostic_status="COMPARABLE",
            )
        ]
    ).to_parquet(kpi_path, index=False)

    result = audit_network_exceptions(
        kpi_path=kpi_path,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
    )

    assert result.exception_rows == 0
    assert result.demand_without_supply_share_of_network_pct == 0.0
    assert result.supply_without_demand_share_of_network_pct == 0.0
    assert result.cause_summary == []
    assert result.exception_case_rows == 0
    assert pd.read_parquet(result.case_output_path).empty
    assert pd.read_parquet(result.output_path).empty


def test_audit_network_exceptions_rejects_invalid_input(
    workspace_tmp_path: Path,
) -> None:
    missing_path = workspace_tmp_path / "missing.parquet"
    with pytest.raises(
        NetworkExceptionAuditError,
        match="No existe",
    ):
        audit_network_exceptions(
            kpi_path=missing_path,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
        )

    invalid_path = workspace_tmp_path / "invalid.parquet"
    pd.DataFrame([{"period": "2026-04"}]).to_parquet(
        invalid_path,
        index=False,
    )
    with pytest.raises(
        NetworkExceptionAuditError,
        match="Faltan columnas",
    ):
        audit_network_exceptions(
            kpi_path=invalid_path,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
        )
