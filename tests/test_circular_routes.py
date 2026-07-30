from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from redopt.analysis.circular_routes import (
    CircularRouteAuditError,
    audit_circular_routes,
)


def _write_circularity_fixture(path: Path) -> Path:
    output = path / "route_circularity.csv"
    pd.DataFrame(
        [
            {
                "route_id": "B03",
                "route_name": "B03",
                "direction_id": 0,
                "primary_destination": "El Retiro",
                "scheduled_trip_templates": 25,
                "distinct_stop_patterns": 1,
                "dominant_pattern_share_pct": 100.0,
                "median_trip_distance_km": 34.0,
                "median_terminal_distance_km": 0.07,
                "p90_terminal_distance_km": 0.08,
                "median_closure_ratio_pct": 0.21,
                "circular_trip_templates": 25,
                "circular_trip_share_pct": 100.0,
                "reference_start_stop_name": "Inicio",
                "reference_end_stop_name": "Cierre",
                "circularity_status": "CONFIRMED_CIRCULAR",
                "circularity_evidence": "HIGH",
                "load_profile_model_status": (
                    "CIRCULAR_REVIEW_REQUIRED"
                ),
                "automatic_profile_model_change_allowed": False,
            },
            {
                "route_id": "506",
                "route_name": "506",
                "direction_id": 1,
                "primary_destination": "Peñalolén",
                "scheduled_trip_templates": 75,
                "distinct_stop_patterns": 2,
                "dominant_pattern_share_pct": 80.0,
                "median_trip_distance_km": 20.0,
                "median_terminal_distance_km": 15.0,
                "p90_terminal_distance_km": 16.0,
                "median_closure_ratio_pct": 75.0,
                "circular_trip_templates": 0,
                "circular_trip_share_pct": 0.0,
                "reference_start_stop_name": "Inicio 506",
                "reference_end_stop_name": "Fin 506",
                "circularity_status": "NON_CIRCULAR",
                "circularity_evidence": "HIGH",
                "load_profile_model_status": "LINEAR_MODEL_SUPPORTED",
                "automatic_profile_model_change_allowed": False,
            },
        ]
    ).to_csv(output, index=False)
    return output


def _write_feed_info(path: Path) -> Path:
    output = path / "feed_info.txt"
    output.write_text(
        (
            "feed_version,feed_start_date,feed_end_date\n"
            "VTEST,20260321,20261231\n"
        ),
        encoding="utf-8",
    )
    return output


def test_audit_circular_routes_writes_reproducible_report(
    workspace_tmp_path: Path,
) -> None:
    circularity_path = _write_circularity_fixture(workspace_tmp_path)
    feed_info_path = _write_feed_info(workspace_tmp_path)
    reports_dir = workspace_tmp_path / "reports"

    result = audit_circular_routes(
        circularity_path=circularity_path,
        feed_info_path=feed_info_path,
        reports_dir=reports_dir,
        reference_date=date(2026, 4, 13),
        top_n=10,
    )

    assert result.feed_version == "VTEST"
    assert result.route_direction_rows == 2
    assert result.confirmed_circular_rows == 1
    assert result.confirmed_circular_routes == 1
    assert result.circular_trip_templates == 25
    assert result.total_trip_templates == 100
    assert result.circular_trip_template_share_pct == 25.0
    assert result.overall_status == "CLASSIFIED"
    assert not result.automatic_profile_model_change_allowed
    assert result.top_circular_routes[0]["route_id"] == "B03"

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["reference_date"] == "2026-04-13"
    assert report["thresholds"]["maximum_terminal_gap_km"] == 0.5


def test_audit_rejects_automatic_profile_changes(
    workspace_tmp_path: Path,
) -> None:
    circularity_path = _write_circularity_fixture(workspace_tmp_path)
    frame = pd.read_csv(circularity_path)
    frame.loc[0, "automatic_profile_model_change_allowed"] = True
    frame.to_csv(circularity_path, index=False)

    with pytest.raises(
        CircularRouteAuditError,
        match="no puede cambiar perfiles",
    ):
        audit_circular_routes(
            circularity_path=circularity_path,
            feed_info_path=_write_feed_info(workspace_tmp_path),
            reports_dir=workspace_tmp_path / "reports",
            reference_date=date(2026, 4, 13),
        )
