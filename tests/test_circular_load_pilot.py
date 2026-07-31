from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.analysis.circular_load_pilot import (
    CircularLoadPilotError,
    run_circular_load_pilot,
)


def test_pilot_separates_model_quality_from_capacity_review(
    workspace_tmp_path: Path,
) -> None:
    processed = workspace_tmp_path / "processed"
    reports = workspace_tmp_path / "reports"
    processed.mkdir()
    reports.mkdir()
    readiness_path = (
        processed / "circular_load_readiness_2026_04_13_laboral.parquet"
    )
    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "day_type": "LABORAL",
                "priority_rank": 1,
                "route_id": "A",
                "direction_id": 0,
                "destination": "Terminal A",
                "priority_tier": "HIGH",
                "readiness_status": "READY",
                "strict_od_trips_per_day": 100.0,
                "recovered_od_trips_per_day": 40.0,
                "human_review_required": True,
                "automatic_profile_generation_allowed": False,
            }
        ]
    ).to_parquet(readiness_path, index=False)

    stem = (
        "route_load_profile_2026_04_A_sentido_0_circular_laboral"
    )
    profile_path = processed / f"{stem}.parquet"
    report_path = reports / f"{stem}.json"
    pd.DataFrame(
        [
            {
                "route_id": "A",
                "direction_id": 0,
                "profile_model": "CIRCULAR",
                "period_code": "PMA",
                "segment_index": 0,
                "sequence_stops": 2,
                "closing_segment_included": True,
                "from_stop_id": "S1",
                "to_stop_id": "S2",
                "average_passenger_crossings_per_day": 90.0,
                "estimated_passengers_per_departure": 90.0,
                "estimated_load_factor_pct": 105.0,
                "diagnostic_status": "COMPARABLE",
            },
            {
                "route_id": "A",
                "direction_id": 0,
                "profile_model": "CIRCULAR",
                "period_code": "PMA",
                "segment_index": 1,
                "sequence_stops": 2,
                "closing_segment_included": True,
                "from_stop_id": "S2",
                "to_stop_id": "S1",
                "average_passenger_crossings_per_day": 40.0,
                "estimated_passengers_per_departure": 40.0,
                "estimated_load_factor_pct": 50.0,
                "diagnostic_status": "COMPARABLE",
            },
        ]
    ).to_parquet(profile_path, index=False)
    report_path.write_text(
        json.dumps(
            {
                "route_id": "A",
                "selected_direction_id": 0,
                "profile_model": "CIRCULAR",
                "average_strict_passenger_trips": 100.0,
                "average_mapped_passenger_trips": 100.0,
                "average_recovered_passenger_trips": 40.0,
                "stop_homology_coverage_pct": 100.0,
                "linear_baseline_sequence_coverage_pct": 60.0,
                "sequence_coverage_pct": 100.0,
                "coverage_gain_pct_points": 40.0,
                "maximum_balance_error": 0.0,
                "cut_sensitivity_max_coverage_delta_pct": 0.0,
            }
        ),
        encoding="utf-8",
    )

    result = run_circular_load_pilot(
        readiness_path=readiness_path,
        processed_dir=processed,
        reports_dir=reports,
        top_n=1,
    )

    assert result.selected_route_directions == 1
    assert result.reused_fresh_profiles == 1
    assert result.technically_validated_profiles == 1
    assert result.technical_failures == 0
    assert result.capacity_review_profiles == 1
    assert result.capacity_monitor_profiles == 0
    assert result.overall_status == (
        "TECHNICALLY_VALIDATED_FOR_HUMAN_REVIEW"
    )
    assert not result.automatic_network_rollout_allowed

    output = pd.read_parquet(result.output_path).iloc[0]
    assert output["model_quality_status"] == "PASS"
    assert output["operational_review_status"] == (
        "REVIEW_CAPACITY_EXCEEDANCE"
    )
    assert output["peak_estimated_load_factor_pct"] == 105.0
    assert output["peak_from_stop_id"] == "S1"
    assert output["peak_to_stop_id"] == "S2"
    assert output["closing_segment_structure_valid"]

    with pytest.raises(
        CircularLoadPilotError,
        match="no coincide con la solicitud",
    ):
        run_circular_load_pilot(
            readiness_path=readiness_path,
            processed_dir=processed,
            reports_dir=reports,
            top_n=1,
            expected_period="2026-05",
        )
