from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from redopt.analysis.circular_load_readiness import (
    audit_circular_load_readiness,
)


def _write_fixture(path: Path) -> dict[str, Path]:
    circularity_path = path / "route_circularity.csv"
    pd.DataFrame(
        [
            {
                "route_id": "A",
                "route_name": "A",
                "direction_id": 0,
                "primary_destination": "Terminal A",
                "circularity_status": "CONFIRMED_CIRCULAR",
                "circularity_evidence": "HIGH",
                "circular_trip_share_pct": 100.0,
                "automatic_profile_model_change_allowed": False,
            },
            {
                "route_id": "B",
                "route_name": "B",
                "direction_id": 0,
                "primary_destination": "Terminal B",
                "circularity_status": "CONFIRMED_CIRCULAR",
                "circularity_evidence": "HIGH",
                "circular_trip_share_pct": 100.0,
                "automatic_profile_model_change_allowed": False,
            },
        ]
    ).to_csv(circularity_path, index=False)

    service_crosswalk_path = path / "service_crosswalk.parquet"
    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "technical_service_code": "T-A",
                "route_id": "A",
                "direction_id": 0,
                "mapping_method": "PARAMETERS_EXACT",
                "matched_to_operations": True,
            }
        ]
    ).to_parquet(service_crosswalk_path, index=False)

    od_path = path / "od.parquet"
    pd.DataFrame(
        [
            {
                "service_date": "2026-04-13",
                "day_type": "LABORAL",
                "technical_service_code": "T-A",
                "boarding_stop_id": "I1",
                "alighting_stop_id": "I3",
                "expanded_passenger_trips": 60.0,
            },
            {
                "service_date": "2026-04-13",
                "day_type": "LABORAL",
                "technical_service_code": "T-A",
                "boarding_stop_id": "I3",
                "alighting_stop_id": "I1",
                "expanded_passenger_trips": 40.0,
            },
        ]
    ).to_parquet(od_path, index=False)

    stop_crosswalk_path = path / "stop_crosswalk.parquet"
    pd.DataFrame(
        [
            {
                "mode": "BUS",
                "stop_internal_id": "I1",
                "stop_id": "S1",
                "gtfs_match_status": "CURRENT",
            },
            {
                "mode": "BUS",
                "stop_internal_id": "I2",
                "stop_id": "S2",
                "gtfs_match_status": "CURRENT",
            },
            {
                "mode": "BUS",
                "stop_internal_id": "I3",
                "stop_id": "S3",
                "gtfs_match_status": "CURRENT",
            },
        ]
    ).to_parquet(stop_crosswalk_path, index=False)

    supply_path = path / "supply.parquet"
    pd.DataFrame(
        [
            {
                "route_id": "A",
                "direction_id": 0,
                "day_type": "LABORAL",
                "scheduled_departures": 10.0,
            },
            {
                "route_id": "B",
                "direction_id": 0,
                "day_type": "LABORAL",
                "scheduled_departures": 5.0,
            },
        ]
    ).to_parquet(supply_path, index=False)

    trip_sequence_path = path / "trip_stop_sequence.parquet"
    pd.DataFrame(
        [
            {
                "trip_id": "A-1",
                "route_id": "A",
                "direction_id": 0,
                "stop_id": stop_id,
                "stop_sequence_num": sequence,
                "stop_name": f"Parada {stop_id}",
            }
            for sequence, stop_id in enumerate(
                ["S1", "S2", "S3"],
                start=1,
            )
        ]
    ).to_parquet(trip_sequence_path, index=False)
    return {
        "circularity_path": circularity_path,
        "service_crosswalk_path": service_crosswalk_path,
        "od_path": od_path,
        "stop_crosswalk_path": stop_crosswalk_path,
        "supply_path": supply_path,
        "trip_sequence_path": trip_sequence_path,
    }


def test_audit_prioritises_material_circular_gain(
    workspace_tmp_path: Path,
) -> None:
    inputs = _write_fixture(workspace_tmp_path)
    result = audit_circular_load_readiness(
        **inputs,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
    )

    assert result.confirmed_circular_route_directions == 2
    assert result.operationally_mapped_route_directions == 1
    assert result.route_directions_with_od == 1
    assert result.ready_route_directions == 1
    assert result.status_counts == {
        "BLOCKED_NO_OPERATIONAL_MAPPING": 1,
        "READY": 1,
    }
    assert not result.automatic_profile_generation_allowed
    assert result.human_review_required

    output = pd.read_parquet(result.output_path).set_index("route_id")
    assert output.loc["A", "linear_sequence_coverage_pct"] == 60.0
    assert output.loc["A", "circular_sequence_coverage_pct"] == 100.0
    assert output.loc["A", "coverage_gain_pct_points"] == 40.0
    assert output.loc["A", "recovered_od_trips_per_day"] == 40.0
    assert output.loc["A", "priority_rank"] == 1
    assert output.loc["A", "recommendation"] == (
        "GENERATE_AFTER_HUMAN_APPROVAL"
    )
    assert output.loc["B", "readiness_status"] == (
        "BLOCKED_NO_OPERATIONAL_MAPPING"
    )

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["thresholds"][
        "minimum_circular_sequence_coverage_pct"
    ] == 95.0
    assert report["top_ready_candidates"][0]["route_id"] == "A"
