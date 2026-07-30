from __future__ import annotations

import pandas as pd
import pytest

from redopt.processing.circularity import (
    build_route_circularity,
    measure_stop_pattern,
)


def test_measure_stop_pattern_detects_closed_loop() -> None:
    geometry = measure_stop_pattern(
        stop_ids=["A", "B", "C", "A"],
        latitudes=[0.0, 0.0, 0.01, 0.0],
        longitudes=[0.0, 0.01, 0.01, 0.0],
    )

    assert geometry.sequence_distance_km > 2.0
    assert geometry.terminal_distance_km == pytest.approx(0.0)
    assert geometry.closure_ratio_pct == pytest.approx(0.0)
    assert geometry.same_terminal_stop
    assert geometry.is_circular


def test_measure_stop_pattern_rejects_open_linear_route() -> None:
    geometry = measure_stop_pattern(
        stop_ids=["A", "B"],
        latitudes=[0.0, 0.0],
        longitudes=[0.0, 0.05],
    )

    assert geometry.sequence_distance_km > 5.0
    assert geometry.terminal_distance_km > 5.0
    assert geometry.closure_ratio_pct == pytest.approx(100.0)
    assert not geometry.same_terminal_stop
    assert not geometry.is_circular


def test_route_circularity_marks_mixed_patterns_for_review() -> None:
    sequence = pd.DataFrame(
        [
            {
                "trip_id": trip_id,
                "route_id": "R1",
                "route_name": "1",
                "direction_id": "0",
                "stop_id": stop_id,
                "stop_name": f"Stop {stop_id}",
                "stop_sequence_num": stop_sequence,
                "stop_lat_num": latitude,
                "stop_lon_num": longitude,
            }
            for (
                trip_id,
                stop_id,
                stop_sequence,
                latitude,
                longitude,
            ) in [
                ("T1", "A", 1, 0.0, 0.0),
                ("T1", "B", 2, 0.0, 0.01),
                ("T1", "C", 3, 0.01, 0.01),
                ("T1", "A", 4, 0.0, 0.0),
                ("T2", "D", 1, 0.0, 0.0),
                ("T2", "E", 2, 0.0, 0.05),
            ]
        ]
    )
    route_catalog = pd.DataFrame(
        [
            {
                "route_id": "R1",
                "route_name": "1",
                "direction_id": "0",
                "number_of_trips": 2,
                "primary_destination": "Destino",
            }
        ]
    )
    trip_distances = pd.DataFrame(
        [
            {
                "trip_id": "T1",
                "distance_km": 4.0,
                "distance_source": "stop_sequence",
            },
            {
                "trip_id": "T2",
                "distance_km": 5.56,
                "distance_source": "stop_sequence",
            },
        ]
    )

    result = build_route_circularity(
        sequence=sequence,
        route_catalog=route_catalog,
        trip_distances=trip_distances,
    )

    assert len(result) == 1
    row = result.iloc[0]
    assert row["circularity_status"] == "MIXED_PATTERN_REVIEW"
    assert row["load_profile_model_status"] == "PATTERN_REVIEW_REQUIRED"
    assert row["circular_trip_templates"] == 1
    assert row["circular_trip_share_pct"] == pytest.approx(50.0)
    assert row["distinct_stop_patterns"] == 2
    assert not bool(row["automatic_profile_model_change_allowed"])


def test_route_circularity_keeps_unmeasurable_catalog_rows() -> None:
    sequence = pd.DataFrame(
        [
            {
                "trip_id": "T1",
                "route_id": "R1",
                "route_name": "1",
                "direction_id": "0",
                "stop_id": "A",
                "stop_name": "Stop A",
                "stop_sequence_num": 1,
                "stop_lat_num": 0.0,
                "stop_lon_num": 0.0,
            }
        ]
    )
    route_catalog = pd.DataFrame(
        [
            {
                "route_id": "R1",
                "route_name": "1",
                "direction_id": "0",
                "number_of_trips": 1,
                "primary_destination": "Destino",
            }
        ]
    )
    trip_distances = pd.DataFrame(
        [
            {
                "trip_id": "T1",
                "distance_km": float("nan"),
                "distance_source": "unavailable",
            }
        ]
    )

    result = build_route_circularity(
        sequence=sequence,
        route_catalog=route_catalog,
        trip_distances=trip_distances,
    )

    assert len(result) == 1
    assert result.loc[0, "circularity_status"] == (
        "INSUFFICIENT_GEOMETRY"
    )
    assert result.loc[0, "load_profile_model_status"] == (
        "GEOMETRY_REVIEW_REQUIRED"
    )
    assert result.loc[0, "circular_trip_templates"] == 0
