from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.analysis.load_profiles import (
    _Pattern,
    _select_pattern,
    build_route_load_profile,
)


def _write_inputs(
    path: Path,
) -> tuple[Path, Path, Path, Path, Path, Path]:
    od_path = path / "stage_od.parquet"
    stop_crosswalk_path = path / "demand_boardings.parquet"
    crosswalk_path = path / "crosswalk.parquet"
    supply_path = path / "supply.parquet"
    sequence_path = path / "trip_stop_sequence.parquet"
    catalog_path = path / "route_catalog.csv"

    pd.DataFrame(
        [
            {
                "service_date": "2026-04-13",
                "day_type": "LABORAL",
                "technical_service_code": "T100 00I",
                "boarding_stop_id": "P1",
                "alighting_stop_id": "P3",
                "boarding_half_hour_index": 14,
                "observed_stage_records": 100,
                "expanded_passenger_trips": 100.0,
            },
            {
                "service_date": "2026-04-13",
                "day_type": "LABORAL",
                "technical_service_code": "T100 00I",
                "boarding_stop_id": "P2",
                "alighting_stop_id": "P3",
                "boarding_half_hour_index": 14,
                "observed_stage_records": 20,
                "expanded_passenger_trips": 20.0,
            },
            {
                "service_date": "2026-04-14",
                "day_type": "LABORAL",
                "technical_service_code": "T100 00I",
                "boarding_stop_id": "P1",
                "alighting_stop_id": "P3",
                "boarding_half_hour_index": 14,
                "observed_stage_records": 80,
                "expanded_passenger_trips": 80.0,
            },
            *[
                {
                    "service_date": service_date,
                    "day_type": "LABORAL",
                    "technical_service_code": "T100 00I",
                    "boarding_stop_id": boarding_stop_id,
                    "alighting_stop_id": "P3",
                    "boarding_half_hour_index": 14,
                    "observed_stage_records": int(passenger_trips),
                    "expanded_passenger_trips": passenger_trips,
                }
                for service_date in (
                    "2026-04-15",
                    "2026-04-16",
                    "2026-04-17",
                )
                for boarding_stop_id, passenger_trips in (
                    ("P1", 90.0),
                    ("P2", 10.0),
                )
            ],
        ]
    ).to_parquet(od_path, index=False)
    pd.DataFrame(
        [
            {
                "mode": "BUS",
                "stop_internal_id": stop_id,
                "stop_id": stop_id,
                "gtfs_match_status": "CURRENT",
            }
            for stop_id in ["P1", "P2", "P3"]
        ]
    ).to_parquet(stop_crosswalk_path, index=False)
    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "technical_service_code": "T100 00I",
                "route_id": "100",
                "direction_id": 0,
                "matched_to_operations": True,
                "mapping_method": "PARAMETERS_EXACT",
            }
        ]
    ).to_parquet(crosswalk_path, index=False)
    pd.DataFrame(
        [
            {
                "reference_date": "2026-04-13",
                "route_id": "100",
                "direction_id": 0,
                "day_type": "LABORAL",
                "period_code": "DIA",
                "period_order": 0,
                "start_time": "00:00",
                "end_time": "23:59",
                "start_minute": 0,
                "end_minute_exclusive": 1440,
                "ts_code": "100",
                "scheduled_departures": 10.0,
                "capacity_places_per_period": 1000.0,
            }
        ]
    ).to_parquet(supply_path, index=False)
    pd.DataFrame(
        [
            {
                "trip_id": "T1",
                "route_id": "100",
                "direction_id": "0",
                "stop_id": stop_id,
                "stop_sequence_num": index,
                "stop_name": f"Parada {stop_id}",
            }
            for index, stop_id in enumerate(
                ["P1", "P2", "P3"],
                start=1,
            )
        ]
    ).to_parquet(sequence_path, index=False)
    pd.DataFrame(
        [
            {
                "route_id": "100",
                "direction_id": 0,
                "primary_destination": "Terminal P3",
            }
        ]
    ).to_csv(catalog_path, index=False)
    return (
        od_path,
        stop_crosswalk_path,
        crosswalk_path,
        supply_path,
        sequence_path,
        catalog_path,
    )


def _write_circularity(
    path: Path,
    *,
    status: str = "CONFIRMED_CIRCULAR",
) -> Path:
    output = path / "route_circularity.csv"
    pd.DataFrame(
        [
            {
                "route_id": "100",
                "direction_id": 0,
                "circularity_status": status,
                "circular_trip_share_pct": (
                    100.0 if status == "CONFIRMED_CIRCULAR" else 0.0
                ),
                "load_profile_model_status": (
                    "CIRCULAR_REVIEW_REQUIRED"
                    if status == "CONFIRMED_CIRCULAR"
                    else "LINEAR_MODEL_SUPPORTED"
                ),
                "automatic_profile_model_change_allowed": False,
            }
        ]
    ).to_csv(output, index=False)
    return output


def test_pattern_selection_prioritises_temporal_snapshot_on_tie() -> None:
    pair_flows = pd.DataFrame(
        [
            {
                "boarding_stop_id": "P1",
                "alighting_stop_id": "P3",
                "expanded_passenger_trips": 100.0,
            }
        ]
    )
    primary = _Pattern(
        reference="2026-03-21",
        direction_id=0,
        stop_ids=("P1", "P2", "P3"),
        stop_names=("P1", "P2", "P3"),
        trip_templates=1,
        is_primary_reference=True,
    )
    historical = _Pattern(
        reference="2025-12-06",
        direction_id=0,
        stop_ids=("P1", "P2", "P3"),
        stop_names=("P1", "P2", "P3"),
        trip_templates=2,
    )

    selected, _, coverage = _select_pattern(
        [historical, primary],
        pair_flows,
        0,
    )

    assert selected.reference == "2026-03-21"
    assert coverage == 100.0


def test_build_route_load_profile_reconstructs_segment_load(
    workspace_tmp_path: Path,
) -> None:
    od, stop_crosswalk, crosswalk, supply, sequence, catalog = _write_inputs(
        workspace_tmp_path
    )

    result = build_route_load_profile(
        od_path=od,
        stop_crosswalk_path=stop_crosswalk,
        crosswalk_path=crosswalk,
        supply_path=supply,
        trip_sequence_path=sequence,
        route_catalog_path=catalog,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        route_query="100",
        day_type="laboral",
    )

    assert result.route_id == "100"
    assert result.service_dates == [
        "2026-04-13",
        "2026-04-14",
        "2026-04-15",
        "2026-04-16",
        "2026-04-17",
    ]
    assert result.average_strict_passenger_trips == 100.0
    assert result.average_stop_homologated_passenger_trips == 100.0
    assert result.stop_homology_coverage_pct == 100.0
    assert result.average_mapped_passenger_trips == 100.0
    assert result.sequence_coverage_pct == 100.0
    assert result.maximum_balance_error == 0.0
    assert result.profile_model == "LINEAR"
    assert result.model_selection_method == "DEFAULT_SAFE_LINEAR"
    assert result.coverage_gain_pct_points == 0.0
    assert result.output_rows == 2
    assert "_circular_" not in Path(result.output_path).name

    profile = pd.read_parquet(result.output_path).sort_values(
        "segment_index"
    )
    first = profile.iloc[0]
    second = profile.iloc[1]
    assert first["from_stop_id"] == "P1"
    assert first["average_passenger_crossings_per_day"] == 90.0
    assert first["sampling_uncertainty_status"] == "ESTIMATED"
    assert first["daily_passenger_crossings_std"] == 7.0711
    assert first["average_passenger_crossings_ci95_lower"] == 81.2201
    assert first["average_passenger_crossings_ci95_upper"] == 98.7799
    assert first["estimated_passengers_per_departure"] == 9.0
    assert first["estimated_load_factor_pct"] == 9.0
    assert second["from_stop_id"] == "P2"
    assert second["average_passenger_crossings_per_day"] == 100.0
    assert second["average_passenger_crossings_ci95_lower"] == 82.4402
    assert second["average_passenger_crossings_ci95_upper"] == 117.5598
    assert second["estimated_passengers_per_departure"] == 10.0
    assert second["estimated_load_factor_pct"] == 10.0

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    peak = report["directions"][0]["peak_periods"][0]
    assert peak["from_stop_id"] == "P2"
    assert peak["average_passenger_crossings_per_day"] == 100.0
    assert peak["estimated_load_factor_ci95_upper_pct"] == 11.756
    assert report["sampling_uncertainty_eligible_rows"] == 2
    assert report["sampling_uncertainty_wide_interval_rows"] == 0
    assert report["empirical_calibration_available"] is False


def test_build_route_load_profile_reports_each_mapping_coverage(
    workspace_tmp_path: Path,
) -> None:
    od, stop_crosswalk, crosswalk, supply, sequence, catalog = _write_inputs(
        workspace_tmp_path
    )
    od_frame = pd.read_parquet(od)
    od_frame = pd.concat(
        [
            od_frame,
            pd.DataFrame(
                [
                    {
                        "service_date": "2026-04-13",
                        "day_type": "LABORAL",
                        "technical_service_code": "T100 00I",
                        "boarding_stop_id": "P4",
                        "alighting_stop_id": "P3",
                        "boarding_half_hour_index": 14,
                        "observed_stage_records": 50,
                        "expanded_passenger_trips": 50.0,
                    },
                    {
                        "service_date": "2026-04-13",
                        "day_type": "LABORAL",
                        "technical_service_code": "T100 00I",
                        "boarding_stop_id": "P3",
                        "alighting_stop_id": "P1",
                        "boarding_half_hour_index": 14,
                        "observed_stage_records": 50,
                        "expanded_passenger_trips": 50.0,
                    },
                ]
            ),
        ],
        ignore_index=True,
    )
    od_frame.to_parquet(od, index=False)

    result = build_route_load_profile(
        od_path=od,
        stop_crosswalk_path=stop_crosswalk,
        crosswalk_path=crosswalk,
        supply_path=supply,
        trip_sequence_path=sequence,
        route_catalog_path=catalog,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        route_query="100",
    )

    assert result.average_strict_passenger_trips == 120.0
    assert result.average_stop_homologated_passenger_trips == 110.0
    assert result.stop_homology_coverage_pct == pytest.approx(91.6667)
    assert result.average_mapped_passenger_trips == 100.0
    assert result.sequence_coverage_pct == pytest.approx(83.3333)
    assert result.maximum_balance_error == 0.0


def test_circular_profile_recovers_pairs_across_sequence_cut(
    workspace_tmp_path: Path,
) -> None:
    od, stop_crosswalk, crosswalk, supply, sequence, catalog = _write_inputs(
        workspace_tmp_path
    )
    od_frame = pd.read_parquet(od)
    od_frame = pd.concat(
        [
            od_frame,
            pd.DataFrame(
                [
                    {
                        "service_date": "2026-04-13",
                        "day_type": "LABORAL",
                        "technical_service_code": "T100 00I",
                        "boarding_stop_id": "P3",
                        "alighting_stop_id": "P1",
                        "boarding_half_hour_index": 14,
                        "observed_stage_records": 50,
                        "expanded_passenger_trips": 50.0,
                    }
                ]
            ),
        ],
        ignore_index=True,
    )
    od_frame.to_parquet(od, index=False)

    result = build_route_load_profile(
        od_path=od,
        stop_crosswalk_path=stop_crosswalk,
        crosswalk_path=crosswalk,
        supply_path=supply,
        trip_sequence_path=sequence,
        route_catalog_path=catalog,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        route_query="100",
        profile_model="circular",
        route_circularity_path=_write_circularity(
            workspace_tmp_path
        ),
    )

    assert result.profile_model == "CIRCULAR"
    assert result.model_selection_method == "EXPLICIT_CIRCULAR"
    assert result.average_strict_passenger_trips == 110.0
    assert result.average_mapped_passenger_trips == 110.0
    assert result.sequence_coverage_pct == 100.0
    assert result.linear_baseline_sequence_coverage_pct == pytest.approx(
        90.9091
    )
    assert result.coverage_gain_pct_points == pytest.approx(9.0909)
    assert (
        result.linear_baseline_average_mapped_passenger_trips
        == 100.0
    )
    assert result.average_recovered_passenger_trips == 10.0
    assert result.cut_sensitivity_max_coverage_delta_pct == 0.0
    assert result.maximum_balance_error == 0.0
    assert result.output_rows == 3
    assert "_circular_" in Path(result.output_path).name

    profile = pd.read_parquet(result.output_path).sort_values(
        "segment_index"
    )
    closing = profile.iloc[-1]
    assert profile["profile_model"].eq("CIRCULAR").all()
    assert profile["closing_segment_included"].all()
    assert closing["from_stop_id"] == "P3"
    assert closing["to_stop_id"] == "P1"
    assert closing["average_passenger_crossings_per_day"] == 10.0
    assert closing["average_boardings_at_from_stop"] == 10.0


def test_circular_profile_requires_confirmed_classification(
    workspace_tmp_path: Path,
) -> None:
    od, stop_crosswalk, crosswalk, supply, sequence, catalog = _write_inputs(
        workspace_tmp_path
    )

    with pytest.raises(
        ValueError,
        match="no está confirmado como circular",
    ):
        build_route_load_profile(
            od_path=od,
            stop_crosswalk_path=stop_crosswalk,
            crosswalk_path=crosswalk,
            supply_path=supply,
            trip_sequence_path=sequence,
            route_catalog_path=catalog,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
            route_query="100",
            profile_model="circular",
            route_circularity_path=_write_circularity(
                workspace_tmp_path,
                status="NON_CIRCULAR",
            ),
        )
