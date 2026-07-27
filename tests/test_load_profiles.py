from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.analysis.load_profiles import build_route_load_profile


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
    assert result.service_dates == ["2026-04-13", "2026-04-14"]
    assert result.average_strict_passenger_trips == 100.0
    assert result.average_stop_homologated_passenger_trips == 100.0
    assert result.stop_homology_coverage_pct == 100.0
    assert result.average_mapped_passenger_trips == 100.0
    assert result.sequence_coverage_pct == 100.0
    assert result.maximum_balance_error == 0.0
    assert result.output_rows == 2

    profile = pd.read_parquet(result.output_path).sort_values(
        "segment_index"
    )
    first = profile.iloc[0]
    second = profile.iloc[1]
    assert first["from_stop_id"] == "P1"
    assert first["average_passenger_crossings_per_day"] == 90.0
    assert first["estimated_passengers_per_departure"] == 9.0
    assert first["estimated_load_factor_pct"] == 9.0
    assert second["from_stop_id"] == "P2"
    assert second["average_passenger_crossings_per_day"] == 100.0
    assert second["estimated_passengers_per_departure"] == 10.0
    assert second["estimated_load_factor_pct"] == 10.0

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    peak = report["directions"][0]["peak_periods"][0]
    assert peak["from_stop_id"] == "P2"
    assert peak["average_passenger_crossings_per_day"] == 100.0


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

    assert result.average_strict_passenger_trips == 150.0
    assert result.average_stop_homologated_passenger_trips == 125.0
    assert result.stop_homology_coverage_pct == pytest.approx(83.3333)
    assert result.average_mapped_passenger_trips == 100.0
    assert result.sequence_coverage_pct == pytest.approx(66.6667)
    assert result.maximum_balance_error == 0.0
