from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from redopt.analysis.network_kpis import (
    build_network_kpis,
    rank_network_kpis,
)


def _write_network_inputs(
    path: Path,
) -> tuple[Path, Path, Path, Path]:
    stage_path = path / "stages.parquet"
    crosswalk_path = path / "crosswalk.parquet"
    supply_path = path / "supply.parquet"
    catalog_path = path / "route_catalog.csv"

    stage_rows = [
        {
            "service_date": "2026-04-13",
            "day_type": "LABORAL",
            "mode": "BUS",
            "technical_service_code": "T100 C0 00I",
            "half_hour_index": 14,
            "expanded_boardings": 120.0,
        },
        {
            "service_date": "2026-04-14",
            "day_type": "LABORAL",
            "mode": "BUS",
            "technical_service_code": "T100 C0 00I",
            "half_hour_index": 14,
            "expanded_boardings": 80.0,
        },
        {
            "service_date": "2026-04-13",
            "day_type": "LABORAL",
            "mode": "ZP",
            "technical_service_code": "T200 C0 00I",
            "half_hour_index": 16,
            "expanded_boardings": 300.0,
        },
        {
            "service_date": "2026-04-14",
            "day_type": "LABORAL",
            "mode": "ZP",
            "technical_service_code": "T200 C0 00I",
            "half_hour_index": 16,
            "expanded_boardings": 300.0,
        },
        {
            "service_date": "2026-04-13",
            "day_type": "LABORAL",
            "mode": "BUS",
            "technical_service_code": "T999 C0 00I",
            "half_hour_index": 16,
            "expanded_boardings": 10.0,
        },
    ]
    for service_date in ("2026-04-15", "2026-04-16", "2026-04-17"):
        stage_rows.extend(
            [
                {
                    "service_date": service_date,
                    "day_type": "LABORAL",
                    "mode": "BUS",
                    "technical_service_code": "T100 C0 00I",
                    "half_hour_index": 14,
                    "expanded_boardings": 100.0,
                },
                {
                    "service_date": service_date,
                    "day_type": "LABORAL",
                    "mode": "ZP",
                    "technical_service_code": "T200 C0 00I",
                    "half_hour_index": 16,
                    "expanded_boardings": 300.0,
                },
            ]
        )
    for service_date in (
        "2026-04-14",
        "2026-04-15",
        "2026-04-16",
        "2026-04-17",
    ):
        stage_rows.append(
            {
                "service_date": service_date,
                "day_type": "LABORAL",
                "mode": "BUS",
                "technical_service_code": "T999 C0 00I",
                "half_hour_index": 16,
                "expanded_boardings": 10.0,
            }
        )
    pd.DataFrame(stage_rows).to_parquet(stage_path, index=False)
    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "technical_service_code": "T100 C0 00I",
                "route_id": "100",
                "direction_id": 0,
                "matched_to_operations": True,
                "mapping_method": "PARAMETERS_EXACT",
            },
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "technical_service_code": "T200 C0 00I",
                "route_id": "200",
                "direction_id": 0,
                "matched_to_operations": True,
                "mapping_method": "PARAMETERS_EXTENDED",
            },
        ]
    ).to_parquet(crosswalk_path, index=False)
    supply_rows = []
    for route_id, departures, capacity, vehicle_km in (
        ("100", 10.0, 1000.0, 100.0),
        ("200", 20.0, 2000.0, 200.0),
    ):
        supply_rows.append(
            {
                "reference_date": "2026-04-13",
                "route_id": route_id,
                "direction_id": 0,
                "day_type": "LABORAL",
                "period_code": "DIA",
                "period_order": 0,
                "start_time": "00:00",
                "end_time": "23:59",
                "start_minute": 0,
                "end_minute_exclusive": 1440,
                "ts_code": route_id,
                "scheduled_frequency_buses_per_hour": (
                    departures / 24
                ),
                "scheduled_departures": departures,
                "capacity_places_per_period": capacity,
                "scheduled_vehicle_km": vehicle_km,
                "matched_to_current_gtfs": True,
                "direction_in_current_gtfs": True,
            }
        )
    pd.DataFrame(supply_rows).to_parquet(supply_path, index=False)
    pd.DataFrame(
        [
            {
                "route_id": "100",
                "direction_id": 0,
                "primary_destination": "Terminal 100",
            },
            {
                "route_id": "200",
                "direction_id": 0,
                "primary_destination": "Terminal 200",
            },
        ]
    ).to_csv(catalog_path, index=False)
    return stage_path, crosswalk_path, supply_path, catalog_path


def test_build_network_kpis_preserves_coverage_and_granularity(
    workspace_tmp_path: Path,
) -> None:
    stage, crosswalk, supply, catalog = _write_network_inputs(
        workspace_tmp_path
    )

    result = build_network_kpis(
        stage_path=stage,
        crosswalk_path=crosswalk,
        supply_path=supply,
        route_catalog_path=catalog,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        day_type="laboral",
    )

    assert result.output_rows == 2
    assert result.unique_routes == 2
    assert result.bus_zp_average_boardings == 410.0
    assert result.mapped_average_boardings == 400.0
    assert result.demand_mapping_coverage_pct == 97.561
    assert result.high_confidence_share_of_mapped_demand_pct == 100.0
    assert result.comparable_rows == 2
    assert result.high_confidence_comparable_rows == 2
    assert result.demand_without_supply_rows == 0
    assert result.high_confidence_demand_without_supply_rows == 0
    assert result.scheduled_departures == 30.0
    assert result.scheduled_capacity_places == 3000.0
    assert result.scheduled_vehicle_km == 300.0

    kpis = pd.read_parquet(result.output_path).set_index("route_id")
    assert kpis.loc["100", "average_boardings"] == 100.0
    assert kpis.loc["100", "sampling_uncertainty_status"] == "ESTIMATED"
    assert kpis.loc["100", "daily_boardings_std"] == 14.1421
    assert kpis.loc["100", "average_boardings_ci95_lower"] == 82.4402
    assert kpis.loc["100", "average_boardings_ci95_upper"] == 117.5598
    assert (
        kpis.loc["200", "sampling_uncertainty_status"]
        == "ZERO_VARIANCE"
    )
    assert kpis.loc["200", "average_boardings_ci95_lower"] == 300.0
    assert kpis.loc["200", "average_boardings_ci95_upper"] == 300.0
    assert kpis.loc[
        "100", "boarding_capacity_intensity_pct"
    ] == 10.0
    assert kpis.loc["200", "boardings_per_departure"] == 15.0
    assert set(kpis["diagnostic_status"]) == {"COMPARABLE"}
    assert set(kpis["mapping_confidence"]) == {"HIGH"}

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["service_dates"] == [
        "2026-04-13",
        "2026-04-14",
        "2026-04-15",
        "2026-04-16",
        "2026-04-17",
    ]
    assert report["sampling_uncertainty_eligible_rows"] == 2
    assert report["sampling_uncertainty_estimated_rows"] == 1
    assert report["sampling_uncertainty_zero_variance_rows"] == 1
    assert report["empirical_calibration_available"] is False
    assert report["calibration_status"] == "NOT_EMPIRICALLY_CALIBRATED"


def test_rank_network_kpis_supports_high_and_low_order(
    workspace_tmp_path: Path,
) -> None:
    stage, crosswalk, supply, catalog = _write_network_inputs(
        workspace_tmp_path
    )
    built = build_network_kpis(
        stage_path=stage,
        crosswalk_path=crosswalk,
        supply_path=supply,
        route_catalog_path=catalog,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
    )

    high = rank_network_kpis(
        Path(built.output_path),
        workspace_tmp_path / "reports",
        metric="intensity",
        order="high",
        min_average_boardings=0,
    )
    low = rank_network_kpis(
        Path(built.output_path),
        workspace_tmp_path / "reports",
        metric="intensity",
        order="low",
        min_average_boardings=0,
    )

    assert high.eligible_rows == 2
    assert high.rows[0]["route_id"] == "200"
    assert high.rows[0]["metric_value"] == 15.0
    assert low.rows[0]["route_id"] == "100"
    assert low.rows[0]["metric_value"] == 10.0


def test_rank_network_kpis_filters_mapping_confidence(
    workspace_tmp_path: Path,
) -> None:
    stage, crosswalk, supply, catalog = _write_network_inputs(
        workspace_tmp_path
    )
    built = build_network_kpis(
        stage_path=stage,
        crosswalk_path=crosswalk,
        supply_path=supply,
        route_catalog_path=catalog,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
    )
    kpis = pd.read_parquet(built.output_path)
    kpis.loc[kpis["route_id"].eq("100"), "mapping_confidence"] = "LOW"
    kpis.to_parquet(built.output_path, index=False)

    high_only = rank_network_kpis(
        Path(built.output_path),
        workspace_tmp_path / "reports",
        min_average_boardings=0,
    )
    any_confidence = rank_network_kpis(
        Path(built.output_path),
        workspace_tmp_path / "reports",
        min_average_boardings=0,
        minimum_mapping_confidence="any",
    )

    assert high_only.eligible_rows == 1
    assert high_only.rows[0]["route_id"] == "200"
    assert any_confidence.eligible_rows == 2
