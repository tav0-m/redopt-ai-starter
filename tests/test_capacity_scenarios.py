from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from redopt.analysis.capacity_scenarios import simulate_capacity_scenarios


def test_capacity_scenarios_calculate_minimum_added_departures(
    workspace_tmp_path: Path,
) -> None:
    profile_path = workspace_tmp_path / "profile.parquet"
    rows = []
    for segment, load in enumerate([1080.0, 600.0]):
        rows.append(
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "day_type": "LABORAL",
                "route_id": "C02",
                "direction_id": 0,
                "profile_model": "CIRCULAR",
                "period_code": "PMA",
                "period_order": 2,
                "start_time": "06:30",
                "end_time": "07:59",
                "from_stop_id": f"S{segment + 1}",
                "from_stop_name": f"Parada {segment + 1}",
                "to_stop_id": f"S{(segment + 1) % 2 + 1}",
                "to_stop_name": f"Parada {(segment + 1) % 2 + 1}",
                "average_passenger_crossings_per_day": load,
                "scheduled_departures": 12.0,
                "average_places_per_departure": 90.0,
                "estimated_load_factor_pct": load / 1080.0 * 100,
            }
        )
    pd.DataFrame(rows).to_parquet(profile_path, index=False)

    result = simulate_capacity_scenarios(
        profile_path=profile_path,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        target_load_factor_pct=85.0,
        demand_changes_pct=(-10.0, 0.0, 10.0),
        maximum_added_departures=4,
    )

    assert result.route_id == "C02"
    assert result.baseline_peak_period_code == "PMA"
    assert result.baseline_required_additional_departures == 3
    assert result.conservative_required_additional_departures == 4
    assert result.scenario_rows == 15
    assert result.proposal_only
    assert result.human_review_required
    assert not result.automatic_supply_change_allowed

    output = pd.read_parquet(result.output_path)
    required = (
        output.groupby("demand_change_pct")[
            "required_additional_departures"
        ]
        .first()
        .to_dict()
    )
    assert required == {-10.0: 1, 0.0: 3, 10.0: 4}
    central = output.loc[
        output["demand_change_pct"].eq(0)
        & output["added_departures"].eq(3)
    ].iloc[0]
    assert central["target_met"]
    assert central["is_minimum_target_scenario"]
    assert central["projected_peak_load_factor_pct"] == 80.0

    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["overall_status"] == (
        "PROPOSAL_FOR_OPERATIONAL_REVIEW"
    )
    assert report["period_recommendations"][1][
        "required_additional_departures"
    ] == 3
