from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from redopt.analysis.route_variants import (
    RouteVariantAuditError,
    audit_route_variants,
    route_family,
)


def _write_variant_inputs(
    path: Path,
) -> tuple[Path, Path, Path, Path, Path]:
    trip_sequence_path = path / "trip_sequence.parquet"
    route_catalog_path = path / "route_catalog.csv"
    supply_path = path / "supply.parquet"
    crosswalk_path = path / "crosswalk.parquet"
    exception_path = path / "exceptions.parquet"

    sequence_rows: list[dict[str, object]] = []
    patterns = {
        "100e": ("A", "B", "C"),
        "100v": ("A", "B", "C", "D"),
        "200e": ("X", "Y"),
        "200v": ("Z", "W"),
    }
    for route_id, stops in patterns.items():
        number_of_trips = 2 if route_id == "100e" else 1
        for trip_number in range(number_of_trips):
            for stop_sequence, stop_id in enumerate(stops, start=1):
                sequence_rows.append(
                    {
                        "trip_id": f"{route_id}-{trip_number}",
                        "route_name": route_id,
                        "direction_id": "0",
                        "stop_id": stop_id,
                        "stop_sequence_num": stop_sequence,
                    }
                )
    pd.DataFrame(sequence_rows).to_parquet(
        trip_sequence_path,
        index=False,
    )

    pd.DataFrame(
        [
            {
                "route_id": "100e",
                "direction_id": 0,
                "primary_destination": "Terminal C",
            },
            {
                "route_id": "100v",
                "direction_id": 0,
                "primary_destination": "Terminal D",
            },
            {
                "route_id": "200e",
                "direction_id": 0,
                "primary_destination": "Terminal Y",
            },
            {
                "route_id": "200v",
                "direction_id": 0,
                "primary_destination": "Terminal W",
            },
        ]
    ).to_csv(route_catalog_path, index=False)

    pd.DataFrame(
        [
            {
                "reference_date": "2026-04-13",
                "route_id": "100e",
                "direction_id": 0,
                "day_type": "LABORAL",
                "period_code": "PMA",
                "ts_code": "900e",
                "business_unit": "1",
                "scheduled_departures": 0.0,
            },
            {
                "reference_date": "2026-04-13",
                "route_id": "100v",
                "direction_id": 0,
                "day_type": "LABORAL",
                "period_code": "PMA",
                "ts_code": "900v",
                "business_unit": "1",
                "scheduled_departures": 10.0,
            },
            {
                "reference_date": "2026-04-13",
                "route_id": "200e",
                "direction_id": 0,
                "day_type": "LABORAL",
                "period_code": "PMA",
                "ts_code": "800e",
                "business_unit": "2",
                "scheduled_departures": 3.0,
            },
            {
                "reference_date": "2026-04-13",
                "route_id": "200v",
                "direction_id": 0,
                "day_type": "LABORAL",
                "period_code": "PMA",
                "ts_code": "700v",
                "business_unit": "3",
                "scheduled_departures": 3.0,
            },
        ]
    ).to_parquet(supply_path, index=False)

    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "route_id": route_id,
                "direction_id": 0,
                "matched_ts_code": matched_code,
                "mapping_method": "PARAMETERS_EXTENDED",
                "expanded_boardings": boardings,
            }
            for route_id, matched_code, boardings in (
                ("100e", "900e", 120.0),
                ("100v", "900v", 0.0),
                ("200e", "800e", 10.0),
                ("200v", "700v", 10.0),
            )
        ]
    ).to_parquet(crosswalk_path, index=False)

    pd.DataFrame(
        [
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "day_type": "LABORAL",
                "route_id": "100e",
                "direction_id": 0,
                "period_code": "PMA",
                "period_order": 1,
                "exception_type": (
                    "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
                ),
                "average_boardings": 120.0,
                "scheduled_departures": 0.0,
            },
            {
                "period": "2026-04",
                "reference_date": "2026-04-13",
                "day_type": "LABORAL",
                "route_id": "100v",
                "direction_id": 0,
                "period_code": "PMA",
                "period_order": 1,
                "exception_type": (
                    "SUPPLY_WITHOUT_OBSERVED_BOARDINGS"
                ),
                "average_boardings": 0.0,
                "scheduled_departures": 10.0,
            },
        ]
    ).to_parquet(exception_path, index=False)
    return (
        trip_sequence_path,
        route_catalog_path,
        supply_path,
        crosswalk_path,
        exception_path,
    )


def test_audit_route_variants_scores_complementary_services(
    workspace_tmp_path: Path,
) -> None:
    (
        trip_sequence,
        catalog,
        supply,
        crosswalk,
        exceptions,
    ) = _write_variant_inputs(workspace_tmp_path)

    result = audit_route_variants(
        trip_sequence_path=trip_sequence,
        route_catalog_path=catalog,
        supply_path=supply,
        crosswalk_path=crosswalk,
        exception_path=exceptions,
        processed_dir=workspace_tmp_path / "processed",
        reports_dir=workspace_tmp_path / "reports",
        top_n=10,
    )

    assert result.candidate_families == 2
    assert result.candidate_rows == 2
    assert result.high_relation_rows == 1
    assert result.low_relation_rows == 1
    assert result.complementary_candidate_rows == 1
    assert result.complementary_average_boardings == 120.0
    assert result.complementary_scheduled_departures == 10.0
    assert result.automatic_reassignment_allowed is False

    candidates = pd.read_parquet(result.output_path).set_index(
        "route_family"
    )
    related = candidates.loc["100"]
    assert related["route_a"] == "100e"
    assert related["route_b"] == "100v"
    assert related["ordered_stop_containment_pct"] == 100.0
    assert related["stop_jaccard_pct"] == 75.0
    assert related["relation_score"] == 87.5
    assert related["relation_level"] == "HIGH"
    assert related["demand_exception_route"] == "100e"
    assert related["supply_exception_route"] == "100v"
    assert related["recommended_use"] == "REVIEW_VARIANT_CROSSWALK"
    assert Path(result.csv_path).read_bytes().startswith(
        b"\xef\xbb\xbf"
    )
    report = json.loads(
        Path(result.report_path).read_text(encoding="utf-8")
    )
    assert report["score_components"][
        "ordered_stop_containment"
    ] == 45.0


def test_route_family_preserves_zonal_prefixes() -> None:
    assert route_family("506e") == "506"
    assert route_family("B02N") == "B02"
    assert route_family("I09c") == "I09"
    assert route_family("L4A") == "L4"
    assert route_family("B03") == "B03"


def test_audit_route_variants_rejects_misaligned_sources(
    workspace_tmp_path: Path,
) -> None:
    (
        trip_sequence,
        catalog,
        supply,
        crosswalk,
        exceptions,
    ) = _write_variant_inputs(workspace_tmp_path)
    exception_frame = pd.read_parquet(exceptions)
    exception_frame["day_type"] = "SABADO"
    exception_frame.to_parquet(exceptions, index=False)

    with pytest.raises(
        RouteVariantAuditError,
        match="no coincide",
    ):
        audit_route_variants(
            trip_sequence_path=trip_sequence,
            route_catalog_path=catalog,
            supply_path=supply,
            crosswalk_path=crosswalk,
            exception_path=exceptions,
            processed_dir=workspace_tmp_path / "processed",
            reports_dir=workspace_tmp_path / "reports",
        )
