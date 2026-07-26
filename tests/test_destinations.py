import pandas as pd
import pytest

from redopt.processing.destinations import (
    build_route_direction_destinations,
    normalize_destination_series,
)


def test_normalize_destination_preserves_meaning() -> None:
    values = pd.Series(
        [
            "© Miraflores - (M) Cerro Blanco",
            "  Plaza   de   Maipú  ",
            None,
        ],
        dtype="string",
    )

    normalized = normalize_destination_series(values)

    assert normalized.iloc[0] == "Miraflores - (M) Cerro Blanco"
    assert normalized.iloc[1] == "Plaza de Maipú"
    assert pd.isna(normalized.iloc[2])


def test_destination_table_preserves_variants_and_primary_share() -> None:
    routes = pd.DataFrame(
        [{"route_id": "L1", "route_name": "L1"}]
    )
    trips = pd.DataFrame(
        [
            {
                "trip_id": "T1",
                "route_id": "L1",
                "direction_id": "1",
                "trip_headsign": "© San Pablo",
            },
            {
                "trip_id": "T2",
                "route_id": "L1",
                "direction_id": "1",
                "trip_headsign": "San Pablo",
            },
            {
                "trip_id": "T3",
                "route_id": "L1",
                "direction_id": "1",
                "trip_headsign": "Pajaritos",
            },
        ]
    )

    destinations, primary = build_route_direction_destinations(trips, routes)

    assert len(destinations) == 2
    assert destinations["trip_share_pct"].sum() == pytest.approx(100)
    assert destinations["has_destination_variants"].all()

    san_pablo = destinations.loc[
        destinations["destination_clean"].eq("San Pablo")
    ].iloc[0]
    assert san_pablo["number_of_trips"] == 2
    assert san_pablo["trip_share_pct"] == pytest.approx(66.6667)
    assert san_pablo["destination_rank"] == 1
    assert bool(san_pablo["is_primary_destination"])
    assert san_pablo["raw_destination_count"] == 2

    assert primary.loc[0, "primary_destination"] == "San Pablo"
    assert primary.loc[0, "destination_count"] == 2
    assert bool(primary.loc[0, "has_destination_variants"])
