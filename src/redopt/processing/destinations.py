from __future__ import annotations

import pandas as pd


def normalize_destination_series(values: pd.Series) -> pd.Series:
    """Normaliza destinos conservando acentos y el texto original por separado."""
    cleaned = (
        values.astype("string")
        .str.replace(r"^[\s©\ufffd]+", "", regex=True)
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
    )
    return cleaned.mask(cleaned.eq(""))


def _representative_raw_destination(values: pd.Series) -> object:
    available = values.dropna().astype(str)
    if available.empty:
        return pd.NA
    counts = available.value_counts()
    return counts.index[0]


def build_route_direction_destinations(
    trips: pd.DataFrame,
    routes: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Construye destinos detallados y el destino principal por sentido."""
    raw_destination = trips.get(
        "trip_headsign",
        pd.Series(pd.NA, index=trips.index, dtype="string"),
    ).astype("string")
    working = trips[
        ["trip_id", "route_id", "direction_id"]
    ].copy()
    working["destination_raw"] = raw_destination
    working["destination_clean"] = normalize_destination_series(
        raw_destination
    )

    destinations = (
        working.groupby(
            ["route_id", "direction_id", "destination_clean"],
            as_index=False,
            dropna=False,
        )
        .agg(
            destination_raw=(
                "destination_raw",
                _representative_raw_destination,
            ),
            number_of_trips=("trip_id", "nunique"),
            raw_destination_count=("destination_raw", "nunique"),
        )
        .merge(
            routes[["route_id", "route_name"]],
            on="route_id",
            how="left",
            validate="many_to_one",
        )
        .sort_values(
            [
                "route_name",
                "route_id",
                "direction_id",
                "number_of_trips",
                "destination_clean",
            ],
            ascending=[True, True, True, False, True],
            na_position="last",
        )
        .reset_index(drop=True)
    )

    group_columns = ["route_id", "direction_id"]
    grouped = destinations.groupby(group_columns, dropna=False)
    destinations["trip_share_pct"] = (
        destinations["number_of_trips"]
        / grouped["number_of_trips"].transform("sum")
        * 100
    ).round(4)
    destinations["destination_rank"] = grouped.cumcount() + 1
    destinations["is_primary_destination"] = (
        destinations["destination_rank"].eq(1)
    )
    destinations["destination_count"] = grouped[
        "destination_clean"
    ].transform("size")
    destinations["has_destination_variants"] = destinations[
        "destination_count"
    ].gt(1)

    destinations = destinations[
        [
            "route_id",
            "route_name",
            "direction_id",
            "destination_raw",
            "destination_clean",
            "number_of_trips",
            "trip_share_pct",
            "destination_rank",
            "is_primary_destination",
            "destination_count",
            "has_destination_variants",
            "raw_destination_count",
        ]
    ]

    primary = (
        destinations.loc[
            destinations["is_primary_destination"],
            [
                "route_id",
                "direction_id",
                "destination_clean",
                "destination_count",
                "has_destination_variants",
            ],
        ]
        .rename(columns={"destination_clean": "primary_destination"})
        .reset_index(drop=True)
    )
    return destinations, primary
