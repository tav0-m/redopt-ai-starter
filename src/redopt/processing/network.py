from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

from redopt.processing.circularity import build_route_circularity
from redopt.processing.destinations import build_route_direction_destinations
from redopt.utils import gtfs_time_to_seconds, read_gtfs_csv


EARTH_RADIUS_KM = 6371.0088


def _route_name(routes: pd.DataFrame) -> pd.Series:
    short = routes.get(
        "route_short_name", pd.Series(index=routes.index, dtype="object")
    )
    long_name = routes.get(
        "route_long_name", pd.Series(index=routes.index, dtype="object")
    )
    return short.fillna(long_name).fillna(routes["route_id"]).astype(str)


def _distance_by_group(
    frame: pd.DataFrame,
    group_columns: list[str],
    latitude_column: str,
    longitude_column: str,
    order_columns: list[str],
    output_column: str,
) -> pd.DataFrame:
    """Suma distancias Haversine de forma vectorizada dentro de cada grupo."""
    if frame.empty:
        return pd.DataFrame(columns=[*group_columns, output_column])

    ordered = frame.sort_values([*group_columns, *order_columns]).copy()
    previous = ordered.groupby(
        group_columns,
        sort=False,
        dropna=False,
    )[[latitude_column, longitude_column]].shift()

    lat1 = np.radians(previous[latitude_column].to_numpy(dtype=float))
    lon1 = np.radians(previous[longitude_column].to_numpy(dtype=float))
    lat2 = np.radians(ordered[latitude_column].to_numpy(dtype=float))
    lon2 = np.radians(ordered[longitude_column].to_numpy(dtype=float))
    delta_lat = lat2 - lat1
    delta_lon = lon2 - lon1
    haversine = (
        np.sin(delta_lat / 2) ** 2
        + np.cos(lat1) * np.cos(lat2) * np.sin(delta_lon / 2) ** 2
    )
    ordered["_segment_distance_km"] = (
        2
        * EARTH_RADIUS_KM
        * np.arcsin(np.sqrt(np.clip(haversine, 0, 1)))
    )

    return (
        ordered.groupby(
            group_columns,
            as_index=False,
            sort=False,
            dropna=False,
        )["_segment_distance_km"]
        .sum(min_count=1)
        .rename(columns={"_segment_distance_km": output_column})
    )


def _shape_distances(
    gtfs_dir: Path,
    used_shape_ids: pd.Series,
) -> pd.DataFrame:
    shapes_path = gtfs_dir / "shapes.txt"
    if not shapes_path.exists() or used_shape_ids.empty:
        return pd.DataFrame(columns=["shape_id", "distance_km"])

    shapes = read_gtfs_csv(
        shapes_path,
        usecols=[
            "shape_id",
            "shape_pt_lat",
            "shape_pt_lon",
            "shape_pt_sequence",
        ],
    )
    shapes = shapes.loc[shapes["shape_id"].isin(used_shape_ids)].copy()
    shapes["shape_pt_lat_num"] = pd.to_numeric(
        shapes["shape_pt_lat"], errors="coerce"
    )
    shapes["shape_pt_lon_num"] = pd.to_numeric(
        shapes["shape_pt_lon"], errors="coerce"
    )
    shapes["shape_pt_sequence_num"] = pd.to_numeric(
        shapes["shape_pt_sequence"], errors="coerce"
    )
    return _distance_by_group(
        frame=shapes,
        group_columns=["shape_id"],
        latitude_column="shape_pt_lat_num",
        longitude_column="shape_pt_lon_num",
        order_columns=["shape_pt_sequence_num"],
        output_column="distance_km",
    )


def _trip_distances(
    trips: pd.DataFrame,
    sequence: pd.DataFrame,
    gtfs_dir: Path,
) -> pd.DataFrame:
    columns = ["trip_id", "route_id", "direction_id"]
    if "shape_id" in trips.columns:
        columns.append("shape_id")
    trip_distances = trips[columns].drop_duplicates("trip_id").copy()
    trip_distances["distance_km"] = np.nan
    trip_distances["distance_source"] = pd.Series(
        pd.NA,
        index=trip_distances.index,
        dtype="string",
    )

    if "shape_id" in trip_distances.columns:
        used_shape_ids = trip_distances["shape_id"].dropna().drop_duplicates()
        shape_distances = _shape_distances(gtfs_dir, used_shape_ids)
        trip_distances = trip_distances.drop(columns=["distance_km"]).merge(
            shape_distances,
            on="shape_id",
            how="left",
            validate="many_to_one",
        )
        has_shape_distance = trip_distances["distance_km"].notna()
        trip_distances.loc[has_shape_distance, "distance_source"] = "shape"

    missing_distance = trip_distances["distance_km"].isna()
    if missing_distance.any():
        missing_trip_ids = trip_distances.loc[missing_distance, "trip_id"]
        fallback_sequence = sequence.loc[
            sequence["trip_id"].isin(missing_trip_ids)
        ]
        fallback_distances = _distance_by_group(
            frame=fallback_sequence,
            group_columns=["trip_id"],
            latitude_column="stop_lat_num",
            longitude_column="stop_lon_num",
            order_columns=["stop_sequence_num"],
            output_column="stop_sequence_distance_km",
        )
        trip_distances = trip_distances.merge(
            fallback_distances,
            on="trip_id",
            how="left",
            validate="one_to_one",
        )
        use_fallback = (
            trip_distances["distance_km"].isna()
            & trip_distances["stop_sequence_distance_km"].notna()
        )
        trip_distances.loc[use_fallback, "distance_km"] = trip_distances.loc[
            use_fallback, "stop_sequence_distance_km"
        ]
        trip_distances.loc[
            use_fallback, "distance_source"
        ] = "stop_sequence"
        trip_distances = trip_distances.drop(
            columns=["stop_sequence_distance_km"]
        )

    return trip_distances[
        [
            "trip_id",
            "route_id",
            "direction_id",
            "distance_km",
            "distance_source",
        ]
    ]


def _summarize_distance_source(values: pd.Series) -> str:
    sources = values.dropna().unique()
    if len(sources) == 0:
        return "unavailable"
    if len(sources) == 1:
        return str(sources[0])
    return "mixed"


def build_network_tables(gtfs_dir: Path, processed_dir: Path) -> dict[str, Path]:
    processed_dir.mkdir(parents=True, exist_ok=True)

    routes = read_gtfs_csv(gtfs_dir / "routes.txt")
    trips = read_gtfs_csv(gtfs_dir / "trips.txt")
    stops = read_gtfs_csv(gtfs_dir / "stops.txt")
    stop_times = read_gtfs_csv(gtfs_dir / "stop_times.txt")

    routes["route_name"] = _route_name(routes)
    if "direction_id" not in trips.columns:
        trips["direction_id"] = "0"
    destinations, primary_destinations = build_route_direction_destinations(
        trips,
        routes,
    )

    stop_times["stop_sequence_num"] = pd.to_numeric(
        stop_times["stop_sequence"], errors="coerce"
    )
    stop_times["arrival_seconds"] = stop_times["arrival_time"].map(
        gtfs_time_to_seconds
    )
    stop_times["departure_seconds"] = stop_times["departure_time"].map(
        gtfs_time_to_seconds
    )
    stops["stop_lat_num"] = pd.to_numeric(stops["stop_lat"], errors="coerce")
    stops["stop_lon_num"] = pd.to_numeric(stops["stop_lon"], errors="coerce")

    trip_columns = ["trip_id", "route_id", "service_id", "direction_id"]
    if "shape_id" in trips.columns:
        trip_columns.append("shape_id")

    sequence = (
        stop_times.merge(
            trips[trip_columns],
            on="trip_id",
            how="left",
            validate="many_to_one",
        )
        .merge(
            stops[["stop_id", "stop_name", "stop_lat_num", "stop_lon_num"]],
            on="stop_id",
            how="left",
            validate="many_to_one",
        )
        .merge(
            routes[["route_id", "route_name"]],
            on="route_id",
            how="left",
            validate="many_to_one",
        )
        .sort_values(["route_id", "trip_id", "stop_sequence_num"])
    )

    trip_stats = (
        sequence.groupby(
            ["trip_id", "route_id", "route_name", "direction_id"],
            dropna=False,
        )
        .agg(
            first_departure_seconds=("departure_seconds", "min"),
            last_arrival_seconds=("arrival_seconds", "max"),
            number_of_stops=("stop_id", "size"),
        )
        .reset_index()
    )
    trip_stats["scheduled_duration_min"] = (
        trip_stats["last_arrival_seconds"]
        - trip_stats["first_departure_seconds"]
    ) / 60

    trip_distances = _trip_distances(trips, sequence, gtfs_dir)

    representative_distance = (
        trip_distances.groupby(
            ["route_id", "direction_id"], as_index=False
        ).agg(
            distance_km=("distance_km", "median"),
            distance_coverage_pct=(
                "distance_km",
                lambda values: float(values.notna().mean() * 100),
            ),
            distance_source=(
                "distance_source",
                _summarize_distance_source,
            ),
        )
    )

    route_summary = (
        trip_stats.groupby(
            ["route_id", "route_name", "direction_id"], as_index=False
        )
        .agg(
            scheduled_trips=("trip_id", "nunique"),
            median_stops=("number_of_stops", "median"),
            median_duration_min=("scheduled_duration_min", "median"),
            first_departure_seconds=("first_departure_seconds", "min"),
            last_arrival_seconds=("last_arrival_seconds", "max"),
        )
        .merge(
            representative_distance,
            on=["route_id", "direction_id"],
            how="left",
        )
        .sort_values(["route_name", "direction_id"])
    )

    route_catalog = (
        trips[["route_id", "direction_id", "trip_id"]]
        .merge(routes[["route_id", "route_name"]], on="route_id", how="left")
        .groupby(["route_id", "route_name", "direction_id"], as_index=False)
        .agg(number_of_trips=("trip_id", "nunique"))
        .merge(
            primary_destinations,
            on=["route_id", "direction_id"],
            how="left",
            validate="one_to_one",
        )
        .sort_values(["route_name", "direction_id"])
    )
    circularity = build_route_circularity(
        sequence=sequence,
        route_catalog=route_catalog,
        trip_distances=trip_distances,
    )
    circularity_fields = [
        "route_id",
        "direction_id",
        "circularity_status",
        "circularity_evidence",
        "circular_trip_share_pct",
        "median_terminal_distance_km",
        "load_profile_model_status",
        "automatic_profile_model_change_allowed",
    ]
    route_catalog = route_catalog.merge(
        circularity[circularity_fields],
        on=["route_id", "direction_id"],
        how="left",
        validate="one_to_one",
    )
    route_summary = route_summary.merge(
        circularity[circularity_fields],
        on=["route_id", "direction_id"],
        how="left",
        validate="one_to_one",
    )

    catalog_path = processed_dir / "route_catalog.csv"
    destinations_path = processed_dir / "route_direction_destinations.csv"
    summary_path = processed_dir / "route_summary.csv"
    sequence_path = processed_dir / "trip_stop_sequence.parquet"
    circularity_path = processed_dir / "route_circularity.csv"

    route_catalog.to_csv(catalog_path, index=False, encoding="utf-8-sig")
    destinations.to_csv(
        destinations_path,
        index=False,
        encoding="utf-8-sig",
    )
    route_summary.to_csv(summary_path, index=False, encoding="utf-8-sig")
    circularity.to_csv(
        circularity_path,
        index=False,
        encoding="utf-8-sig",
    )
    try:
        sequence.to_parquet(sequence_path, index=False)
        final_sequence_path = sequence_path
    except ImportError:
        final_sequence_path = processed_dir / "trip_stop_sequence.csv.gz"
        sequence.to_csv(
            final_sequence_path,
            index=False,
            encoding="utf-8",
            compression="gzip",
        )

    return {
        "catálogo de recorridos": catalog_path,
        "destinos por recorrido": destinations_path,
        "resumen de recorridos": summary_path,
        "circularidad de recorridos": circularity_path,
        "secuencia de paradas": final_sequence_path,
    }
