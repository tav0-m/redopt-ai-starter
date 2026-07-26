from __future__ import annotations

import html
import re
from pathlib import Path

import folium
import pandas as pd

from redopt.processing.destinations import normalize_destination_series
from redopt.utils import read_gtfs_csv


def _safe_filename(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "_", value.strip())
    return cleaned[:100] or "route"


def _available_direction_text(trips: pd.DataFrame) -> str:
    details: list[str] = []
    normalized_direction = trips["direction_id"].fillna("0").astype(str)
    for available_direction in sorted(normalized_direction.unique()):
        direction_trips = trips.loc[
            normalized_direction.eq(available_direction)
        ]
        headsigns = (
            direction_trips.get(
                "trip_headsign",
                pd.Series(index=direction_trips.index, dtype="object"),
            )
            .dropna()
            .astype(str)
            .map(
                lambda value: value.replace("\ufffd", "")
                .lstrip("©")
                .strip()
            )
        )
        headsigns = [value for value in headsigns.unique() if value]
        destination = " / ".join(headsigns)
        label = f"{available_direction} ({destination})" if destination else (
            available_direction
        )
        details.append(f"{label}: {len(direction_trips)} viajes")
    return "; ".join(details)


def _normalized_trip_destinations(trips: pd.DataFrame) -> pd.Series:
    raw_destinations = trips.get(
        "trip_headsign",
        pd.Series(pd.NA, index=trips.index, dtype="string"),
    )
    return normalize_destination_series(raw_destinations)


def _available_destination_text(trips: pd.DataFrame) -> str:
    destinations = _normalized_trip_destinations(trips).dropna()
    if destinations.empty:
        return "sin destinos informados"
    counts = destinations.value_counts()
    return "; ".join(
        f"{destination}: {count} viajes"
        for destination, count in counts.items()
    )


def create_route_map(
    gtfs_dir: Path,
    output_dir: Path,
    route_query: str,
    direction_id: str | None = None,
    destination_query: str | None = None,
) -> Path:
    routes = read_gtfs_csv(gtfs_dir / "routes.txt")
    trips = read_gtfs_csv(gtfs_dir / "trips.txt")
    stop_times = read_gtfs_csv(gtfs_dir / "stop_times.txt")
    stops = read_gtfs_csv(gtfs_dir / "stops.txt")

    if "direction_id" not in trips.columns:
        trips["direction_id"] = "0"

    short_name = routes.get(
        "route_short_name", pd.Series(index=routes.index, dtype="object")
    ).fillna("")
    long_name = routes.get(
        "route_long_name", pd.Series(index=routes.index, dtype="object")
    ).fillna("")

    exact = (
        routes["route_id"].astype(str).str.casefold().eq(route_query.casefold())
        | short_name.astype(str).str.casefold().eq(route_query.casefold())
    )
    candidates = routes.loc[exact].copy()

    if candidates.empty:
        contains = (
            routes["route_id"].astype(str).str.contains(
                route_query, case=False, na=False, regex=False
            )
            | short_name.astype(str).str.contains(
                route_query, case=False, na=False, regex=False
            )
            | long_name.astype(str).str.contains(
                route_query, case=False, na=False, regex=False
            )
        )
        candidates = routes.loc[contains].copy()

    if candidates.empty:
        raise ValueError(f"No se encontró un recorrido para '{route_query}'.")

    route = candidates.iloc[0]
    route_id = str(route["route_id"])
    route_trips = trips.loc[
        trips["route_id"].astype(str).eq(route_id)
    ].copy()
    selected_trips = route_trips

    if direction_id is not None:
        selected_trips = selected_trips.loc[
            selected_trips["direction_id"].astype(str).eq(str(direction_id))
        ]
    if selected_trips.empty:
        available = _available_direction_text(route_trips)
        raise ValueError(
            f"El recorrido {route_id} no tiene viajes para direction_id="
            f"{direction_id}. Sentidos disponibles: {available}."
        )

    resolved_destination: str | None = None
    if destination_query is not None:
        normalized_query = normalize_destination_series(
            pd.Series([destination_query], dtype="string")
        ).iloc[0]
        if pd.isna(normalized_query):
            raise ValueError("El destino no puede estar vacío.")

        trip_destinations = _normalized_trip_destinations(selected_trips)
        destination_mask = (
            trip_destinations.str.casefold()
            .eq(str(normalized_query).casefold())
            .fillna(False)
        )
        destination_trips = selected_trips.loc[destination_mask].copy()
        if destination_trips.empty:
            available = _available_destination_text(selected_trips)
            direction_text = (
                f" y sentido {direction_id}"
                if direction_id is not None
                else ""
            )
            raise ValueError(
                f"El recorrido {route_id}{direction_text} no tiene viajes "
                f"para el destino '{destination_query}'. Destinos "
                f"disponibles: {available}."
            )

        destination_directions = (
            destination_trips["direction_id"].astype(str).unique()
        )
        if direction_id is None and len(destination_directions) > 1:
            available_directions = ", ".join(
                sorted(destination_directions)
            )
            raise ValueError(
                f"El destino '{destination_query}' existe en más de un "
                "sentido. Indica --direction. Sentidos disponibles: "
                f"{available_directions}."
            )

        selected_trips = destination_trips
        resolved_destination = str(
            _normalized_trip_destinations(selected_trips).mode().iloc[0]
        )

    trip_sizes = (
        stop_times.loc[stop_times["trip_id"].isin(selected_trips["trip_id"])]
        .groupby("trip_id")
        .size()
        .rename("number_of_stops")
        .reset_index()
        .assign(trip_id_sort=lambda frame: frame["trip_id"].astype(str))
        .sort_values(
            ["number_of_stops", "trip_id_sort"],
            ascending=[False, True],
            kind="stable",
        )
    )
    representative_trip_id = trip_sizes.iloc[0]["trip_id"]
    representative_trip = selected_trips.loc[
        selected_trips["trip_id"].eq(representative_trip_id)
    ].iloc[0]

    route_stops = (
        stop_times.loc[stop_times["trip_id"].eq(representative_trip_id)]
        .assign(
            stop_sequence_num=lambda frame: pd.to_numeric(
                frame["stop_sequence"], errors="coerce"
            )
        )
        .merge(stops, on="stop_id", how="left", validate="many_to_one")
        .sort_values("stop_sequence_num")
    )
    route_stops["stop_lat"] = pd.to_numeric(
        route_stops["stop_lat"], errors="coerce"
    )
    route_stops["stop_lon"] = pd.to_numeric(
        route_stops["stop_lon"], errors="coerce"
    )
    route_stops = route_stops.dropna(subset=["stop_lat", "stop_lon"])

    if route_stops.empty:
        raise ValueError("No existen coordenadas válidas para este recorrido.")

    center = [
        float(route_stops["stop_lat"].mean()),
        float(route_stops["stop_lon"].mean()),
    ]
    route_map = folium.Map(location=center, zoom_start=12, control_scale=True)
    resolved_direction = str(representative_trip["direction_id"])
    map_label = f"Recorrido {route_id} | Sentido {resolved_direction}"
    if resolved_destination is not None:
        map_label += f" | Destino {resolved_destination}"

    title = html.escape(map_label)
    route_map.get_root().html.add_child(
        folium.Element(
            '<div style="position: fixed; top: 10px; left: 50%; '
            "transform: translateX(-50%); z-index: 9999; "
            "background: white; padding: 8px 14px; "
            'border: 1px solid #777; border-radius: 4px;">'
            f"<b>{title}</b></div>"
        )
    )

    coordinates = route_stops[["stop_lat", "stop_lon"]].values.tolist()
    folium.PolyLine(
        coordinates,
        weight=5,
        opacity=0.8,
        tooltip=title,
    ).add_to(route_map)

    for _, row in route_stops.iterrows():
        sequence_number = int(row["stop_sequence_num"])
        stop_name = html.escape(str(row.get("stop_name", "Sin nombre")))
        popup = (
            f"<b>{sequence_number}. {stop_name}</b><br>"
            f"stop_id: {html.escape(str(row['stop_id']))}<br>"
            f"llegada: {html.escape(str(row.get('arrival_time', '')))}"
        )
        folium.CircleMarker(
            [row["stop_lat"], row["stop_lon"]],
            radius=4,
            weight=1,
            fill=True,
            fill_opacity=0.9,
            popup=folium.Popup(popup, max_width=320),
            tooltip=f"{sequence_number}. {row.get('stop_name', '')}",
        ).add_to(route_map)

    output_dir.mkdir(parents=True, exist_ok=True)
    filename = (
        f"route_{_safe_filename(route_query)}"
        f"_direction_{resolved_direction}"
    )
    if resolved_destination is not None:
        filename += f"_destination_{_safe_filename(resolved_destination)}"
    output_path = output_dir / f"{filename}.html"
    route_map.fit_bounds(
        [
            [route_stops["stop_lat"].min(), route_stops["stop_lon"].min()],
            [route_stops["stop_lat"].max(), route_stops["stop_lon"].max()],
        ]
    )
    route_map.save(output_path)
    return output_path
