from __future__ import annotations

import html
import re
from dataclasses import dataclass
from pathlib import Path

import folium
import pandas as pd
from folium.plugins import Fullscreen, PolyLineTextPath

from redopt.processing.circularity import (
    StopPatternGeometry,
    measure_stop_pattern,
)
from redopt.processing.destinations import normalize_destination_series
from redopt.utils import read_gtfs_csv
from redopt.visualization.map_interface import MAP_INTERFACE_CSS

DIRECTION_COLORS = (
    "#0057B8",
    "#E85D04",
    "#6F42C1",
    "#00875A",
)


@dataclass(frozen=True)
class _RoutePattern:
    direction_id: str
    destination: str
    trip_id: str
    color: str
    line_style: str
    trip_templates: int
    direction_trip_templates: int
    stops: pd.DataFrame

    @property
    def start_stop(self) -> pd.Series:
        return self.stops.iloc[0]

    @property
    def end_stop(self) -> pd.Series:
        return self.stops.iloc[-1]

    @property
    def coordinates(self) -> list[list[float]]:
        return self.stops[["stop_lat", "stop_lon"]].to_numpy().tolist()

    @property
    def trip_share_pct(self) -> float:
        return (
            self.trip_templates
            / self.direction_trip_templates
            * 100
        )

    @property
    def geometry(self) -> StopPatternGeometry:
        return measure_stop_pattern(
            stop_ids=tuple(self.stops["stop_id"].astype(str)),
            latitudes=self.stops["stop_lat"].to_numpy(dtype=float),
            longitudes=self.stops["stop_lon"].to_numpy(dtype=float),
        )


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


def _direction_sort_key(value: str) -> tuple[int, int | str]:
    try:
        return 0, int(value)
    except ValueError:
        return 1, value


def _direction_color(direction_id: str) -> str:
    try:
        color_index = int(direction_id) % len(DIRECTION_COLORS)
    except ValueError:
        color_index = sum(ord(character) for character in direction_id)
        color_index %= len(DIRECTION_COLORS)
    return DIRECTION_COLORS[color_index]


def _clean_display_value(value: object, fallback: str) -> str:
    if pd.isna(value):
        return fallback
    cleaned = str(value).strip()
    return cleaned or fallback


def _representative_patterns(
    selected_trips: pd.DataFrame,
    stop_times: pd.DataFrame,
    stops: pd.DataFrame,
) -> list[_RoutePattern]:
    selected_stop_times = stop_times.loc[
        stop_times["trip_id"].isin(selected_trips["trip_id"])
    ].assign(
        stop_sequence_num=lambda frame: pd.to_numeric(
            frame["stop_sequence"],
            errors="coerce",
        )
    )
    selected_stop_times = selected_stop_times.dropna(
        subset=["stop_sequence_num"]
    ).sort_values(
        ["trip_id", "stop_sequence_num"],
        kind="stable",
    )
    trip_patterns = (
        selected_stop_times.groupby("trip_id", as_index=False)
        .agg(
            stop_pattern=(
                "stop_id",
                lambda values: tuple(values.astype(str)),
            ),
            number_of_stops=("stop_id", "size"),
        )
    )
    candidates = (
        selected_trips.merge(
            trip_patterns,
            on="trip_id",
            how="inner",
            validate="one_to_one",
        )
        .assign(
            trip_id_sort=lambda frame: frame["trip_id"].astype(str),
            direction_id_sort=lambda frame: pd.to_numeric(
                frame["direction_id"],
                errors="coerce",
            ).fillna(999),
        )
    )
    candidates["pattern_trip_templates"] = (
        candidates.groupby(
            ["direction_id", "stop_pattern"],
            dropna=False,
        )["trip_id"].transform("nunique")
    )
    candidates["direction_trip_templates"] = (
        candidates.groupby(
            "direction_id",
            dropna=False,
        )["trip_id"].transform("nunique")
    )
    candidates = (
        candidates
        .sort_values(
            [
                "direction_id_sort",
                "pattern_trip_templates",
                "number_of_stops",
                "trip_id_sort",
            ],
            ascending=[True, False, False, True],
            kind="stable",
        )
        .drop_duplicates("direction_id", keep="first")
    )
    if candidates.empty:
        raise ValueError(
            "Los viajes seleccionados no tienen secuencias de paradas."
        )

    patterns: list[_RoutePattern] = []
    for candidate in candidates.itertuples(index=False):
        trip_id = str(candidate.trip_id)
        direction_id = str(candidate.direction_id)
        route_stops = (
            selected_stop_times.loc[
                selected_stop_times["trip_id"].eq(trip_id)
            ]
            .assign(
                stop_sequence_num=lambda frame: pd.to_numeric(
                    frame["stop_sequence"],
                    errors="coerce",
                )
            )
            .merge(stops, on="stop_id", how="left", validate="many_to_one")
            .sort_values("stop_sequence_num", kind="stable")
        )
        route_stops["stop_lat"] = pd.to_numeric(
            route_stops["stop_lat"],
            errors="coerce",
        )
        route_stops["stop_lon"] = pd.to_numeric(
            route_stops["stop_lon"],
            errors="coerce",
        )
        route_stops = route_stops.dropna(
            subset=["stop_sequence_num", "stop_lat", "stop_lon"]
        ).reset_index(drop=True)
        if len(route_stops) < 2:
            raise ValueError(
                f"El sentido {direction_id} no tiene al menos dos "
                "paradas con coordenadas válidas."
            )

        normalized_destination = normalize_destination_series(
            pd.Series(
                [getattr(candidate, "trip_headsign", pd.NA)],
                dtype="string",
            )
        ).iloc[0]
        destination = (
            _clean_display_value(
                normalized_destination,
                _clean_display_value(
                    route_stops.iloc[-1].get("stop_name"),
                    "Destino no informado",
                ),
            )
        )
        patterns.append(
            _RoutePattern(
                direction_id=direction_id,
                destination=destination,
                trip_id=trip_id,
                color=_direction_color(direction_id),
                line_style=(
                    "solid"
                    if len(patterns) % 2 == 0
                    else "dashed"
                ),
                trip_templates=int(candidate.pattern_trip_templates),
                direction_trip_templates=int(
                    candidate.direction_trip_templates
                ),
                stops=route_stops,
            )
        )
    return sorted(
        patterns,
        key=lambda pattern: _direction_sort_key(pattern.direction_id),
    )


def _terminal_popup(
    *,
    role: str,
    route_id: str,
    pattern: _RoutePattern,
    stop: pd.Series,
) -> str:
    stop_name = html.escape(
        _clean_display_value(stop.get("stop_name"), "Sin nombre")
    )
    stop_id = html.escape(
        _clean_display_value(stop.get("stop_id"), "Sin código")
    )
    time_column = "departure_time" if role == "Inicio" else "arrival_time"
    scheduled_time = html.escape(
        _clean_display_value(stop.get(time_column), "No informada")
    )
    return (
        f"<strong>{role} del sentido "
        f"{html.escape(pattern.direction_id)}</strong><br>"
        f"Recorrido: {html.escape(route_id)}<br>"
        f"Parada: {stop_name}<br>"
        f"Código: {stop_id}<br>"
        f"Hora patrón: {scheduled_time}"
    )


def _terminal_marker(
    *,
    route_map: folium.Map,
    role: str,
    route_id: str,
    pattern: _RoutePattern,
    stop: pd.Series,
    map_center_longitude: float,
) -> None:
    is_start = role == "Inicio"
    is_circular_close = role == "Cierre"
    terminal_class = "start" if is_start else "end"
    short_label = "I" if is_start else "C" if is_circular_close else "T"
    role_label = (
        f"Inicio S{pattern.direction_id}"
        if is_start
        else (
            f"Cierre circular S{pattern.direction_id}"
            if is_circular_close
            else f"Término S{pattern.direction_id}"
        )
    )
    label_on_left = float(stop["stop_lon"]) > map_center_longitude
    side_class = (
        " redopt-terminal-label-left" if label_on_left else ""
    )
    marker_html = (
        '<div class="redopt-terminal '
        f'redopt-terminal-{terminal_class}{side_class}">'
        f'<span class="redopt-terminal-symbol">{short_label}</span>'
        f'<span class="redopt-terminal-label">'
        f"{html.escape(role_label)}</span></div>"
    )
    folium.Marker(
        location=[float(stop["stop_lat"]), float(stop["stop_lon"])],
        tooltip=role_label,
        popup=folium.Popup(
            _terminal_popup(
                role=role,
                route_id=route_id,
                pattern=pattern,
                stop=stop,
            ),
            max_width=340,
        ),
        icon=folium.DivIcon(
            html=marker_html,
            icon_size=(150, 34),
            icon_anchor=((135 if label_on_left else 15), 17),
            class_name="redopt-terminal-wrapper",
        ),
    ).add_to(route_map)


def _map_panel(
    *,
    route_id: str,
    route_name: str,
    patterns: list[_RoutePattern],
) -> str:
    pattern_rows = []
    for pattern in patterns:
        geometry = pattern.geometry
        start_name = html.escape(
            _clean_display_value(
                pattern.start_stop.get("stop_name"),
                "Sin nombre",
            )
        )
        end_name = html.escape(
            _clean_display_value(
                pattern.end_stop.get("stop_name"),
                "Sin nombre",
            )
        )
        dash_class = (
            " redopt-direction-line-dashed"
            if pattern.line_style == "dashed"
            else ""
        )
        terminal_summary = (
            f"<span><b>Inicio de referencia:</b> {start_name}</span>"
            f"<span><b>Cierre del circuito:</b> {end_name}</span>"
            f"<span><b>Separación del cierre:</b> "
            f"{geometry.terminal_distance_km * 1000:.0f} m</span>"
            if geometry.is_circular
            else (
                f"<span><b>Inicio:</b> {start_name}</span>"
                f"<span><b>Término:</b> {end_name}</span>"
            )
        )
        route_type = (
            "Circular (patrón representativo)"
            if geometry.is_circular
            else "Lineal"
        )
        pattern_rows.append(
            '<div class="redopt-direction">'
            '<div class="redopt-direction-heading">'
            f'<span class="redopt-direction-line{dash_class}" '
            f'style="--direction-color:{pattern.color}"></span>'
            f"<strong>Sentido {html.escape(pattern.direction_id)}</strong>"
            f"<span>{len(pattern.stops)} paradas · "
            f"{pattern.trip_templates}/{pattern.direction_trip_templates} "
            "viajes</span>"
            "</div>"
            '<div class="redopt-terminal-summary">'
            f"{terminal_summary}"
            f"<span><b>Tipo:</b> {route_type}</span>"
            f"<span><b>Destino:</b> "
            f"{html.escape(pattern.destination)}</span>"
            f"<span><b>Patrón representado:</b> "
            f"{pattern.trip_share_pct:.1f}% de los viajes del sentido</span>"
            "</div></div>"
        )
    circular_key = (
        '<span><i class="redopt-key-end">C</i> Cierre circular</span>'
        if any(pattern.geometry.is_circular for pattern in patterns)
        else '<span><i class="redopt-key-end">T</i> Término</span>'
    )
    return (
        '<section class="redopt-map-panel" '
        'aria-label="Resumen del recorrido">'
        f"<h1>Recorrido {html.escape(route_id)}</h1>"
        f"<p>{html.escape(route_name)}</p>"
        + "".join(pattern_rows)
        + '<div class="redopt-map-key">'
        '<span><i class="redopt-key-start">I</i> Inicio</span>'
        f"{circular_key}"
        "</div></section>"
    )


def _add_map_interface(
    route_map: folium.Map,
    *,
    route_id: str,
    route_name: str,
    patterns: list[_RoutePattern],
) -> None:
    page_title = html.escape(f"Mapa recorrido {route_id}")
    route_map.get_root().header.add_child(
        folium.Element(f"<title>{page_title}</title>")
    )
    route_map.get_root().header.add_child(
        folium.Element(MAP_INTERFACE_CSS)
    )
    route_map.get_root().html.add_child(
        folium.Element(
            _map_panel(
                route_id=route_id,
                route_name=route_name,
                patterns=patterns,
            )
        )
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

    patterns = _representative_patterns(
        selected_trips,
        stop_times,
        stops,
    )
    all_stops = pd.concat(
        [pattern.stops for pattern in patterns],
        ignore_index=True,
    )
    center = [
        float(all_stops["stop_lat"].mean()),
        float(all_stops["stop_lon"].mean()),
    ]
    route_map = folium.Map(
        location=center,
        zoom_start=12,
        control_scale=True,
        tiles=None,
    )
    folium.TileLayer(
        tiles="CartoDB positron",
        name="Mapa claro",
        control=True,
        show=True,
    ).add_to(route_map)
    folium.TileLayer(
        tiles="OpenStreetMap",
        name="Mapa de calles",
        control=True,
        show=False,
    ).add_to(route_map)
    Fullscreen(
        position="topleft",
        title="Pantalla completa",
        title_cancel="Salir de pantalla completa",
        force_separate_button=True,
    ).add_to(route_map)

    route_name = _clean_display_value(
        route.get("route_long_name"),
        _clean_display_value(
            route.get("route_short_name"),
            route_id,
        ),
    )
    resolved_directions = [
        pattern.direction_id for pattern in patterns
    ]
    map_label = (
        f"Recorrido {route_id} | Sentido {resolved_directions[0]}"
        if len(patterns) == 1
        else (
            f"Recorrido {route_id} | Sentidos "
            + " y ".join(resolved_directions)
        )
    )
    if resolved_destination is not None:
        map_label += f" | Destino {resolved_destination}"
    _add_map_interface(
        route_map,
        route_id=route_id,
        route_name=route_name,
        patterns=patterns,
    )

    for pattern in patterns:
        folium.PolyLine(
            pattern.coordinates,
            color="#172033",
            weight=12,
            opacity=0.68,
            interactive=False,
        ).add_to(route_map)
        folium.PolyLine(
            pattern.coordinates,
            color="#ffffff",
            weight=9,
            opacity=0.95,
            interactive=False,
        ).add_to(route_map)

    for pattern in patterns:
        direction_name = (
            f"Sentido {pattern.direction_id}: {pattern.destination}"
        )
        route_layer = folium.FeatureGroup(
            name=direction_name,
            overlay=True,
            show=True,
        )
        route_line = folium.PolyLine(
            pattern.coordinates,
            color=pattern.color,
            weight=6,
            opacity=1,
            dash_array=(
                "13 9" if pattern.line_style == "dashed" else None
            ),
            tooltip=html.escape(f"{map_label} | {direction_name}"),
        ).add_to(route_layer)
        PolyLineTextPath(
            route_line,
            "   ▶   ",
            repeat=True,
            offset=8,
            attributes={
                "fill": pattern.color,
                "font-size": "13",
                "font-weight": "700",
            },
        ).add_to(route_layer)
        route_layer.add_to(route_map)

        stop_layer = folium.FeatureGroup(
            name=f"Paradas del sentido {pattern.direction_id}",
            overlay=True,
            show=True,
        )
        for _, row in pattern.stops.iterrows():
            sequence_number = int(row["stop_sequence_num"])
            stop_name = html.escape(
                _clean_display_value(
                    row.get("stop_name"),
                    "Sin nombre",
                )
            )
            stop_id = html.escape(
                _clean_display_value(
                    row.get("stop_id"),
                    "Sin código",
                )
            )
            popup = (
                f"<strong>Sentido {html.escape(pattern.direction_id)} · "
                f"Parada {sequence_number}</strong><br>"
                f"{stop_name}<br>"
                f"Código: {stop_id}<br>"
                "Llegada patrón: "
                f"{html.escape(_clean_display_value(
                    row.get('arrival_time'),
                    'No informada',
                ))}"
            )
            folium.CircleMarker(
                [float(row["stop_lat"]), float(row["stop_lon"])],
                radius=3.5,
                color="#ffffff",
                weight=1.5,
                fill=True,
                fill_color=pattern.color,
                fill_opacity=1,
                popup=folium.Popup(popup, max_width=320),
                tooltip=(
                    f"S{pattern.direction_id} · {sequence_number}. "
                    f"{_clean_display_value(row.get('stop_name'), '')}"
                ),
            ).add_to(stop_layer)
        stop_layer.add_to(route_map)

    for pattern in patterns:
        end_role = (
            "Cierre" if pattern.geometry.is_circular else "Término"
        )
        _terminal_marker(
            route_map=route_map,
            role="Inicio",
            route_id=route_id,
            pattern=pattern,
            stop=pattern.start_stop,
            map_center_longitude=float(center[1]),
        )
        _terminal_marker(
            route_map=route_map,
            role=end_role,
            route_id=route_id,
            pattern=pattern,
            stop=pattern.end_stop,
            map_center_longitude=float(center[1]),
        )

    folium.LayerControl(
        position="bottomright",
        collapsed=False,
    ).add_to(route_map)

    output_dir.mkdir(parents=True, exist_ok=True)
    direction_token = (
        f"direction_{resolved_directions[0]}"
        if len(patterns) == 1
        else "all_directions"
    )
    filename = f"route_{_safe_filename(route_query)}_{direction_token}"
    if resolved_destination is not None:
        filename += f"_destination_{_safe_filename(resolved_destination)}"
    output_path = output_dir / f"{filename}.html"
    route_map.fit_bounds(
        [
            [all_stops["stop_lat"].min(), all_stops["stop_lon"].min()],
            [all_stops["stop_lat"].max(), all_stops["stop_lon"].max()],
        ],
        padding=(36, 36),
    )
    route_map.save(output_path)
    return output_path
