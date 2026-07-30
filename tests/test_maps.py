from pathlib import Path

import pandas as pd
import pytest

from redopt.visualization.maps import create_route_map


def _write_map_gtfs(gtfs_dir: Path) -> None:
    gtfs_dir.mkdir()
    pd.DataFrame(
        [
            {
                "route_id": "B03",
                "route_short_name": "B03",
                "route_long_name": "Miraflores - Cerro Blanco",
            }
        ]
    ).to_csv(gtfs_dir / "routes.txt", index=False)
    pd.DataFrame(
        [
            {
                "route_id": "B03",
                "service_id": "S1",
                "trip_id": "T1",
                "direction_id": "0",
                "trip_headsign": "Miraflores - Cerro Blanco",
            }
        ]
    ).to_csv(gtfs_dir / "trips.txt", index=False)
    pd.DataFrame(
        [
            {
                "stop_id": "A",
                "stop_name": "Stop A",
                "stop_lat": "-33.43",
                "stop_lon": "-70.65",
            },
            {
                "stop_id": "B",
                "stop_name": "Stop B",
                "stop_lat": "-33.44",
                "stop_lon": "-70.64",
            },
        ]
    ).to_csv(gtfs_dir / "stops.txt", index=False)
    pd.DataFrame(
        [
            {
                "trip_id": "T1",
                "arrival_time": "08:00:00",
                "departure_time": "08:00:00",
                "stop_id": "A",
                "stop_sequence": "1",
            },
            {
                "trip_id": "T1",
                "arrival_time": "08:10:00",
                "departure_time": "08:10:00",
                "stop_id": "B",
                "stop_sequence": "2",
            },
        ]
    ).to_csv(gtfs_dir / "stop_times.txt", index=False)


def _add_second_direction(gtfs_dir: Path) -> None:
    trips = pd.read_csv(gtfs_dir / "trips.txt", dtype="string")
    trips = pd.concat(
        [
            trips,
            pd.DataFrame(
                [
                    {
                        "route_id": "B03",
                        "service_id": "S1",
                        "trip_id": "T2",
                        "direction_id": "1",
                        "trip_headsign": "Cerro Blanco - Miraflores",
                    }
                ]
            ),
        ],
        ignore_index=True,
    )
    trips.to_csv(gtfs_dir / "trips.txt", index=False)

    stops = pd.read_csv(gtfs_dir / "stops.txt", dtype="string")
    stops = pd.concat(
        [
            stops,
            pd.DataFrame(
                [
                    {
                        "stop_id": "C",
                        "stop_name": "Stop C",
                        "stop_lat": "-33.45",
                        "stop_lon": "-70.63",
                    },
                    {
                        "stop_id": "D",
                        "stop_name": "Stop D",
                        "stop_lat": "-33.46",
                        "stop_lon": "-70.62",
                    },
                ]
            ),
        ],
        ignore_index=True,
    )
    stops.to_csv(gtfs_dir / "stops.txt", index=False)

    stop_times = pd.read_csv(
        gtfs_dir / "stop_times.txt",
        dtype="string",
    )
    stop_times = pd.concat(
        [
            stop_times,
            pd.DataFrame(
                [
                    {
                        "trip_id": "T2",
                        "arrival_time": "09:00:00",
                        "departure_time": "09:00:00",
                        "stop_id": "C",
                        "stop_sequence": "1",
                    },
                    {
                        "trip_id": "T2",
                        "arrival_time": "09:10:00",
                        "departure_time": "09:10:00",
                        "stop_id": "D",
                        "stop_sequence": "2",
                    },
                ]
            ),
        ],
        ignore_index=True,
    )
    stop_times.to_csv(gtfs_dir / "stop_times.txt", index=False)


def _add_pattern_variants(gtfs_dir: Path) -> None:
    trips = pd.read_csv(gtfs_dir / "trips.txt", dtype="string")
    trips = pd.concat(
        [
            trips,
            pd.DataFrame(
                [
                    {
                        "route_id": "B03",
                        "service_id": "S1",
                        "trip_id": trip_id,
                        "direction_id": "0",
                        "trip_headsign": "Miraflores - Cerro Blanco",
                    }
                    for trip_id in ["T2", "T3"]
                ]
            ),
        ],
        ignore_index=True,
    )
    trips.to_csv(gtfs_dir / "trips.txt", index=False)

    stops = pd.read_csv(gtfs_dir / "stops.txt", dtype="string")
    stops = pd.concat(
        [
            stops,
            pd.DataFrame(
                [
                    {
                        "stop_id": "C",
                        "stop_name": "Rare variant stop",
                        "stop_lat": "-33.445",
                        "stop_lon": "-70.635",
                    }
                ]
            ),
        ],
        ignore_index=True,
    )
    stops.to_csv(gtfs_dir / "stops.txt", index=False)

    stop_times = pd.read_csv(
        gtfs_dir / "stop_times.txt",
        dtype="string",
    )
    stop_times = pd.concat(
        [
            stop_times,
            pd.DataFrame(
                [
                    {
                        "trip_id": "T2",
                        "arrival_time": time,
                        "departure_time": time,
                        "stop_id": stop_id,
                        "stop_sequence": sequence,
                    }
                    for stop_id, sequence, time in [
                        ("A", "1", "09:00:00"),
                        ("B", "2", "09:10:00"),
                    ]
                ]
                + [
                    {
                        "trip_id": "T3",
                        "arrival_time": time,
                        "departure_time": time,
                        "stop_id": stop_id,
                        "stop_sequence": sequence,
                    }
                    for stop_id, sequence, time in [
                        ("A", "1", "10:00:00"),
                        ("C", "2", "10:05:00"),
                        ("B", "3", "10:10:00"),
                    ]
                ]
            ),
        ],
        ignore_index=True,
    )
    stop_times.to_csv(gtfs_dir / "stop_times.txt", index=False)


def _close_primary_direction(gtfs_dir: Path) -> None:
    stop_times = pd.read_csv(
        gtfs_dir / "stop_times.txt",
        dtype="string",
    )
    stop_times = pd.concat(
        [
            stop_times,
            pd.DataFrame(
                [
                    {
                        "trip_id": "T1",
                        "arrival_time": "08:20:00",
                        "departure_time": "08:20:00",
                        "stop_id": "A",
                        "stop_sequence": "3",
                    }
                ]
            ),
        ],
        ignore_index=True,
    )
    stop_times.to_csv(gtfs_dir / "stop_times.txt", index=False)


def test_invalid_direction_lists_available_options(
    workspace_tmp_path: Path,
) -> None:
    gtfs_dir = workspace_tmp_path / "gtfs"
    _write_map_gtfs(gtfs_dir)

    with pytest.raises(ValueError) as error:
        create_route_map(
            gtfs_dir=gtfs_dir,
            output_dir=workspace_tmp_path / "maps",
            route_query="B03",
            direction_id="1",
        )

    message = str(error.value)
    assert "direction_id=1" in message
    assert "0 (Miraflores - Cerro Blanco): 1 viajes" in message


def test_valid_direction_creates_map(workspace_tmp_path: Path) -> None:
    gtfs_dir = workspace_tmp_path / "gtfs"
    _write_map_gtfs(gtfs_dir)

    output = create_route_map(
        gtfs_dir=gtfs_dir,
        output_dir=workspace_tmp_path / "maps",
        route_query="B03",
        direction_id="0",
    )

    assert output.name == "route_B03_direction_0.html"
    assert output.exists()
    html_content = output.read_text(encoding="utf-8")
    assert "Inicio del sentido 0" in html_content
    assert "Término del sentido 0" in html_content
    assert "Inicio:</b> Stop A" in html_content
    assert "Término:</b> Stop B" in html_content
    assert "redopt-terminal-start" in html_content
    assert "redopt-terminal-end" in html_content
    assert "redopt-terminal-label-left" in html_content


def test_destination_creates_identified_map(
    workspace_tmp_path: Path,
) -> None:
    gtfs_dir = workspace_tmp_path / "gtfs"
    _write_map_gtfs(gtfs_dir)

    output = create_route_map(
        gtfs_dir=gtfs_dir,
        output_dir=workspace_tmp_path / "maps",
        route_query="B03",
        direction_id="0",
        destination_query="miraflores - cerro blanco",
    )

    assert output.name == (
        "route_B03_direction_0"
        "_destination_Miraflores_-_Cerro_Blanco.html"
    )
    assert output.exists()
    html_content = output.read_text(encoding="utf-8")
    assert (
        "Recorrido B03 | Sentido 0 | "
        "Destino Miraflores - Cerro Blanco"
    ) in html_content


def test_invalid_destination_lists_available_options(
    workspace_tmp_path: Path,
) -> None:
    gtfs_dir = workspace_tmp_path / "gtfs"
    _write_map_gtfs(gtfs_dir)

    with pytest.raises(ValueError) as error:
        create_route_map(
            gtfs_dir=gtfs_dir,
            output_dir=workspace_tmp_path / "maps",
            route_query="B03",
            direction_id="0",
            destination_query="Destino inexistente",
        )

    message = str(error.value)
    assert "Destino inexistente" in message
    assert "Miraflores - Cerro Blanco: 1 viajes" in message


def test_map_without_direction_shows_and_differentiates_both_directions(
    workspace_tmp_path: Path,
) -> None:
    gtfs_dir = workspace_tmp_path / "gtfs"
    _write_map_gtfs(gtfs_dir)
    _add_second_direction(gtfs_dir)

    output = create_route_map(
        gtfs_dir=gtfs_dir,
        output_dir=workspace_tmp_path / "maps",
        route_query="B03",
    )

    assert output.name == "route_B03_all_directions.html"
    html_content = output.read_text(encoding="utf-8")
    assert "Sentido 0" in html_content
    assert "Sentido 1" in html_content
    assert "Stop A" in html_content
    assert "Stop B" in html_content
    assert "Stop C" in html_content
    assert "Stop D" in html_content
    assert "#0057B8" in html_content
    assert "#E85D04" in html_content
    assert '"dashArray": "13 9"' in html_content
    assert "\\u25b6" in html_content


def test_map_uses_dominant_pattern_instead_of_longest_rare_variant(
    workspace_tmp_path: Path,
) -> None:
    gtfs_dir = workspace_tmp_path / "gtfs"
    _write_map_gtfs(gtfs_dir)
    _add_pattern_variants(gtfs_dir)

    output = create_route_map(
        gtfs_dir=gtfs_dir,
        output_dir=workspace_tmp_path / "maps",
        route_query="B03",
        direction_id="0",
    )

    html_content = output.read_text(encoding="utf-8")
    assert "2 paradas · 2/3 viajes" in html_content
    assert "66.7% de los viajes del sentido" in html_content
    assert "Rare variant stop" not in html_content


def test_circular_map_identifies_reference_start_and_closure(
    workspace_tmp_path: Path,
) -> None:
    gtfs_dir = workspace_tmp_path / "gtfs"
    _write_map_gtfs(gtfs_dir)
    _close_primary_direction(gtfs_dir)

    output = create_route_map(
        gtfs_dir=gtfs_dir,
        output_dir=workspace_tmp_path / "maps",
        route_query="B03",
        direction_id="0",
    )

    html_content = output.read_text(encoding="utf-8")
    assert "Inicio de referencia:</b> Stop A" in html_content
    assert "Cierre del circuito:</b> Stop A" in html_content
    assert "Circular (patrón representativo)" in html_content
    assert "Cierre circular S0" in html_content
    assert '<i class="redopt-key-end">C</i>' in html_content
