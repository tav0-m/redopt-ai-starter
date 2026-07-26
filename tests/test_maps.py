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
