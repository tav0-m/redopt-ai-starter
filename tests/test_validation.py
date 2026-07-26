from pathlib import Path

import pandas as pd

from redopt.validation.gtfs import validate_gtfs


def _write_minimal_gtfs(gtfs_dir: Path, stops: pd.DataFrame) -> None:
    gtfs_dir.mkdir()
    pd.DataFrame([{"route_id": "R1"}]).to_csv(
        gtfs_dir / "routes.txt", index=False
    )
    pd.DataFrame(
        [{"route_id": "R1", "service_id": "S1", "trip_id": "T1"}]
    ).to_csv(gtfs_dir / "trips.txt", index=False)
    stops.to_csv(gtfs_dir / "stops.txt", index=False)
    pd.DataFrame(
        [
            {
                "trip_id": "T1",
                "arrival_time": "08:00:00",
                "departure_time": "08:00:00",
                "stop_id": "P1",
                "stop_sequence": "1",
            }
        ]
    ).to_csv(gtfs_dir / "stop_times.txt", index=False)


def test_optional_coordinates_for_nodes_and_boarding_areas(
    workspace_tmp_path: Path,
) -> None:
    gtfs_dir = workspace_tmp_path / "gtfs"
    stops = pd.DataFrame(
        [
            {
                "stop_id": "P1",
                "stop_name": "Platform",
                "stop_lat": "-33.45",
                "stop_lon": "-70.66",
                "location_type": "0",
            },
            {
                "stop_id": "N1",
                "stop_name": "Generic node",
                "stop_lat": None,
                "stop_lon": None,
                "location_type": "3",
            },
            {
                "stop_id": "B1",
                "stop_name": "Boarding area",
                "stop_lat": None,
                "stop_lon": None,
                "location_type": "4",
            },
        ]
    )
    _write_minimal_gtfs(gtfs_dir, stops)

    report = validate_gtfs(gtfs_dir, workspace_tmp_path / "reports")

    assert report["status"] == "passed"
    stats = report["table_stats"]["stops.txt"]
    assert stats["invalid_coordinates"] == 0
    assert stats["optional_coordinates_omitted"] == 2


def test_missing_required_stop_coordinates_are_critical(
    workspace_tmp_path: Path,
) -> None:
    gtfs_dir = workspace_tmp_path / "gtfs"
    stops = pd.DataFrame(
        [
            {
                "stop_id": "P1",
                "stop_name": "Platform",
                "stop_lat": None,
                "stop_lon": None,
                "location_type": "0",
            }
        ]
    )
    _write_minimal_gtfs(gtfs_dir, stops)

    report = validate_gtfs(gtfs_dir, workspace_tmp_path / "reports")

    assert report["status"] == "failed"
    assert report["table_stats"]["stops.txt"]["invalid_coordinates"] == 1


def test_partial_optional_coordinates_are_critical(
    workspace_tmp_path: Path,
) -> None:
    gtfs_dir = workspace_tmp_path / "gtfs"
    stops = pd.DataFrame(
        [
            {
                "stop_id": "P1",
                "stop_name": "Platform",
                "stop_lat": "-33.45",
                "stop_lon": "-70.66",
                "location_type": "0",
            },
            {
                "stop_id": "N1",
                "stop_name": "Generic node",
                "stop_lat": "-33.45",
                "stop_lon": None,
                "location_type": "3",
            },
        ]
    )
    _write_minimal_gtfs(gtfs_dir, stops)

    report = validate_gtfs(gtfs_dir, workspace_tmp_path / "reports")

    assert report["status"] == "failed"
    stats = report["table_stats"]["stops.txt"]
    assert stats["invalid_coordinates"] == 1
    assert stats["incomplete_optional_coordinates"] == 1


def test_non_numeric_optional_coordinates_are_critical(
    workspace_tmp_path: Path,
) -> None:
    gtfs_dir = workspace_tmp_path / "gtfs"
    stops = pd.DataFrame(
        [
            {
                "stop_id": "P1",
                "stop_name": "Platform",
                "stop_lat": "-33.45",
                "stop_lon": "-70.66",
                "location_type": "0",
            },
            {
                "stop_id": "N1",
                "stop_name": "Generic node",
                "stop_lat": "not-a-number",
                "stop_lon": "also-invalid",
                "location_type": "3",
            },
        ]
    )
    _write_minimal_gtfs(gtfs_dir, stops)

    report = validate_gtfs(gtfs_dir, workspace_tmp_path / "reports")

    assert report["status"] == "failed"
    stats = report["table_stats"]["stops.txt"]
    assert stats["invalid_coordinates"] == 1
    assert stats["non_numeric_coordinates"] == 1
