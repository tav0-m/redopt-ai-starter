from pathlib import Path

import pandas as pd
import pytest

from redopt.processing.network import build_network_tables


def _write_network_gtfs(gtfs_dir: Path, include_shapes: bool) -> None:
    gtfs_dir.mkdir()
    pd.DataFrame(
        [
            {
                "route_id": "R1",
                "route_short_name": "1",
                "route_long_name": "Test route",
            }
        ]
    ).to_csv(gtfs_dir / "routes.txt", index=False)

    trip = {
        "route_id": "R1",
        "service_id": "S1",
        "trip_id": "T1",
        "direction_id": "0",
        "trip_headsign": "Test destination",
    }
    if include_shapes:
        trip["shape_id"] = "SH1"
    pd.DataFrame([trip]).to_csv(gtfs_dir / "trips.txt", index=False)

    pd.DataFrame(
        [
            {
                "stop_id": "A",
                "stop_name": "Stop A",
                "stop_lat": "0",
                "stop_lon": "0",
            },
            {
                "stop_id": "B",
                "stop_name": "Stop B",
                "stop_lat": "0",
                "stop_lon": "0.01",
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

    if include_shapes:
        pd.DataFrame(
            [
                {
                    "shape_id": "SH1",
                    "shape_pt_lat": "0",
                    "shape_pt_lon": "0",
                    "shape_pt_sequence": "1",
                },
                {
                    "shape_id": "SH1",
                    "shape_pt_lat": "0.01",
                    "shape_pt_lon": "0",
                    "shape_pt_sequence": "2",
                },
                {
                    "shape_id": "SH1",
                    "shape_pt_lat": "0.01",
                    "shape_pt_lon": "0.01",
                    "shape_pt_sequence": "3",
                },
            ]
        ).to_csv(gtfs_dir / "shapes.txt", index=False)


def test_build_network_uses_shape_distance(
    workspace_tmp_path: Path,
) -> None:
    gtfs_dir = workspace_tmp_path / "gtfs"
    processed_dir = workspace_tmp_path / "processed"
    _write_network_gtfs(gtfs_dir, include_shapes=True)

    outputs = build_network_tables(gtfs_dir, processed_dir)
    summary = pd.read_csv(outputs["resumen de recorridos"])
    catalog = pd.read_csv(outputs["catálogo de recorridos"])
    destinations = pd.read_csv(outputs["destinos por recorrido"])
    circularity = pd.read_csv(processed_dir / "route_circularity.csv")

    assert summary.loc[0, "distance_source"] == "shape"
    assert summary.loc[0, "distance_coverage_pct"] == 100
    assert summary.loc[0, "distance_km"] == pytest.approx(2.224, rel=0.01)
    assert catalog.loc[0, "primary_destination"] == "Test destination"
    assert not bool(catalog.loc[0, "has_destination_variants"])
    assert destinations.loc[0, "trip_share_pct"] == 100
    assert circularity.loc[0, "circularity_status"] == "NON_CIRCULAR"
    assert (
        circularity.loc[0, "load_profile_model_status"]
        == "LINEAR_MODEL_SUPPORTED"
    )
    assert catalog.loc[0, "circularity_status"] == "NON_CIRCULAR"
    assert outputs["secuencia de paradas"].exists()
    assert (processed_dir / "route_circularity.csv").exists()


def test_build_network_falls_back_to_stop_sequence(
    workspace_tmp_path: Path,
) -> None:
    gtfs_dir = workspace_tmp_path / "gtfs"
    processed_dir = workspace_tmp_path / "processed"
    _write_network_gtfs(gtfs_dir, include_shapes=False)

    outputs = build_network_tables(gtfs_dir, processed_dir)
    summary = pd.read_csv(outputs["resumen de recorridos"])

    assert summary.loc[0, "distance_source"] == "stop_sequence"
    assert summary.loc[0, "distance_coverage_pct"] == 100
    assert summary.loc[0, "distance_km"] == pytest.approx(1.112, rel=0.01)
