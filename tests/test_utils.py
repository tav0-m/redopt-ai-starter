import math

import pytest

from redopt.utils import gtfs_time_to_seconds, haversine_km


def test_gtfs_time_supports_next_day_hours() -> None:
    assert gtfs_time_to_seconds("25:15:30") == 90930


def test_invalid_gtfs_time() -> None:
    with pytest.raises(ValueError):
        gtfs_time_to_seconds("12:80:00")


def test_haversine_same_point_is_zero() -> None:
    assert math.isclose(
        haversine_km(-33.45, -70.66, -33.45, -70.66),
        0.0,
        abs_tol=1e-9,
    )
