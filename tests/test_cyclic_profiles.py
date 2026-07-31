from __future__ import annotations

import pytest

from redopt.analysis.cyclic_profiles import (
    build_cyclic_flow_arrays,
    circular_segment_indices,
    normalise_cycle,
    pair_position_circular,
)


def test_normalise_cycle_removes_repeated_terminal_stop() -> None:
    stop_ids, stop_names = normalise_cycle(
        ("A", "B", "C", "A"),
        ("Stop A", "Stop B", "Stop C", "Stop A"),
    )

    assert stop_ids == ("A", "B", "C")
    assert stop_names == ("Stop A", "Stop B", "Stop C")


def test_pair_position_circular_crosses_sequence_cut() -> None:
    stop_ids = ("A", "B", "C", "D")

    assert pair_position_circular(stop_ids, "D", "B") == (3, 1)
    assert circular_segment_indices(4, 3, 1) == (3, 0)
    assert pair_position_circular(stop_ids, "A", "C") == (0, 2)


def test_cyclic_flow_arrays_conserve_passengers_at_every_stop() -> None:
    result = build_cyclic_flow_arrays(
        4,
        [
            (0, 2, 10.0),
            (3, 1, 5.0),
        ],
    )

    assert result.boardings == (10.0, 0.0, 0.0, 5.0)
    assert result.alightings == (0.0, 5.0, 10.0, 0.0)
    assert result.segment_loads == (15.0, 10.0, 0.0, 5.0)
    assert result.maximum_conservation_error == pytest.approx(0.0)
