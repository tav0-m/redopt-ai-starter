from __future__ import annotations

import pytest

from redopt.analysis.uncertainty import (
    mean_ci95_margin,
    student_t_critical_95,
    summarize_nonnegative_mean_ci95,
)


def test_student_t_critical_95_uses_sample_degrees_of_freedom() -> None:
    assert student_t_critical_95(5) == pytest.approx(2.7764451052)
    assert student_t_critical_95(31) == pytest.approx(2.0422724563)


def test_student_t_critical_95_is_conservative_between_table_points() -> None:
    assert student_t_critical_95(32) == pytest.approx(2.0422724563)
    assert student_t_critical_95(42) == pytest.approx(2.0210753903)
    assert student_t_critical_95(122) == pytest.approx(1.9799304051)


def test_mean_ci95_margin_rejects_invalid_inputs() -> None:
    assert mean_ci95_margin(14.1421356237, 5) == pytest.approx(17.559781)
    with pytest.raises(ValueError, match="sample_size"):
        student_t_critical_95(1)
    with pytest.raises(ValueError, match="sample_std"):
        mean_ci95_margin(-1.0, 5)


def test_nonnegative_mean_ci95_distinguishes_sample_readiness() -> None:
    estimated = summarize_nonnegative_mean_ci95([120, 80, 100, 100, 100])
    assert estimated.mean == 100.0
    assert estimated.status == "ESTIMATED"
    assert estimated.lower == pytest.approx(82.440219)
    assert estimated.upper == pytest.approx(117.559781)

    insufficient = summarize_nonnegative_mean_ci95([10, 20])
    assert insufficient.status == "INSUFFICIENT_SERVICE_DAYS"
    assert insufficient.lower is None
    assert insufficient.upper is None

    no_signal = summarize_nonnegative_mean_ci95(
        [0, 0, 0, 0, 0],
        no_signal_status="NO_MAPPED_PASSENGERS",
    )
    assert no_signal.status == "NO_MAPPED_PASSENGERS"
    assert no_signal.lower is None
