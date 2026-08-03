from __future__ import annotations

import pytest

from redopt.analysis.uncertainty import (
    mean_ci95_margin,
    student_t_critical_95,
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
