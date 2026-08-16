from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass

MEAN_CI_METHOD = "STUDENT_T_MEAN_CI_95"
MEAN_CI_NOMINAL_COVERAGE_PCT = 95.0
MINIMUM_SERVICE_DAYS_FOR_MEAN_CI = 5
WIDE_MEAN_CI_RELATIVE_WIDTH_PCT = 50.0


@dataclass(frozen=True)
class MeanCi95Summary:
    sample_size: int
    mean: float
    sample_std: float | None
    standard_error: float | None
    lower: float | None
    upper: float | None
    relative_width_pct: float | None
    status: str


_T_CRITICAL_95_BY_DF = {
    1: 12.7062047364,
    2: 4.3026527297,
    3: 3.1824463053,
    4: 2.7764451052,
    5: 2.5705818356,
    6: 2.4469118511,
    7: 2.3646242510,
    8: 2.3060041350,
    9: 2.2621571629,
    10: 2.2281388520,
    11: 2.2009851601,
    12: 2.1788128297,
    13: 2.1603686565,
    14: 2.1447866879,
    15: 2.1314495456,
    16: 2.1199052992,
    17: 2.1098155778,
    18: 2.1009220402,
    19: 2.0930240544,
    20: 2.0859634473,
    21: 2.0796138447,
    22: 2.0738730679,
    23: 2.0686576104,
    24: 2.0638985616,
    25: 2.0595385528,
    26: 2.0555294386,
    27: 2.0518305165,
    28: 2.0484071418,
    29: 2.0452296421,
    30: 2.0422724563,
}


def student_t_critical_95(sample_size: int) -> float:
    """Devuelve el valor t bilateral conservador para un IC de media al 95%."""
    if sample_size < 2:
        raise ValueError("sample_size debe ser al menos 2.")
    degrees_of_freedom = sample_size - 1
    exact = _T_CRITICAL_95_BY_DF.get(degrees_of_freedom)
    if exact is not None:
        return exact
    if degrees_of_freedom <= 40:
        return _T_CRITICAL_95_BY_DF[30]
    if degrees_of_freedom <= 60:
        return 2.0210753903
    if degrees_of_freedom <= 120:
        return 2.0002978220
    return 1.9799304051


def mean_ci95_margin(sample_std: float, sample_size: int) -> float:
    """Calcula el margen t del IC95 de una media a partir de su desviación."""
    if sample_std < 0 or not math.isfinite(sample_std):
        raise ValueError("sample_std debe ser finita y no negativa.")
    return (
        student_t_critical_95(sample_size)
        * sample_std
        / math.sqrt(sample_size)
    )


def summarize_nonnegative_mean_ci95(
    values: Iterable[float],
    *,
    minimum_sample_size: int = MINIMUM_SERVICE_DAYS_FOR_MEAN_CI,
    no_signal_status: str = "NO_OBSERVED_DEMAND",
) -> MeanCi95Summary:
    """Resume una media no negativa y su IC95 t sin ocultar muestras cortas."""
    sample = [float(value) for value in values]
    if not sample:
        raise ValueError("values debe contener al menos una observación.")
    if minimum_sample_size < 2:
        raise ValueError("minimum_sample_size debe ser al menos 2.")
    if any(not math.isfinite(value) or value < -1e-9 for value in sample):
        raise ValueError("values debe contener valores finitos no negativos.")
    sample = [max(0.0, value) for value in sample]
    sample_size = len(sample)
    mean = sum(sample) / sample_size
    sample_std = None
    standard_error = None
    if sample_size >= 2:
        sample_variance = sum(
            (value - mean) ** 2 for value in sample
        ) / (sample_size - 1)
        sample_std = math.sqrt(max(0.0, sample_variance))
        standard_error = sample_std / math.sqrt(sample_size)
    if mean <= 1e-12:
        return MeanCi95Summary(
            sample_size=sample_size,
            mean=0.0,
            sample_std=sample_std,
            standard_error=standard_error,
            lower=None,
            upper=None,
            relative_width_pct=None,
            status=no_signal_status,
        )
    if sample_size < minimum_sample_size or sample_std is None:
        return MeanCi95Summary(
            sample_size=sample_size,
            mean=mean,
            sample_std=sample_std,
            standard_error=standard_error,
            lower=None,
            upper=None,
            relative_width_pct=None,
            status="INSUFFICIENT_SERVICE_DAYS",
        )
    margin = mean_ci95_margin(sample_std, sample_size)
    lower = max(0.0, mean - margin)
    upper = mean + margin
    return MeanCi95Summary(
        sample_size=sample_size,
        mean=mean,
        sample_std=sample_std,
        standard_error=standard_error,
        lower=lower,
        upper=upper,
        relative_width_pct=(upper - lower) / mean * 100,
        status=("ZERO_VARIANCE" if sample_std <= 1e-9 else "ESTIMATED"),
    )
