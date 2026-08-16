from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass


class CyclicProfileError(ValueError):
    """Indica que un flujo no puede representarse sobre un circuito."""


@dataclass(frozen=True)
class CyclicFlowArrays:
    boardings: tuple[float, ...]
    alightings: tuple[float, ...]
    segment_loads: tuple[float, ...]
    maximum_conservation_error: float


def normalise_cycle(
    stop_ids: tuple[str, ...],
    stop_names: tuple[str, ...],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Elimina la repetición terminal sin perder el tramo de cierre."""
    if len(stop_ids) != len(stop_names):
        raise CyclicProfileError(
            "Los códigos y nombres de parada deben tener igual largo."
        )
    if len(stop_ids) < 2:
        raise CyclicProfileError(
            "Un circuito necesita al menos dos paradas."
        )
    if len(stop_ids) > 2 and stop_ids[0] == stop_ids[-1]:
        stop_ids = stop_ids[:-1]
        stop_names = stop_names[:-1]
    if len(stop_ids) < 2 or any(not stop_id for stop_id in stop_ids):
        raise CyclicProfileError(
            "El circuito contiene una secuencia de paradas inválida."
        )
    return stop_ids, stop_names


def pair_position_circular(
    stop_ids: tuple[str, ...],
    origin: str,
    destination: str,
) -> tuple[int, int] | None:
    """Busca el arco dirigido más corto, admitiendo cruce del corte."""
    stop_count = len(stop_ids)
    candidates = [
        (
            (destination_index - origin_index) % stop_count,
            origin_index,
            destination_index,
        )
        for origin_index, stop_id in enumerate(stop_ids)
        if stop_id == origin
        for destination_index, destination_stop_id in enumerate(stop_ids)
        if destination_stop_id == destination
        and (destination_index - origin_index) % stop_count > 0
    ]
    if not candidates:
        return None
    _, origin_index, destination_index = min(candidates)
    return origin_index, destination_index


def circular_segment_indices(
    stop_count: int,
    origin_index: int,
    destination_index: int,
) -> tuple[int, ...]:
    if stop_count < 2:
        raise CyclicProfileError(
            "Un circuito necesita al menos dos paradas."
        )
    if not 0 <= origin_index < stop_count:
        raise CyclicProfileError("Índice de origen fuera del circuito.")
    if not 0 <= destination_index < stop_count:
        raise CyclicProfileError("Índice de destino fuera del circuito.")
    distance = (destination_index - origin_index) % stop_count
    if distance == 0:
        raise CyclicProfileError(
            "Origen y destino no definen un desplazamiento identificable."
        )
    return tuple(
        (origin_index + offset) % stop_count
        for offset in range(distance)
    )


def build_cyclic_flow_arrays(
    stop_count: int,
    flows: Iterable[tuple[int, int, float]],
) -> CyclicFlowArrays:
    """Acumula abordajes, bajadas y carga en todos los arcos del ciclo."""
    boardings = [0.0] * stop_count
    alightings = [0.0] * stop_count
    segment_loads = [0.0] * stop_count
    for origin_index, destination_index, value in flows:
        flow = float(value)
        if flow < 0:
            raise CyclicProfileError(
                "Los viajes expandidos no pueden ser negativos."
            )
        if flow == 0:
            continue
        boardings[origin_index] += flow
        alightings[destination_index] += flow
        for segment_index in circular_segment_indices(
            stop_count,
            origin_index,
            destination_index,
        ):
            segment_loads[segment_index] += flow

    conservation_errors = [
        abs(
            segment_loads[stop_index]
            - (
                segment_loads[(stop_index - 1) % stop_count]
                + boardings[stop_index]
                - alightings[stop_index]
            )
        )
        for stop_index in range(stop_count)
    ]
    return CyclicFlowArrays(
        boardings=tuple(boardings),
        alightings=tuple(alightings),
        segment_loads=tuple(segment_loads),
        maximum_conservation_error=max(
            conservation_errors,
            default=0.0,
        ),
    )
