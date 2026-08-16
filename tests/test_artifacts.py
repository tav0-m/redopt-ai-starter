from datetime import date
from pathlib import Path

import pytest

from redopt.artifacts import (
    CapacityScope,
    DateScope,
    DayScope,
    NetworkScope,
    PeriodScope,
    ProfileScope,
    date_token,
    day_type_token,
    filter_token,
    period_token,
    route_token,
    signed_number_token,
)
from redopt.utils import normalise_token

# ---------------------------------------------------------------
# Tokens
# ---------------------------------------------------------------


def test_period_token_normalises_the_separator():
    assert period_token("2026-04") == "2026_04"
    assert period_token("  2026-04  ") == "2026_04"


@pytest.mark.parametrize("value", ["2026-4", "202604", "2026-04-13", ""])
def test_period_token_rejects_formats_that_would_collide(value):
    with pytest.raises(ValueError, match="Período inválido"):
        period_token(value)


def test_date_token_accepts_both_date_and_text():
    assert date_token(date(2026, 4, 13)) == "2026_04_13"
    assert date_token("2026-04-13") == "2026_04_13"


@pytest.mark.parametrize("value", ["13-04-2026", "2026_04_13", "2026-04"])
def test_date_token_rejects_ambiguous_formats(value):
    with pytest.raises(ValueError, match="Fecha inválida"):
        date_token(value)


def test_day_type_token_lowercases():
    assert day_type_token("LABORAL") == "laboral"
    assert day_type_token(" SABADO ") == "sabado"


def test_day_type_token_rejects_empty():
    with pytest.raises(ValueError):
        day_type_token("   ")


def test_route_token_keeps_safe_characters():
    assert route_token("506") == "506"
    assert route_token("B03") == "B03"
    assert route_token("210e") == "210e"
    assert route_token("T576 00R") == "T576_00R"


def test_route_token_unifies_the_divergent_legacy_behaviour():
    """`_safe_report_token` recortaba y `_safe_token` no: divergían.

    Un `route_id` terminado en carácter no alfanumérico generaba el
    perfil con un nombre y lo buscaba con otro.
    """
    legacy_generator = "506"  # analysis.route_demand._safe_report_token
    legacy_validator = "506_"  # validation.project_status._safe_token
    assert route_token("506.") == legacy_generator
    assert route_token("506.") != legacy_validator


def test_route_token_limits_length_and_never_returns_empty():
    assert route_token("x" * 250) == "x" * 100
    assert route_token("...") == "route"
    assert route_token("") == "route"


def test_filter_token_falls_back_to_all_not_to_route():
    """El fallback distinto es semántico: `all` significa «sin filtro»."""
    assert filter_token("2026-04") == "2026-04"
    assert filter_token("") == "all"
    assert route_token("") == "route"


def test_normalise_token_strips_diacritics_for_key_matching():
    assert normalise_token("Estación") == "ESTACION"
    assert normalise_token(" tren ") == "TREN"


def test_normalise_token_never_fabricates_a_nan_category():
    """Dos de las cuatro copias devolvían `"NAN"` para un nulo.

    Una categoría fantasma no falla: reparte mal las filas en silencio.
    """
    import numpy as np
    import pandas as pd

    for missing in (None, float("nan"), np.nan, pd.NA, pd.NaT):
        assert normalise_token(missing) == ""


def test_normalise_token_tolerates_non_scalar_input():
    assert normalise_token(["a", "b"]) == "['A', 'B']"


def test_signed_number_token_encodes_sign_without_ambiguity():
    assert signed_number_token(0) == "0"
    assert signed_number_token(0.0) == "0"
    assert signed_number_token(10) == "p10"
    assert signed_number_token(-10) == "m10"
    assert signed_number_token(10.5) == "p10_5"
    assert signed_number_token(-2.25) == "m2_25"


# ---------------------------------------------------------------
# Alcances: nombres exactos que ya usa el pipeline
# ---------------------------------------------------------------


def test_period_scope_matches_the_published_names():
    scope = PeriodScope("2026-04")
    assert scope.stem("demand_boardings") == "demand_boardings_2026_04"
    assert scope.stem("stage_od") == "stage_od_2026_04"


def test_date_scope_matches_the_published_names():
    scope = DateScope("2026-04-13")
    assert scope.stem("operational_supply") == "operational_supply_2026_04_13"
    assert (
        scope.stem("stage_service_crosswalk")
        == "stage_service_crosswalk_2026_04_13"
    )


def test_day_scope_matches_the_published_names():
    scope = DayScope("2026-04-13", "LABORAL")
    assert (
        scope.stem("circular_load_readiness")
        == "circular_load_readiness_2026_04_13_laboral"
    )


def test_network_scope_matches_the_published_names():
    scope = NetworkScope("2026-04", "2026-04-13", "LABORAL")
    assert (
        scope.stem("network_kpis")
        == "network_kpis_2026_04_2026_04_13_laboral"
    )
    assert (
        scope.stem("network_exception_cases")
        == "network_exception_cases_2026_04_2026_04_13_laboral"
    )
    assert (
        scope.stem("project_status")
        == "project_status_2026_04_2026_04_13_laboral"
    )


def test_profile_scope_omits_optional_segments():
    """Ausencia de sentido y modelo lineal son significativas, no defaults."""
    both_directions = ProfileScope("2026-04", "B03", "LABORAL")
    assert both_directions.stem() == "route_load_profile_2026_04_B03_laboral"


def test_profile_scope_includes_direction_when_given():
    scope = ProfileScope("2026-04", "506", "LABORAL", direction_id=0)
    assert scope.stem() == "route_load_profile_2026_04_506_sentido_0_laboral"


def test_profile_scope_marks_circular_so_it_never_overwrites_the_baseline():
    linear = ProfileScope("2026-04", "B03", "LABORAL", direction_id=0)
    circular = ProfileScope(
        "2026-04",
        "B03",
        "LABORAL",
        direction_id=0,
        profile_model="CIRCULAR",
    )
    assert circular.stem() == (
        "route_load_profile_2026_04_B03_sentido_0_circular_laboral"
    )
    assert linear.stem() != circular.stem()


def test_capacity_scope_matches_the_scenario_name():
    scope = CapacityScope("2026-04", "C02", 0, "CIRCULAR", "LABORAL")
    assert scope.stem("capacity_scenarios") == (
        "capacity_scenarios_2026_04_C02_sentido_0_circular_laboral"
    )


def test_capacity_scope_appends_the_demand_scenario_when_present():
    central = CapacityScope(
        "2026-04", "C02", 0, "CIRCULAR", "LABORAL", demand_change_pct=0.0
    )
    down = CapacityScope(
        "2026-04", "C02", 0, "CIRCULAR", "LABORAL", demand_change_pct=-10.0
    )
    assert central.stem("capacity_feasibility") == (
        "capacity_feasibility_2026_04_C02_sentido_0_circular_laboral"
        "_demanda_0"
    )
    assert down.stem("capacity_feasibility").endswith("_demanda_m10")


def test_demand_scenarios_never_collide():
    scopes = [
        CapacityScope(
            "2026-04", "C02", 0, "CIRCULAR", "LABORAL", demand_change_pct=value
        )
        for value in (-10.0, -1.5, 0.0, 1.5, 10.0)
    ]
    stems = {scope.stem("capacity_feasibility") for scope in scopes}
    assert len(stems) == len(scopes)


# ---------------------------------------------------------------
# Construcción de rutas
# ---------------------------------------------------------------


def test_path_joins_directory_stem_and_suffix():
    scope = NetworkScope("2026-04", date(2026, 4, 13), "LABORAL")
    processed = Path("data") / "processed"
    assert scope.path(processed, "network_kpis", ".parquet") == (
        processed / "network_kpis_2026_04_2026_04_13_laboral.parquet"
    )


def test_path_rejects_a_suffix_without_a_dot():
    scope = PeriodScope("2026-04")
    with pytest.raises(ValueError, match="empezar con punto"):
        scope.path(Path("data"), "stage_od", "parquet")


def test_the_same_scope_produces_the_same_name_for_every_extension():
    scope = DayScope(date(2026, 4, 13), "LABORAL")
    directory = Path("reports")
    stems = {
        scope.path(directory, "circular_load_pilot", suffix).stem
        for suffix in (".parquet", ".csv", ".json")
    }
    assert stems == {"circular_load_pilot_2026_04_13_laboral"}


def test_scopes_are_hashable_so_they_can_key_a_cache():
    first = NetworkScope("2026-04", "2026-04-13", "LABORAL")
    second = NetworkScope("2026-04", "2026-04-13", "LABORAL")
    assert first == second
    assert len({first, second}) == 1
