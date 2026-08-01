import pandas as pd
from typer.testing import CliRunner

from redopt.cli import (
    _destination_display_frame,
    _route_display_frame,
    app,
)

runner = CliRunner()


def test_gtfs_snapshot_commands_are_registered() -> None:
    inventory = runner.invoke(app, ["gtfs-snapshots", "--help"])
    sync = runner.invoke(app, ["sync-gtfs-snapshot", "--help"])

    assert inventory.exit_code == 0
    assert "--reference-date" in inventory.stdout
    assert sync.exit_code == 0
    assert "--snapshot-id" in sync.stdout
    assert "--force" in sync.stdout


def test_route_display_frame_uses_readable_destination_columns() -> None:
    frame = pd.DataFrame(
        [
            {
                "route_id": "L1",
                "route_name": "L1",
                "direction_id": "1",
                "number_of_trips": "1353",
                "primary_destination": "San Pablo",
                "destination_count": "4",
                "has_destination_variants": "True",
            }
        ]
    )

    display = _route_display_frame(frame)

    assert list(display.columns) == [
        "Recorrido",
        "Sentido",
        "Destino principal",
        "Viajes",
        "Destinos",
        "Variantes",
    ]
    assert display.loc[0, "Destino principal"] == "San Pablo"
    assert display.loc[0, "Variantes"] == "Sí"


def test_destination_display_frame_formats_percentage_and_primary() -> None:
    frame = pd.DataFrame(
        [
            {
                "route_id": "L1",
                "direction_id": "1",
                "destination_clean": "San Pablo",
                "number_of_trips": "850",
                "trip_share_pct": "62.8234",
                "is_primary_destination": "True",
            }
        ]
    )

    display = _destination_display_frame(frame)

    assert list(display.columns) == [
        "Recorrido",
        "Sentido",
        "Destino",
        "Viajes",
        "Participación",
        "Principal",
    ]
    assert display.loc[0, "Participación"] == "62.82%"
    assert display.loc[0, "Principal"] == "Sí"


def test_route_destinations_is_registered() -> None:
    result = runner.invoke(app, ["route-destinations", "--help"])

    assert result.exit_code == 0
    assert "--route" in result.stdout
    assert "--direction" in result.stdout


def test_map_route_exposes_destination_option() -> None:
    result = runner.invoke(app, ["map-route", "--help"])

    assert result.exit_code == 0
    assert "--destination" in result.stdout
    assert "--reference-date" in result.stdout


def test_audit_circular_routes_is_registered() -> None:
    result = runner.invoke(
        app,
        ["audit-circular-routes", "--help"],
    )

    assert result.exit_code == 0
    assert "--reference-date" in result.stdout
    assert "--top" in result.stdout


def test_process_demand_is_registered() -> None:
    result = runner.invoke(app, ["process-demand", "--help"])

    assert result.exit_code == 0
    assert "--input" in result.stdout


def test_demand_summary_is_registered() -> None:
    result = runner.invoke(app, ["demand-summary", "--help"])

    assert result.exit_code == 0
    assert "--day-type" in result.stdout
    assert "--period" in result.stdout
    assert "--top" in result.stdout


def test_download_stages_is_registered() -> None:
    result = runner.invoke(app, ["download-stages", "--help"])

    assert result.exit_code == 0
    assert "--date" in result.stdout
    assert "--force" in result.stdout


def test_process_stages_is_registered() -> None:
    result = runner.invoke(app, ["process-stages", "--help"])

    assert result.exit_code == 0
    assert "--input" in result.stdout
    assert "--chunk-size" in result.stdout


def test_project_status_is_registered() -> None:
    result = runner.invoke(app, ["project-status", "--help"])

    assert result.exit_code == 0
    assert "--period" in result.stdout
    assert "--reference-date" in result.stdout
    assert "--day-type" in result.stdout
    assert "--profile-route" in result.stdout
    assert "--profile-direction" in result.stdout
    assert "--profile-model" in result.stdout


def test_audit_network_exceptions_is_registered() -> None:
    result = runner.invoke(
        app,
        ["audit-network-exceptions", "--help"],
    )

    assert result.exit_code == 0
    assert "--period" in result.stdout
    assert "--reference-date" in result.stdout
    assert "--day-type" in result.stdout
    assert "--top" in result.stdout


def test_audit_route_variants_is_registered() -> None:
    result = runner.invoke(
        app,
        ["audit-route-variants", "--help"],
    )

    assert result.exit_code == 0
    assert "--period" in result.stdout
    assert "--reference-date" in result.stdout
    assert "--day-type" in result.stdout
    assert "--top" in result.stdout


def test_prepare_variant_decisions_is_registered() -> None:
    result = runner.invoke(
        app,
        ["prepare-variant-decisions", "--help"],
    )

    assert result.exit_code == 0
    assert "--period" in result.stdout
    assert "--reference-date" in result.stdout
    assert "--day-type" in result.stdout


def test_audit_variant_evidence_is_registered() -> None:
    result = runner.invoke(
        app,
        ["audit-variant-evidence", "--help"],
    )

    assert result.exit_code == 0
    assert "--period" in result.stdout
    assert "--reference-date" in result.stdout
    assert "--day-type" in result.stdout


def test_prepare_evidence_requests_is_registered() -> None:
    result = runner.invoke(
        app,
        ["prepare-evidence-requests", "--help"],
    )

    assert result.exit_code == 0
    assert "--period" in result.stdout
    assert "--reference-date" in result.stdout
    assert "--day-type" in result.stdout
    assert "--top" in result.stdout


def test_propose_variant_overrides_is_registered() -> None:
    result = runner.invoke(
        app,
        ["propose-variant-overrides", "--help"],
    )

    assert result.exit_code == 0
    assert "--period" in result.stdout
    assert "--reference-date" in result.stdout
    assert "--day-type" in result.stdout


def test_process_stage_od_is_registered() -> None:
    result = runner.invoke(app, ["process-stage-od", "--help"])

    assert result.exit_code == 0
    assert "--input" in result.stdout
    assert "--chunk-size" in result.stdout


def test_compare_stage_demand_is_registered() -> None:
    result = runner.invoke(app, ["compare-stage-demand", "--help"])

    assert result.exit_code == 0
    assert "--day-type" in result.stdout
    assert "--period" in result.stdout
    assert "--tolerance-pct" in result.stdout


def test_build_service_crosswalk_is_registered() -> None:
    result = runner.invoke(app, ["build-service-crosswalk", "--help"])

    assert result.exit_code == 0
    assert "--reference-date" in result.stdout
    assert "--period" in result.stdout
    assert "--input" in result.stdout


def test_download_operations_is_registered() -> None:
    result = runner.invoke(app, ["download-operations", "--help"])

    assert result.exit_code == 0
    assert "--force" in result.stdout


def test_route_demand_is_registered() -> None:
    result = runner.invoke(app, ["route-demand", "--help"])

    assert result.exit_code == 0
    assert "--route" in result.stdout
    assert "--direction" in result.stdout
    assert "--day-type" in result.stdout
    assert "--crosswalk-date" in result.stdout


def test_process_operational_supply_is_registered() -> None:
    result = runner.invoke(
        app,
        ["process-operational-supply", "--help"],
    )

    assert result.exit_code == 0
    assert "--reference-date" in result.stdout
    assert "--input" in result.stdout


def test_route_supply_demand_is_registered() -> None:
    result = runner.invoke(app, ["route-supply-demand", "--help"])

    assert result.exit_code == 0
    assert "--route" in result.stdout
    assert "--direction" in result.stdout
    assert "--day-type" in result.stdout
    assert "--reference-date" in result.stdout


def test_build_network_kpis_is_registered() -> None:
    result = runner.invoke(app, ["build-network-kpis", "--help"])

    assert result.exit_code == 0
    assert "--day-type" in result.stdout
    assert "--period" in result.stdout
    assert "--reference-date" in result.stdout


def test_route_load_profile_is_registered() -> None:
    result = runner.invoke(app, ["route-load-profile", "--help"])

    assert result.exit_code == 0
    assert "--route" in result.stdout
    assert "--direction" in result.stdout
    assert "--day-type" in result.stdout
    assert "--reference-date" in result.stdout
    assert "--model" in result.stdout


def test_audit_circular_load_readiness_is_registered() -> None:
    result = runner.invoke(
        app,
        ["audit-circular-load-readiness", "--help"],
    )

    assert result.exit_code == 0
    assert "--day-type" in result.stdout
    assert "--period" in result.stdout
    assert "--reference-date" in result.stdout
    assert "--top" in result.stdout


def test_circular_load_pilot_is_registered() -> None:
    result = runner.invoke(app, ["circular-load-pilot", "--help"])

    assert result.exit_code == 0
    assert "--day-type" in result.stdout
    assert "--period" in result.stdout
    assert "--reference-date" in result.stdout
    assert "--top" in result.stdout
    assert "--generate" in result.stdout
    assert "--force" in result.stdout


def test_simulate_route_capacity_is_registered() -> None:
    result = runner.invoke(app, ["simulate-route-capacity", "--help"])

    assert result.exit_code == 0
    assert "--route" in result.stdout
    assert "--direction" in result.stdout
    assert "--target-load" in result.stdout
    assert "--demand-changes" in result.stdout
    assert "--max-added" in result.stdout


def test_evaluate_capacity_feasibility_is_registered() -> None:
    result = runner.invoke(
        app,
        ["evaluate-capacity-feasibility", "--help"],
    )

    assert result.exit_code == 0
    assert "--route" in result.stdout
    assert "--direction" in result.stdout
    assert "--demand-change" in result.stdout
    assert "--recovery-minutes" in result.stdout
    assert "--reserve-pct" in result.stdout
    assert "--available-spare-b" in result.stdout
    assert "--cost-per-bus-hour" in result.stdout
    assert "--cost-per-vehicle-" in result.stdout


def test_network_ranking_is_registered() -> None:
    result = runner.invoke(app, ["network-ranking", "--help"])

    assert result.exit_code == 0
    assert "--metric" in result.stdout
    assert "--order" in result.stdout
    assert "--operating-period" in result.stdout
    assert "--min-boardings" in result.stdout
    assert "--minimum-mapping-con" in result.stdout
