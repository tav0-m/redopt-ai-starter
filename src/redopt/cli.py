from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import typer
from rich.console import Console
from rich.table import Table

from redopt.analysis.capacity_scenarios import (
    CapacityScenarioError,
    simulate_capacity_scenarios,
)
from redopt.analysis.circular_load_pilot import (
    CircularLoadPilotError,
    run_circular_load_pilot,
)
from redopt.analysis.circular_load_readiness import (
    CircularLoadReadinessError,
    audit_circular_load_readiness,
)
from redopt.analysis.circular_routes import (
    CircularRouteAuditError,
    audit_circular_routes,
)
from redopt.analysis.demand import DemandSummaryError, build_demand_summary
from redopt.analysis.load_profiles import (
    LoadProfileError,
    build_route_load_profile,
)
from redopt.analysis.network_exceptions import (
    NetworkExceptionAuditError,
    audit_network_exceptions,
)
from redopt.analysis.network_kpis import (
    NetworkKpiError,
    build_network_kpis,
    rank_network_kpis,
)
from redopt.analysis.operational_feasibility import (
    OperationalFeasibilityError,
    evaluate_operational_feasibility,
)
from redopt.analysis.route_demand import (
    RouteDemandError,
    build_route_demand_summary,
)
from redopt.analysis.route_variants import (
    RouteVariantAuditError,
    audit_route_variants,
)
from redopt.analysis.stage_demand import (
    StageDemandComparisonError,
    compare_stage_to_reference_demand,
)
from redopt.analysis.supply_demand import (
    SupplyDemandError,
    build_supply_demand_summary,
)
from redopt.artifacts import CapacityScope, ProfileScope
from redopt.config import Settings
from redopt.governance.evidence_requests import (
    EvidenceRequestError,
    prepare_evidence_requests,
)
from redopt.governance.exception_reviews import (
    ExceptionReviewError,
    prepare_exception_reviews,
)
from redopt.governance.variant_decisions import (
    VariantDecisionError,
    prepare_variant_decisions,
)
from redopt.governance.variant_evidence import (
    VariantEvidenceError,
    audit_variant_evidence,
)
from redopt.governance.variant_overrides import (
    VariantOverrideError,
    propose_variant_overrides,
)
from redopt.ingestion.demand import (
    DemandValidationError,
    ingest_demand_workbook,
)
from redopt.ingestion.gtfs_snapshots import (
    GtfsSnapshot,
    GtfsSnapshotError,
    build_gtfs_snapshot_inventory,
    load_gtfs_snapshot_registry,
    select_gtfs_snapshot,
    snapshot_network_dir,
    sync_registered_gtfs_snapshot,
)
from redopt.ingestion.operations import (
    OperationsDownloadError,
    download_operations_workbook,
)
from redopt.ingestion.stage_od import (
    StageOdValidationError,
    aggregate_stage_od_files,
)
from redopt.ingestion.stages import (
    StageValidationError,
    aggregate_stage_files,
    download_stage_days,
)
from redopt.processing.network import build_network_tables
from redopt.processing.operations_supply import (
    OperationalSupplyError,
    build_operational_supply,
)
from redopt.processing.service_crosswalk import (
    ServiceCrosswalkError,
    build_stage_service_crosswalk,
)
from redopt.storage import (
    StorageMigrationError,
    activate_migrated_data,
    migrate_data_directory,
)
from redopt.validation.gtfs import validate_gtfs
from redopt.validation.project_status import (
    ProjectStatusError,
    build_project_status,
)
from redopt.visualization.maps import create_route_map

app = typer.Typer(help="Herramientas de RedOpt AI.")
console = Console()


def _format_number_es(value: object, decimals: int = 1) -> str:
    formatted = f"{float(value):,.{decimals}f}"
    return (
        formatted.replace(",", "\N{NULL}")
        .replace(".", ",")
        .replace("\N{NULL}", ".")
    )


def _format_optional_number_es(
    value: object | None,
    decimals: int = 1,
) -> str:
    if value is None or pd.isna(value):
        return "N/D"
    return _format_number_es(value, decimals)


def _settings() -> Settings:
    root = Path(__file__).resolve().parents[2]
    settings = Settings.load(root)
    settings.ensure_directories()
    return settings


def _reference_gtfs(
    settings: Settings,
    reference_date: date,
    *,
    require_network_tables: bool = False,
) -> tuple[GtfsSnapshot, Path, Path]:
    try:
        snapshot = select_gtfs_snapshot(
            settings.raw_dir,
            reference_date,
        )
    except GtfsSnapshotError as exc:
        raise typer.BadParameter(
            f"{exc} Ejecuta primero: python -m redopt.cli "
            "sync-gtfs-snapshot"
        ) from None
    gtfs_dir = Path(snapshot.path)
    network_dir = (
        settings.processed_dir
        if snapshot.storage == "CURRENT"
        else snapshot_network_dir(settings.processed_dir, snapshot)
    )
    if require_network_tables:
        required = {
            "route_catalog.csv",
            "route_direction_destinations.csv",
            "route_summary.csv",
            "route_circularity.csv",
            "trip_stop_sequence.parquet",
        }
        missing = sorted(
            filename
            for filename in required
            if not (network_dir / filename).is_file()
        )
        if missing:
            raise typer.BadParameter(
                f"Faltan tablas derivadas de {snapshot.feed_version}: "
                f"{', '.join(missing)}. Ejecuta: python -m redopt.cli "
                "sync-gtfs-snapshot"
            )
    return snapshot, gtfs_dir, network_dir


def _route_display_frame(frame: pd.DataFrame) -> pd.DataFrame:
    display = frame[
        [
            "route_id",
            "direction_id",
            "primary_destination",
            "number_of_trips",
            "destination_count",
            "has_destination_variants",
        ]
    ].copy()
    variants = (
        display["has_destination_variants"]
        .fillna("False")
        .astype(str)
        .str.casefold()
        .isin({"true", "1", "yes", "sí", "si"})
    )
    display["has_destination_variants"] = variants.map(
        {True: "Sí", False: "No"}
    )
    return display.rename(
        columns={
            "route_id": "Recorrido",
            "direction_id": "Sentido",
            "primary_destination": "Destino principal",
            "number_of_trips": "Viajes",
            "destination_count": "Destinos",
            "has_destination_variants": "Variantes",
        }
    )


def _destination_display_frame(frame: pd.DataFrame) -> pd.DataFrame:
    display = frame[
        [
            "route_id",
            "direction_id",
            "destination_clean",
            "number_of_trips",
            "trip_share_pct",
            "is_primary_destination",
        ]
    ].copy()
    display["trip_share_pct"] = pd.to_numeric(
        display["trip_share_pct"], errors="coerce"
    ).map(lambda value: f"{value:.2f}%" if pd.notna(value) else "N/D")
    primary = (
        display["is_primary_destination"]
        .fillna("False")
        .astype(str)
        .str.casefold()
        .isin({"true", "1", "yes", "sí", "si"})
    )
    display["is_primary_destination"] = primary.map(
        {True: "Sí", False: "No"}
    )
    return display.rename(
        columns={
            "route_id": "Recorrido",
            "direction_id": "Sentido",
            "destination_clean": "Destino",
            "number_of_trips": "Viajes",
            "trip_share_pct": "Participación",
            "is_primary_destination": "Principal",
        }
    )


@app.command("migrate-data")
def migrate_data(
    destination: Path = typer.Option(
        ...,
        "--destination",
        help="Nuevo directorio local para raw, interim y processed.",
    ),
    apply: bool = typer.Option(
        False,
        "--apply",
        help="Copia y verifica los datos; sin esta opción solo informa el plan.",
    ),
) -> None:
    settings = _settings()
    try:
        result = migrate_data_directory(
            source_dir=settings.data_dir,
            destination_dir=destination,
            apply=apply,
        )
    except (StorageMigrationError, OSError, ValueError) as exc:
        console.print(f"[red]No se pudo migrar el almacenamiento:[/red] {exc}")
        raise typer.Exit(code=2) from None

    table = Table(title="Migración de almacenamiento RedOpt AI")
    table.add_column("Propiedad")
    table.add_column("Resultado")
    table.add_row("Origen", str(result.source_dir))
    table.add_row("Destino", str(result.destination_dir))
    table.add_row("Archivos", str(result.file_count))
    table.add_row(
        "Tamaño",
        f"{result.total_bytes / (1024**3):.3f} GiB",
    )
    table.add_row("Excluidos", ", ".join(result.excluded_paths))
    table.add_row("Copia aplicada", "Sí" if result.applied else "No")
    table.add_row("SHA-256 verificado", "Sí" if result.verified else "No")
    console.print(table)

    quoted_destination = f'"{result.destination_dir}"'
    if not result.applied:
        console.print(
            "[yellow]Simulación solamente.[/yellow] Para copiar y verificar:"
        )
        console.print(
            "python -m redopt.cli migrate-data --destination "
            f"{quoted_destination} --apply"
        )
        return

    console.print(f"Manifiesto: {result.manifest_path}")
    console.print("Para activar el nuevo almacenamiento:")
    console.print(
        "python -m redopt.cli activate-data-storage --destination "
        f"{quoted_destination}"
    )


@app.command("activate-data-storage")
def activate_data_storage(
    destination: Path = typer.Option(
        ...,
        "--destination",
        help="Directorio previamente creado por migrate-data --apply.",
    ),
) -> None:
    settings = _settings()
    try:
        env_path = activate_migrated_data(
            project_root=settings.project_root,
            destination_dir=destination,
        )
    except (StorageMigrationError, OSError, ValueError) as exc:
        console.print(f"[red]No se pudo activar el almacenamiento:[/red] {exc}")
        raise typer.Exit(code=2) from None

    console.print("[green]Almacenamiento activado y verificado.[/green]")
    console.print(f"Configuración local: {env_path}")
    console.print("Abre una terminal nueva antes de ejecutar el pipeline.")


@app.command("project-status")
def project_status(
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período de demanda en formato AAAA-MM.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha de oferta y homologación en formato AAAA-MM-DD.",
    ),
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    profile_route: str | None = typer.Option(
        None,
        "--profile-route",
        help=(
            "Recorrido cuyo perfil de carga y mapa también se "
            "validarán, por ejemplo 506."
        ),
    ),
    profile_direction: int | None = typer.Option(
        None,
        "--profile-direction",
        min=0,
        max=1,
        help=(
            "Sentido 0 o 1 cuando el perfil fue generado para un solo "
            "sentido."
        ),
    ),
    profile_model: str = typer.Option(
        "LINEAR",
        "--profile-model",
        help="Modelo de perfil que se validará: LINEAR o CIRCULAR.",
    ),
) -> None:
    settings = _settings()
    try:
        result = build_project_status(
            project_root=settings.project_root,
            data_dir=settings.data_dir,
            reports_dir=settings.reports_dir,
            period=period,
            reference_date=reference_date,
            day_type=day_type,
            profile_route=profile_route,
            profile_direction=profile_direction,
            profile_model=profile_model,
        )
    except (ProjectStatusError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo revisar el proyecto:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    status_styles = {
        "PASS": "green",
        "WARN": "yellow",
        "FAIL": "red",
    }
    table = Table(
        title=(
            f"Estado integral — {result.period} — "
            f"{result.reference_date} — {result.day_type}"
        )
    )
    table.add_column("Estado", no_wrap=True)
    table.add_column("Área", no_wrap=True)
    table.add_column("Control")
    table.add_column("Resultado")
    for check in result.checks:
        status = str(check["status"])
        style = status_styles.get(status, "white")
        table.add_row(
            f"[{style}]{status}[/{style}]",
            str(check["category"]),
            str(check["key"]),
            str(check["message"]),
        )
    console.print(table)
    console.print(
        f"PASS: {result.passed_checks} | "
        f"WARN: {result.warning_checks} | "
        f"FAIL: {result.failed_checks}"
    )
    console.print(f"Reporte: {result.report_path}")
    if result.overall_status == "FAIL":
        console.print(
            "[red]Estado general: FAIL. Corrige los controles críticos "
            "antes de continuar.[/red]"
        )
        raise typer.Exit(code=2)
    if result.overall_status == "WARN":
        console.print(
            "[yellow]Estado general: WARN. El pipeline es utilizable, "
            "pero las advertencias deben revisarse antes de tomar "
            "decisiones operacionales.[/yellow]"
        )
    else:
        console.print("[green]Estado general: PASS.[/green]")


@app.command("gtfs-snapshots")
def gtfs_snapshots(
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha analítica en formato AAAA-MM-DD.",
    ),
) -> None:
    settings = _settings()
    try:
        selected_date = date.fromisoformat(reference_date.strip())
        result = build_gtfs_snapshot_inventory(
            raw_dir=settings.raw_dir,
            reports_dir=settings.reports_dir,
            reference_date=selected_date,
        )
    except (GtfsSnapshotError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo inventariar los snapshots GTFS:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    table = Table(title=f"Snapshots GTFS — {result.reference_date}")
    table.add_column("Seleccionado")
    table.add_column("Almacenamiento")
    table.add_column("Versión")
    table.add_column("Vigencia")
    table.add_column("Cubre fecha")
    table.add_column("Brecha", justify="right")
    for row in result.snapshots:
        table.add_row(
            "Sí" if row["selected"] else "No",
            str(row["storage"]),
            str(row["feed_version"]),
            (
                f"{row['feed_start_date']} a "
                f"{row['feed_end_date']}"
            ),
            "Sí" if row["covers_reference_date"] else "No",
            f"{row['temporal_gap_days']} días",
        )
    console.print(table)
    if result.selected_snapshot:
        console.print(
            "[green]Snapshot seleccionado:[/green] "
            f"{result.selected_snapshot['feed_version']} — "
            f"{result.selected_snapshot['path']}"
        )
    else:
        console.print(
            "[red]Ningún snapshot cubre la fecha de referencia.[/red]"
        )
        console.print(
            "Ejecuta: python -m redopt.cli sync-gtfs-snapshot"
        )
        raise typer.Exit(code=2)
    console.print(f"Reporte: {result.report_path}")


@app.command("sync-gtfs-snapshot")
def sync_gtfs_snapshot(
    snapshot_id: str | None = typer.Option(
        None,
        "--snapshot-id",
        help=(
            "ID de config/gtfs_snapshots.csv. Se infiere si existe "
            "una sola fila."
        ),
    ),
    force: bool = typer.Option(
        False,
        "--force",
        help="Vuelve a descargar y reemplaza el snapshot registrado.",
    ),
) -> None:
    settings = _settings()
    registry_path = (
        settings.project_root / "config" / "gtfs_snapshots.csv"
    )
    try:
        registry = load_gtfs_snapshot_registry(registry_path)
        if snapshot_id is None:
            if len(registry) != 1:
                available = ", ".join(sorted(registry))
                raise GtfsSnapshotError(
                    "Indica --snapshot-id. Disponibles: " + available
                )
            selected_id = next(iter(registry))
        else:
            selected_id = snapshot_id.strip()
        if selected_id not in registry:
            raise GtfsSnapshotError(
                f"snapshot_id desconocido: {selected_id}."
            )
        result = sync_registered_gtfs_snapshot(
            spec=registry[selected_id],
            history_dir=settings.raw_dir / "gtfs_history",
            force=force,
        )
        gtfs_dir = Path(result.snapshot_path)
        validation = validate_gtfs(
            gtfs_dir,
            gtfs_dir / "_validation",
        )
        if validation["critical_errors"]:
            details = "; ".join(validation["critical_errors"][:5])
            raise GtfsSnapshotError(
                "El snapshot no superó la validación GTFS: " + details
            )
        snapshot = select_gtfs_snapshot(
            settings.raw_dir,
            date.fromisoformat(result.feed_start_date),
        )
        output_dir = snapshot_network_dir(
            settings.processed_dir,
            snapshot,
        )
        outputs = build_network_tables(gtfs_dir, output_dir)
        inventory = build_gtfs_snapshot_inventory(
            raw_dir=settings.raw_dir,
            reports_dir=settings.reports_dir,
            reference_date=registry[
                selected_id
            ].expected_feed_start_date,
        )
    except (GtfsSnapshotError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo sincronizar el snapshot GTFS:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    action = (
        "reutilizado"
        if result.reused_existing_snapshot
        else "descargado y verificado"
    )
    console.print(
        f"[green]Snapshot {action}:[/green] {result.snapshot_id}"
    )
    console.print(
        f"Versión: {result.feed_version} | "
        f"Vigencia: {result.feed_start_date} a {result.feed_end_date}"
    )
    console.print(f"SHA-256: {result.sha256}")
    console.print(f"GTFS: {result.snapshot_path}")
    for label, path in outputs.items():
        console.print(f"{label}: {path}")
    console.print(f"Inventario: {inventory.report_path}")


@app.command("list-routes")
def list_routes(
    search: str | None = typer.Option(None, help="Filtro de nombre o ID."),
    limit: int = typer.Option(50, min=1, max=500),
) -> None:
    settings = _settings()
    path = settings.processed_dir / "route_catalog.csv"
    if not path.exists():
        raise typer.BadParameter("Ejecuta primero: python run_pipeline.py")

    frame = pd.read_csv(path, dtype=str)
    if search:
        mask = frame.astype(str).apply(
            lambda column: column.str.contains(
                search, case=False, na=False, regex=False
            )
        ).any(axis=1)
        frame = frame.loc[mask]

    display = _route_display_frame(frame)
    table = Table(title="Recorridos disponibles")
    for column in display.columns:
        table.add_column(
            column,
            no_wrap=column in {"Recorrido", "Sentido", "Viajes"},
        )
    for _, row in display.head(limit).iterrows():
        table.add_row(*(str(row[column]) for column in display.columns))
    console.print(table)
    console.print(f"Mostrando {min(len(frame), limit)} de {len(frame)}.")


@app.command("route-destinations")
def route_destinations(
    route: str = typer.Option(..., help="route_id o nombre exacto."),
    direction: str | None = typer.Option(None, help="Sentido 0 o 1."),
) -> None:
    settings = _settings()
    path = settings.processed_dir / "route_direction_destinations.csv"
    if not path.exists():
        raise typer.BadParameter("Ejecuta primero: python run_pipeline.py")

    frame = pd.read_csv(path, dtype=str)
    query = route.strip().casefold()
    route_mask = (
        frame["route_id"].str.strip().str.casefold().eq(query)
        | frame["route_name"].str.strip().str.casefold().eq(query)
    )
    selected = frame.loc[route_mask].copy()

    if selected.empty:
        console.print(
            f"[red]No se encontró el recorrido '{route}'.[/red] "
            "Consulta los disponibles con: python -m redopt.cli list-routes"
        )
        raise typer.Exit(code=2)

    if direction is not None:
        selected = selected.loc[
            selected["direction_id"].astype(str).eq(str(direction))
        ]
        if selected.empty:
            available = sorted(
                frame.loc[route_mask, "direction_id"].dropna().unique()
            )
            available_text = ", ".join(map(str, available))
            console.print(
                f"[red]El recorrido '{route}' no tiene el sentido "
                f"'{direction}'.[/red] Sentidos disponibles: {available_text}."
            )
            raise typer.Exit(code=2)

    selected["_direction_order"] = pd.to_numeric(
        selected["direction_id"], errors="coerce"
    )
    selected["_rank_order"] = pd.to_numeric(
        selected["destination_rank"], errors="coerce"
    )
    selected = selected.sort_values(
        ["_direction_order", "_rank_order", "destination_clean"],
        kind="stable",
    )

    display = _destination_display_frame(selected)
    table = Table(title=f"Destinos del recorrido {route}")
    for column in display.columns:
        table.add_column(
            column,
            no_wrap=column in {
                "Recorrido",
                "Sentido",
                "Viajes",
                "Participación",
                "Principal",
            },
        )
    for _, row in display.iterrows():
        table.add_row(*(str(row[column]) for column in display.columns))
    console.print(table)
    console.print(f"Mostrando {len(display)} destino(s).")


@app.command("audit-circular-routes")
def audit_circular_routes_command(
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD que debe cubrir el snapshot GTFS.",
    ),
    top: int = typer.Option(
        20,
        "--top",
        min=1,
        max=200,
        help="Cantidad máxima de recorridos circulares mostrados.",
    ),
) -> None:
    settings = _settings()
    try:
        selected_date = date.fromisoformat(reference_date.strip())
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    try:
        _snapshot, gtfs_dir, network_dir = _reference_gtfs(
            settings,
            selected_date,
        )
        result = audit_circular_routes(
            circularity_path=network_dir / "route_circularity.csv",
            feed_info_path=gtfs_dir / "feed_info.txt",
            reports_dir=settings.reports_dir,
            reference_date=selected_date,
            top_n=top,
        )
    except (
        CircularRouteAuditError,
        GtfsSnapshotError,
        OSError,
        ValueError,
    ) as exc:
        console.print(
            "[red]No se pudo auditar la circularidad:[/red] "
            f"{exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            f"Circularidad GTFS — {result.reference_date} — "
            f"{result.feed_version}"
        )
    )
    summary.add_column("Métrica")
    summary.add_column("Valor", justify="right")
    summary.add_row(
        "Recorrido-sentido clasificados",
        f"{result.route_direction_rows:,}",
    )
    summary.add_row(
        "Circulares confirmados",
        f"{result.confirmed_circular_rows:,}",
    )
    summary.add_row(
        "Patrones mixtos por revisar",
        f"{result.mixed_pattern_review_rows:,}",
    )
    summary.add_row(
        "Geometría insuficiente",
        f"{result.insufficient_geometry_rows:,}",
    )
    summary.add_row(
        "Viajes de plantillas circulares",
        f"{result.circular_trip_templates:,}",
    )
    summary.add_row(
        "Participación de viajes circulares",
        (
            f"{_format_number_es(
                result.circular_trip_template_share_pct,
                4,
            )}%"
        ),
    )
    summary.add_row("Estado", result.overall_status)
    console.print(summary)

    routes = Table(title=f"Circulares prioritarios — top {top}")
    routes.add_column("Recorrido")
    routes.add_column("Sentido", justify="right")
    routes.add_column("Destino")
    routes.add_column("Viajes", justify="right")
    routes.add_column("Distancia", justify="right")
    routes.add_column("Cierre", justify="right")
    routes.add_column("Modelo de carga")
    for row in result.top_circular_routes:
        routes.add_row(
            str(row["route_id"]),
            str(row["direction_id"]),
            str(row["destination"]),
            f"{int(row['scheduled_trip_templates']):,}",
            f"{_format_number_es(row['median_trip_distance_km'], 2)} km",
            (
                f"{_format_number_es(
                    row['median_terminal_distance_km'],
                    3,
                )} km"
            ),
            str(row["load_profile_model_status"]),
        )
    console.print(routes)
    console.print(
        "Umbrales: distancia >= "
        f"{result.thresholds['minimum_trip_distance_km']} km; "
        "cierre <= "
        f"{result.thresholds['maximum_terminal_gap_km']} km; "
        "razón de cierre <= "
        f"{result.thresholds['maximum_closure_ratio_pct']}%."
    )
    console.print(f"Clasificación: {result.source_path}")
    console.print(f"Reporte: {result.report_path}")
    console.print(
        "[yellow]La detección marca compatibilidad del modelo; no "
        "modifica perfiles de carga automáticamente.[/yellow]"
    )


@app.command("map-route")
def map_route(
    route: str = typer.Option(..., help="route_id o nombre corto."),
    direction: str | None = typer.Option(
        None,
        help=(
            "Sentido 0 o 1. Si se omite, muestra todos los "
            "sentidos disponibles."
        ),
    ),
    destination: str | None = typer.Option(
        None,
        help="Destino exacto mostrado por route-destinations.",
    ),
    reference_date: str | None = typer.Option(
        None,
        "--reference-date",
        help=(
            "Fecha AAAA-MM-DD del snapshot GTFS. Si se omite, usa "
            "el feed actual descargado por run_pipeline.py."
        ),
    ),
) -> None:
    settings = _settings()
    snapshot: GtfsSnapshot | None = None
    if reference_date is None:
        gtfs_dir = settings.raw_dir / "gtfs"
    else:
        try:
            selected_date = date.fromisoformat(reference_date.strip())
        except ValueError:
            raise typer.BadParameter(
                "--reference-date debe usar el formato AAAA-MM-DD."
            ) from None
        snapshot, gtfs_dir, _ = _reference_gtfs(
            settings,
            selected_date,
        )
    if not gtfs_dir.exists():
        raise typer.BadParameter("Ejecuta primero: python run_pipeline.py")

    try:
        output = create_route_map(
            gtfs_dir=gtfs_dir,
            output_dir=settings.reports_dir / "maps",
            route_query=route,
            direction_id=direction,
            destination_query=destination,
        )
    except ValueError as exc:
        console.print(f"[red]No se pudo crear el mapa:[/red] {exc}")
        raise typer.Exit(code=2) from None
    console.print(f"[green]Mapa creado:[/green] {output}")
    if snapshot is not None:
        console.print(
            f"Snapshot temporal: {snapshot.feed_version} "
            f"({reference_date})"
        )
    console.print(f'Para abrirlo: Start-Process "{output}"')


@app.command("process-demand")
def process_demand(
    input_path: Path | None = typer.Option(
        None,
        "--input",
        help=(
            "Archivo oficial Subidas_Paradero_Estacion_AAAA.MM.xlsx. "
            "Si se omite, se busca en data/raw/demand."
        ),
    ),
) -> None:
    settings = _settings()
    if input_path is None:
        demand_dir = settings.raw_dir / "demand"
        candidates = sorted(demand_dir.glob("*.xlsx"))
        if not candidates:
            raise typer.BadParameter(
                "No hay archivos XLSX en data/raw/demand. "
                "Descarga primero la matriz oficial de subidas."
            )
        if len(candidates) > 1:
            candidate_text = ", ".join(path.name for path in candidates)
            raise typer.BadParameter(
                "Hay más de un XLSX de demanda. Indica --input. "
                f"Disponibles: {candidate_text}"
            )
        input_path = candidates[0]

    if not input_path.exists():
        raise typer.BadParameter(
            f"No existe el archivo de demanda: {input_path}"
        )
    gtfs_stops_path = settings.raw_dir / "gtfs" / "stops.txt"
    if not gtfs_stops_path.exists():
        raise typer.BadParameter(
            "No existe data/raw/gtfs/stops.txt. "
            "Ejecuta primero: python run_pipeline.py"
        )

    try:
        historical_gtfs_stops_paths = sorted(
            (settings.raw_dir / "gtfs_history").glob("*/stops.txt"),
            reverse=True,
        )
        result = ingest_demand_workbook(
            source_path=input_path,
            gtfs_stops_path=gtfs_stops_path,
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
            historical_gtfs_stops_paths=historical_gtfs_stops_paths,
        )
    except (DemandValidationError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo procesar la demanda:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    console.print("[green]Demanda procesada correctamente.[/green]")
    console.print(f"Período: {result.period}")
    console.print(f"Filas: {result.rows}")
    console.print(
        "Cobertura GTFS de referencia en filas BUS: "
        f"{result.bus_row_coverage_pct:.2f}%"
    )
    console.print(
        "Cobertura GTFS de referencia en demanda BUS: "
        f"{result.bus_demand_coverage_pct:.2f}%"
    )
    console.print(
        "Cobertura GTFS vigente en demanda BUS: "
        f"{result.bus_current_demand_coverage_pct:.2f}%"
    )
    console.print(
        "Filas BUS históricas / no asignadas / sin coincidencia: "
        f"{result.bus_historical_rows} / "
        f"{result.bus_unassigned_rows} / "
        f"{result.bus_unmatched_rows}"
    )
    console.print(f"Parquet: {result.output_path}")
    console.print(f"Reporte: {result.report_path}")


@app.command("demand-summary")
def demand_summary(
    day_type: str = typer.Option(
        "LABORAL",
        help="LABORAL, SABADO, DOMINGO o FESTIVO.",
    ),
    period: str | None = typer.Option(
        None,
        help="Período AAAA-MM. Se infiere si existe uno solo.",
    ),
    top: int = typer.Option(10, min=1, max=50),
) -> None:
    settings = _settings()
    if period:
        period_token = period.strip().replace("-", "_")
        candidates = [
            settings.processed_dir
            / f"demand_boardings_{period_token}.parquet"
        ]
    else:
        candidates = sorted(
            settings.processed_dir.glob("demand_boardings_*.parquet")
        )
    existing = [path for path in candidates if path.exists()]
    if not existing:
        raise typer.BadParameter(
            "No existe demanda procesada para la selección. "
            "Ejecuta primero: python -m redopt.cli process-demand"
        )
    if len(existing) > 1:
        available = ", ".join(
            path.stem.removeprefix("demand_boardings_").replace("_", "-")
            for path in existing
        )
        raise typer.BadParameter(
            "Hay más de un período. Indica --period AAAA-MM. "
            f"Disponibles: {available}"
        )

    try:
        summary = build_demand_summary(
            existing[0],
            settings.reports_dir,
            day_type=day_type,
            top_n=top,
        )
    except (DemandSummaryError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo construir el resumen:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    kpis = Table(
        title=(
            f"KPIs de demanda — {summary.period} — "
            f"{summary.day_type}"
        )
    )
    kpis.add_column("Métrica")
    kpis.add_column("Valor", justify="right")
    kpis.add_row(
        "Subidas promedio",
        _format_number_es(summary.total_average_boardings),
    )
    kpis.add_row("Media hora punta", summary.peak_time_slot)
    kpis.add_row(
        "Subidas en media hora punta",
        _format_number_es(summary.peak_average_boardings),
    )
    kpis.add_row(
        "Cobertura demanda BUS en referencias GTFS",
        f"{_format_number_es(summary.bus_demand_coverage_pct, 2)}%",
    )
    kpis.add_row(
        "Cobertura demanda BUS en GTFS vigente",
        f"{_format_number_es(summary.bus_current_demand_coverage_pct, 2)}%",
    )
    kpis.add_row(
        "Subidas BUS con referencia histórica",
        _format_number_es(summary.historical_bus_average_boardings),
    )
    kpis.add_row(
        "Subidas BUS no asignables",
        _format_number_es(summary.unassigned_bus_average_boardings),
    )
    kpis.add_row(
        "Subidas BUS sin coincidencia",
        _format_number_es(summary.unmatched_bus_average_boardings),
    )
    console.print(kpis)

    modes = Table(title="Demanda por modo")
    modes.add_column("Modo")
    modes.add_column("Subidas promedio", justify="right")
    modes.add_column("Participación", justify="right")
    for row in summary.by_mode:
        modes.add_row(
            str(row["mode"]),
            _format_number_es(row["average_boardings"]),
            f"{_format_number_es(row['share_pct'], 2)}%",
        )
    console.print(modes)

    communes = Table(title=f"Top {top} comunas")
    communes.add_column("Comuna")
    communes.add_column("Subidas promedio", justify="right")
    for row in summary.top_communes:
        communes.add_row(
            str(row["commune"]),
            _format_number_es(row["average_boardings"]),
        )
    console.print(communes)

    stops = Table(title=f"Top {top} paraderos BUS")
    stops.add_column("Paradero")
    stops.add_column("Comuna")
    stops.add_column("Subidas promedio", justify="right")
    for row in summary.top_bus_stops:
        stops.add_row(
            str(row["stop_id"]),
            str(row["commune"]),
            _format_number_es(row["average_boardings"]),
        )
    console.print(stops)

    if summary.bus_match_exceptions:
        unmatched = Table(
            title="Excepciones de homologación temporal BUS"
        )
        unmatched.add_column("Estado", no_wrap=True)
        unmatched.add_column("Referencia", no_wrap=True)
        unmatched.add_column("Código", no_wrap=True)
        unmatched.add_column("Comuna")
        unmatched.add_column("Filas", justify="right")
        unmatched.add_column("Promedio", justify="right")
        status_labels = {
            "HISTORICAL": "Histórico",
            "UNASSIGNED": "Sin asignar",
            "UNMATCHED": "Sin match",
        }
        for row in summary.bus_match_exceptions:
            unmatched.add_row(
                status_labels.get(
                    str(row["gtfs_match_status"]),
                    str(row["gtfs_match_status"]),
                ),
                str(row["gtfs_reference"] or "N/D"),
                str(row["stop_id"]),
                str(row["commune"]),
                str(row["rows"]),
                _format_number_es(row["average_boardings"]),
            )
        console.print(unmatched)

    console.print(f"Reporte: {summary.report_path}")


@app.command("download-stages")
def download_stages(
    dates: list[str] = typer.Option(
        ...,
        "--date",
        help=(
            "Día AAAA-MM-DD que se descargará desde el ZIP. "
            "La opción puede repetirse."
        ),
    ),
    force: bool = typer.Option(
        False,
        "--force",
        help="Reemplaza archivos diarios ya descargados.",
    ),
) -> None:
    settings = _settings()
    try:
        results = download_stage_days(
            archive_url=settings.stages_url,
            dates=dates,
            output_dir=settings.raw_dir / "stages",
            reports_dir=settings.reports_dir,
            force=force,
        )
    except (StageValidationError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudieron descargar las etapas:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    for result in results:
        status = (
            "reutilizado"
            if result.reused_existing_file
            else "descargado y verificado"
        )
        size_mib = result.member_size_bytes / (1024**2)
        console.print(
            f"[green]{result.service_date}:[/green] {status} "
            f"({size_mib:.1f} MiB)"
        )
        console.print(f"Archivo: {result.output_path}")
    console.print(
        "Siguiente paso: python -m redopt.cli process-stages"
    )


@app.command("process-stages")
def process_stages(
    input_paths: list[Path] = typer.Option(
        [],
        "--input",
        help=(
            "CSV.GZ diario de etapas. Puede repetirse. "
            "Si se omite, se procesan todos los archivos descargados."
        ),
    ),
    chunk_size: int = typer.Option(
        250_000,
        "--chunk-size",
        min=10_000,
        max=2_000_000,
        help="Filas leídas por bloque; controla memoria y velocidad.",
    ),
) -> None:
    settings = _settings()
    selected_paths = input_paths or sorted(
        (settings.raw_dir / "stages").glob("*.etapas.csv.gz")
    )
    if not selected_paths:
        raise typer.BadParameter(
            "No hay CSV.GZ en data/raw/stages. Ejecuta primero: "
            "python -m redopt.cli download-stages --date AAAA-MM-DD"
        )

    try:
        def show_progress(
            path: Path,
            file_records: int,
            cumulative_records: int,
        ) -> None:
            console.print(
                f"[cyan]Procesado {path.name}:[/cyan] "
                f"{file_records:,} registros "
                f"({cumulative_records:,} acumulados)."
            )

        result = aggregate_stage_files(
            source_paths=selected_paths,
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
            chunk_size=chunk_size,
            progress_callback=show_progress,
        )
    except (StageValidationError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudieron procesar las etapas:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    console.print("[green]Etapas procesadas correctamente.[/green]")
    console.print(f"Período: {result.period}")
    console.print(f"Días: {', '.join(result.service_dates)}")
    console.print(
        "Registros fuente / filas agregadas: "
        f"{result.input_records:,} / {result.output_rows:,}"
    )
    console.print(
        "Subidas expandidas: "
        f"{_format_number_es(result.total_expanded_boardings)}"
    )
    console.print(
        "Registros no utilizables para servicio-parada: "
        f"{result.unusable_route_assignment_records:,}"
    )
    console.print(
        "Privacidad: no se persistieron identificadores de tarjetas."
    )
    console.print(f"Parquet: {result.output_path}")
    console.print(f"Reporte: {result.report_path}")


@app.command("process-stage-od")
def process_stage_od(
    input_paths: list[Path] = typer.Option(
        [],
        "--input",
        help=(
            "CSV.GZ diario de etapas. Puede repetirse. "
            "Si se omite, se procesan todos los archivos descargados."
        ),
    ),
    chunk_size: int = typer.Option(
        250_000,
        "--chunk-size",
        min=10_000,
        max=2_000_000,
        help="Filas leídas por bloque; controla memoria y velocidad.",
    ),
) -> None:
    settings = _settings()
    selected_paths = input_paths or sorted(
        (settings.raw_dir / "stages").glob("*.etapas.csv.gz")
    )
    if not selected_paths:
        raise typer.BadParameter(
            "No hay CSV.GZ en data/raw/stages. Ejecuta primero: "
            "python -m redopt.cli download-stages --date AAAA-MM-DD"
        )
    try:
        def show_progress(
            path: Path,
            file_records: int,
            cumulative_records: int,
        ) -> None:
            console.print(
                f"[cyan]OD procesado {path.name}:[/cyan] "
                f"{file_records:,} registros "
                f"({cumulative_records:,} acumulados)."
            )

        result = aggregate_stage_od_files(
            source_paths=selected_paths,
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
            chunk_size=chunk_size,
            progress_callback=show_progress,
        )
    except (StageOdValidationError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudieron procesar los pares OD:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(title=f"Pares origen–destino — {result.period}")
    summary.add_column("Métrica")
    summary.add_column("Valor", justify="right")
    summary.add_row(
        "Abordajes BUS/ZP",
        _format_number_es(result.bus_zp_expanded_boardings),
    )
    summary.add_row(
        "Cobertura con bajada completa",
        (
            _format_number_es(
                result.complete_alighting_demand_coverage_pct,
                2,
            )
            + "%"
        ),
    )
    summary.add_row(
        "Cobertura estricta mismo servicio",
        (
            _format_number_es(
                result.strict_demand_coverage_pct,
                2,
            )
            + "%"
        ),
    )
    summary.add_row(
        "Etapas con cambio de servicio excluidas",
        f"{result.different_service_records:,}",
    )
    summary.add_row(
        "Bajadas marcadas pero incompletas",
        f"{result.incomplete_flagged_alighting_records:,}",
    )
    summary.add_row("Filas agregadas", f"{result.output_rows:,}")
    console.print(summary)
    console.print(
        "Privacidad: no se leyeron ni persistieron identificadores "
        "de tarjetas o viajes."
    )
    console.print(f"Parquet: {result.output_path}")
    console.print(f"Reporte: {result.report_path}")


@app.command("compare-stage-demand")
def compare_stage_demand(
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="Tipo de día que se comparará.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM.",
    ),
    tolerance_pct: float = typer.Option(
        5.0,
        "--tolerance-pct",
        min=0.0,
        max=100.0,
        help="Diferencia porcentual absoluta máxima aceptada.",
    ),
) -> None:
    settings = _settings()
    period_token = period.strip().replace("-", "_")
    stage_path = (
        settings.processed_dir
        / f"stage_boardings_{period_token}.parquet"
    )
    demand_path = (
        settings.processed_dir
        / f"demand_boardings_{period_token}.parquet"
    )
    try:
        result = compare_stage_to_reference_demand(
            stage_path=stage_path,
            demand_path=demand_path,
            reports_dir=settings.reports_dir,
            day_type=day_type,
            tolerance_pct=tolerance_pct,
        )
    except (StageDemandComparisonError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudieron comparar las fuentes:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    table = Table(
        title=(
            f"Etapas vs. demanda de referencia — {result.period} — "
            f"{result.day_type}"
        )
    )
    table.add_column("Modo")
    table.add_column("Etapas", justify="right")
    table.add_column("Referencia", justify="right")
    table.add_column("Diferencia", justify="right")
    table.add_column("Control", justify="center")
    for row in result.by_mode:
        table.add_row(
            str(row["mode"]),
            _format_number_es(row["stage_daily_average"]),
            _format_number_es(row["reference_average"]),
            f"{_format_number_es(row['difference_pct'], 2)}%",
            "OK" if row["within_tolerance"] else "REVISAR",
        )
    table.add_section()
    table.add_row(
        "TOTAL",
        _format_number_es(result.total_stage_daily_average),
        _format_number_es(result.total_reference_average),
        f"{_format_number_es(result.total_difference_pct, 2)}%",
        "OK" if result.total_within_tolerance else "REVISAR",
    )
    console.print(table)
    console.print(
        "Días de etapas considerados: " + ", ".join(result.stage_dates)
    )
    console.print(
        "Nota: se compara el promedio de los días descargados contra el "
        "promedio oficial del tipo de día; no se espera igualdad exacta."
    )
    console.print(f"Reporte: {result.report_path}")


@app.command("build-service-crosswalk")
def build_service_crosswalk(
    reference_date: str = typer.Option(
        ...,
        "--reference-date",
        help="Fecha operacional de referencia en formato AAAA-MM-DD.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM del Parquet de etapas.",
    ),
    input_path: Path | None = typer.Option(
        None,
        "--input",
        help=(
            "Consolidado oficial de Parámetros de Operación. "
            "Si se omite, se busca en data/raw/operations."
        ),
    ),
) -> None:
    settings = _settings()
    try:
        selected_date = date.fromisoformat(reference_date.strip())
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None

    if input_path is None:
        candidates = sorted(
            (settings.raw_dir / "operations").glob("*.xlsx")
        )
        if not candidates:
            raise typer.BadParameter(
                "No hay libros XLSX en data/raw/operations."
            )
        if len(candidates) > 1:
            available = ", ".join(path.name for path in candidates)
            raise typer.BadParameter(
                "Hay más de un libro operacional. Indica --input. "
                f"Disponibles: {available}"
            )
        input_path = candidates[0]

    period_token = period.strip().replace("-", "_")
    stage_path = (
        settings.processed_dir
        / f"stage_boardings_{period_token}.parquet"
    )
    snapshot, _, network_dir = _reference_gtfs(
        settings,
        selected_date,
        require_network_tables=True,
    )
    route_catalog_path = network_dir / "route_catalog.csv"
    try:
        result = build_stage_service_crosswalk(
            stage_path=stage_path,
            operations_path=input_path,
            route_catalog_path=route_catalog_path,
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
            reference_date=selected_date,
        )
    except (ServiceCrosswalkError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo construir la homologación:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            "Homologación servicio técnico a recorrido-sentido "
            f"— {result.reference_date}"
        )
    )
    summary.add_column("Métrica")
    summary.add_column("Valor", justify="right")
    summary.add_row("Snapshot", result.snapshot_sheet)
    summary.add_row(
        "Vigencia inferida",
        f"{result.snapshot_valid_from} a {result.snapshot_valid_to}",
    )
    summary.add_row(
        "Códigos técnicos homologados",
        (
            f"{result.matched_unique_service_codes} / "
            f"{result.unique_service_codes}"
        ),
    )
    summary.add_row(
        "Cobertura de registros",
        f"{_format_number_es(result.operations_record_coverage_pct, 2)}%",
    )
    summary.add_row(
        "Cobertura de demanda",
        f"{_format_number_es(result.operations_demand_coverage_pct, 2)}%",
    )
    summary.add_row(
        "Cobertura demanda en recorrido-sentido GTFS vigente",
        f"{_format_number_es(result.gtfs_demand_coverage_pct, 2)}%",
    )
    console.print(summary)
    console.print(
        f"GTFS temporal: {snapshot.feed_version} "
        f"({snapshot.feed_start_date} a {snapshot.feed_end_date})"
    )

    if result.unmatched_services:
        exceptions = Table(title="Principales códigos no homologados")
        exceptions.add_column("Código técnico")
        exceptions.add_column("Registros", justify="right")
        exceptions.add_column("Subidas", justify="right")
        for row in result.unmatched_services[:10]:
            exceptions.add_row(
                str(row["technical_service_code"]),
                str(row["observed_stage_records"]),
                _format_number_es(row["expanded_boardings"]),
            )
        console.print(exceptions)

    console.print(f"Parquet: {result.output_path}")
    console.print(f"Reporte: {result.report_path}")


@app.command("download-operations")
def download_operations(
    force: bool = typer.Option(
        False,
        "--force",
        help="Reemplaza el consolidado ya descargado.",
    ),
) -> None:
    settings = _settings()
    try:
        result = download_operations_workbook(
            source_url=settings.operations_url,
            output_dir=settings.raw_dir / "operations",
            reports_dir=settings.reports_dir,
            force=force,
        )
    except (OperationsDownloadError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo descargar el consolidado operacional:[/red] "
            f"{exc}"
        )
        raise typer.Exit(code=2) from None

    status = (
        "reutilizado"
        if result.reused_existing_file
        else "descargado y verificado"
    )
    console.print(
        f"[green]Consolidado operacional {status}.[/green] "
        f"({result.size_bytes / (1024**2):.1f} MiB)"
    )
    console.print(f"Archivo: {result.output_path}")
    console.print(
        "Siguiente paso: python -m redopt.cli "
        "process-operational-supply --reference-date AAAA-MM-DD"
    )


@app.command("process-operational-supply")
def process_operational_supply(
    reference_date: str = typer.Option(
        ...,
        "--reference-date",
        help="Fecha operacional de referencia en formato AAAA-MM-DD.",
    ),
    input_path: Path | None = typer.Option(
        None,
        "--input",
        help=(
            "Consolidado oficial de Parámetros de Operación. "
            "Si se omite, se busca en data/raw/operations."
        ),
    ),
) -> None:
    settings = _settings()
    try:
        selected_date = date.fromisoformat(reference_date.strip())
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None

    if input_path is None:
        candidates = sorted(
            (settings.raw_dir / "operations").glob("*.xlsx")
        )
        if not candidates:
            raise typer.BadParameter(
                "No hay libros XLSX en data/raw/operations."
            )
        if len(candidates) > 1:
            available = ", ".join(path.name for path in candidates)
            raise typer.BadParameter(
                "Hay más de un libro operacional. Indica --input. "
                f"Disponibles: {available}"
            )
        input_path = candidates[0]

    snapshot, _, network_dir = _reference_gtfs(
        settings,
        selected_date,
        require_network_tables=True,
    )
    try:
        result = build_operational_supply(
            operations_path=input_path,
            route_catalog_path=network_dir / "route_catalog.csv",
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
            reference_date=selected_date,
        )
    except (OperationalSupplyError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo procesar la oferta operacional:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=f"Oferta operacional — {result.reference_date}"
    )
    summary.add_column("Métrica")
    summary.add_column("Valor", justify="right")
    summary.add_row("Snapshot", result.snapshot_sheet)
    summary.add_row(
        "Vigencia inferida",
        f"{result.snapshot_valid_from} a {result.snapshot_valid_to}",
    )
    summary.add_row("Filas totales", f"{result.output_rows:,}")
    summary.add_row("Filas con servicio", f"{result.active_rows:,}")
    summary.add_row("Recorridos", f"{result.unique_routes:,}")
    summary.add_row(
        "Recorrido-sentido",
        f"{result.unique_route_directions:,}",
    )
    summary.add_row(
        "Conciliaciones frecuencia-salidas fuera de tolerancia",
        f"{result.departure_balance_mismatches:,}",
    )
    summary.add_row(
        "Cobertura recorridos GTFS vigente",
        f"{_format_number_es(result.active_gtfs_route_coverage_pct, 2)}%",
    )
    summary.add_row(
        "Cobertura sentidos GTFS vigente",
        _format_number_es(
            result.active_gtfs_direction_coverage_pct,
            2,
        )
        + "%",
    )
    console.print(summary)
    day_types = Table(title="Oferta diaria programada por tipo de día")
    day_types.add_column("Tipo de día")
    day_types.add_column("Salidas", justify="right")
    day_types.add_column("Plazas", justify="right")
    day_types.add_column("Km-vehículo", justify="right")
    for row in result.by_day_type:
        day_types.add_row(
            str(row["day_type"]),
            _format_number_es(row["scheduled_departures"], 0),
            _format_number_es(
                row["scheduled_capacity_places"],
                0,
            ),
            _format_number_es(row["scheduled_vehicle_km"], 1),
        )
    console.print(day_types)
    console.print(
        f"GTFS temporal: {snapshot.feed_version} "
        f"({snapshot.feed_start_date} a {snapshot.feed_end_date})"
    )
    console.print(f"Parquet: {result.output_path}")
    console.print(f"Reporte: {result.report_path}")


@app.command("route-demand")
def route_demand(
    route: str = typer.Option(
        ...,
        "--route",
        help="Código comercial del recorrido, por ejemplo B03.",
    ),
    direction: int | None = typer.Option(
        None,
        "--direction",
        min=0,
        max=1,
        help="Sentido GTFS 0 o 1.",
    ),
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM.",
    ),
    crosswalk_date: str = typer.Option(
        "2026-04-13",
        "--crosswalk-date",
        help="Fecha AAAA-MM-DD de la homologación operacional.",
    ),
    top: int = typer.Option(
        10,
        "--top",
        min=1,
        max=50,
        help="Cantidad de paraderos mostrados por sentido.",
    ),
) -> None:
    settings = _settings()
    period_token = period.strip().replace("-", "_")
    crosswalk_token = crosswalk_date.strip().replace("-", "_")
    stage_path = (
        settings.processed_dir
        / f"stage_boardings_{period_token}.parquet"
    )
    crosswalk_path = (
        settings.processed_dir
        / f"stage_service_crosswalk_{crosswalk_token}.parquet"
    )
    route_catalog_path = settings.processed_dir / "route_catalog.csv"
    try:
        result = build_route_demand_summary(
            stage_path=stage_path,
            crosswalk_path=crosswalk_path,
            route_catalog_path=route_catalog_path,
            reports_dir=settings.reports_dir,
            route_query=route,
            day_type=day_type,
            direction_id=direction,
            top_n=top,
        )
    except (RouteDemandError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo resumir la demanda del recorrido:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            f"Demanda del recorrido {result.route_id} — "
            f"{result.day_type} — {result.period}"
        )
    )
    summary.add_column("Sentido")
    summary.add_column("Destino")
    summary.add_column("Días", justify="right")
    summary.add_column("Subidas promedio", justify="right")
    summary.add_column("Media hora punta")
    summary.add_column("Subidas punta", justify="right")
    for row in result.directions:
        summary.add_row(
            str(row["direction_id"]),
            str(row["destination"]),
            str(row["service_days"]),
            _format_number_es(row["average_boardings"]),
            str(row["peak_time_slot"]),
            _format_number_es(row["peak_average_boardings"]),
        )
    console.print(summary)
    console.print(
        "Subidas promedio del recorrido seleccionado: "
        f"{_format_number_es(result.average_boardings)}"
    )

    for row in result.directions:
        stops = Table(
            title=(
                f"Top {top} paraderos — sentido "
                f"{row['direction_id']} — {row['destination']}"
            )
        )
        stops.add_column("Paradero")
        stops.add_column("Comuna")
        stops.add_column("Subidas promedio", justify="right")
        for stop in row["top_stops"]:
            stops.add_row(
                str(stop["stop_id"] or "N/D"),
                str(stop["commune"] or "N/D"),
                _format_number_es(stop["average_boardings"]),
            )
        console.print(stops)
    console.print(
        "Fechas consideradas: " + ", ".join(result.service_dates)
    )
    console.print(f"Reporte: {result.report_path}")


@app.command("route-supply-demand")
def route_supply_demand(
    route: str = typer.Option(
        ...,
        "--route",
        help="Código comercial del recorrido, por ejemplo B03.",
    ),
    direction: int | None = typer.Option(
        None,
        "--direction",
        min=0,
        max=1,
        help="Sentido GTFS 0 o 1.",
    ),
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM del Parquet de etapas.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de oferta y homologación operacional.",
    ),
) -> None:
    settings = _settings()
    period_token = period.strip().replace("-", "_")
    try:
        selected_reference_date = date.fromisoformat(
            reference_date.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    date_token = selected_reference_date.isoformat().replace("-", "_")
    try:
        result = build_supply_demand_summary(
            stage_path=(
                settings.processed_dir
                / f"stage_boardings_{period_token}.parquet"
            ),
            crosswalk_path=(
                settings.processed_dir
                / f"stage_service_crosswalk_{date_token}.parquet"
            ),
            supply_path=(
                settings.processed_dir
                / f"operational_supply_{date_token}.parquet"
            ),
            route_catalog_path=(
                settings.processed_dir / "route_catalog.csv"
            ),
            reports_dir=settings.reports_dir,
            route_query=route,
            day_type=day_type,
            direction_id=direction,
        )
    except (SupplyDemandError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo cruzar oferta y demanda:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    overview = Table(
        title=(
            f"Oferta–demanda {result.route_id} — {result.day_type} — "
            f"{result.period}"
        )
    )
    overview.add_column("Sentido")
    overview.add_column("Destino")
    overview.add_column("Subidas/día", justify="right")
    overview.add_column("Salidas", justify="right")
    overview.add_column("Subidas/salida", justify="right")
    overview.add_column("Índice A/C", justify="right")
    overview.add_column("Subidas/km", justify="right")
    for row in result.directions:
        intensity = row["boarding_capacity_intensity_pct"]
        overview.add_row(
            str(row["direction_id"]),
            str(row["destination"]),
            _format_number_es(row["average_boardings"]),
            _format_number_es(row["scheduled_departures"]),
            _format_optional_number_es(
                row["boardings_per_departure"],
                2,
            ),
            (
                "N/D"
                if intensity is None
                else f"{_format_number_es(intensity, 2)}%"
            ),
            _format_optional_number_es(
                row["boardings_per_vehicle_km"],
                2,
            ),
        )
    console.print(overview)

    for direction_row in result.directions:
        periods = Table(
            title=(
                f"Detalle por período — sentido "
                f"{direction_row['direction_id']} — "
                f"{direction_row['destination']}"
            )
        )
        periods.add_column("Período")
        periods.add_column("Horario")
        periods.add_column("Subidas", justify="right")
        periods.add_column("Salidas", justify="right")
        periods.add_column("Subidas/salida", justify="right")
        periods.add_column("Índice A/C", justify="right")
        for row in direction_row["periods"]:
            intensity = row["boarding_capacity_intensity_pct"]
            periods.add_row(
                str(row["period_code"]),
                str(row["time_range"]),
                _format_number_es(row["average_boardings"]),
                _format_number_es(row["scheduled_departures"]),
                _format_optional_number_es(
                    row["boardings_per_departure"],
                    2,
                ),
                (
                    "N/D"
                    if intensity is None
                    else f"{_format_number_es(intensity, 2)}%"
                ),
            )
        console.print(periods)

    console.print(
        "[yellow]Índice A/C = abordajes promedio / plazas despachadas. "
        "No representa ocupación ni carga máxima del bus, porque un asiento "
        "puede ser usado por varios pasajeros durante el recorrido.[/yellow]"
    )
    if result.demand_without_scheduled_departures > 0:
        console.print(
            "[red]Control:[/red] hay "
            + _format_number_es(
                result.demand_without_scheduled_departures
            )
            + " abordajes promedio en períodos sin salidas programadas."
        )
    console.print(
        "Fechas de demanda: " + ", ".join(result.service_dates)
    )
    console.print(
        f"Fecha de oferta programada: {result.reference_date}"
    )
    console.print(f"Reporte: {result.report_path}")


@app.command("route-load-profile")
def route_load_profile(
    route: str = typer.Option(
        ...,
        "--route",
        help="Código comercial del recorrido, por ejemplo B03.",
    ),
    direction: int | None = typer.Option(
        None,
        "--direction",
        min=0,
        max=1,
        help="Sentido GTFS 0 o 1.",
    ),
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM del Parquet OD.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de oferta y homologación.",
    ),
    model: str = typer.Option(
        "linear",
        "--model",
        help=(
            "LINEAR (predeterminado seguro) o CIRCULAR "
            "(selección explícita)."
        ),
    ),
) -> None:
    settings = _settings()
    try:
        selected_reference_date = date.fromisoformat(
            reference_date.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    period_token = period.strip().replace("-", "_")
    date_token = selected_reference_date.isoformat().replace("-", "_")
    snapshot, _, network_dir = _reference_gtfs(
        settings,
        selected_reference_date,
        require_network_tables=True,
    )
    try:
        result = build_route_load_profile(
            od_path=(
                settings.processed_dir
                / f"stage_od_{period_token}.parquet"
            ),
            stop_crosswalk_path=(
                settings.processed_dir
                / f"demand_boardings_{period_token}.parquet"
            ),
            crosswalk_path=(
                settings.processed_dir
                / f"stage_service_crosswalk_{date_token}.parquet"
            ),
            supply_path=(
                settings.processed_dir
                / f"operational_supply_{date_token}.parquet"
            ),
            trip_sequence_path=network_dir
            / "trip_stop_sequence.parquet",
            route_catalog_path=network_dir / "route_catalog.csv",
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
            route_query=route,
            day_type=day_type,
            direction_id=direction,
            profile_model=model,
            route_circularity_path=(
                network_dir / "route_circularity.csv"
            ),
            historical_gtfs_dirs=sorted(
                path
                for path in (settings.raw_dir / "gtfs_history").glob("*")
                if path.is_dir()
            ),
        )
    except (LoadProfileError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo construir el perfil de carga:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            f"Perfil de carga {result.route_id} — {result.day_type} — "
            f"{result.period}"
        )
    )
    summary.add_column("Sentido")
    summary.add_column("Modelo")
    summary.add_column("Destino")
    summary.add_column("GTFS")
    summary.add_column("Paradas", justify="right")
    summary.add_column("Viajes OD/día", justify="right")
    summary.add_column("Mapeados/día", justify="right")
    summary.add_column("Cobertura", justify="right")
    for row in result.directions:
        summary.add_row(
            str(row["direction_id"]),
            str(row["profile_model"]),
            str(row["destination"]),
            str(row["gtfs_reference"]),
            str(row["sequence_stops"]),
            _format_number_es(row["strict_average_passenger_trips"]),
            _format_number_es(row["mapped_average_passenger_trips"]),
            (
                _format_number_es(
                    row["sequence_coverage_pct"],
                    2,
                )
                + "%"
            ),
        )
    console.print(summary)
    console.print(
        f"GTFS temporal: {snapshot.feed_version} "
        f"({snapshot.feed_start_date} a {snapshot.feed_end_date})"
    )
    console.print(
        "Cobertura de homologación de paradas: "
        f"{_format_number_es(result.stop_homology_coverage_pct, 2)}%"
    )
    if result.profile_model == "CIRCULAR":
        console.print(
            "Comparación con modelo lineal: "
            f"{_format_number_es(
                result.linear_baseline_sequence_coverage_pct,
                2,
            )}% -> "
            f"{_format_number_es(result.sequence_coverage_pct, 2)}% "
            "(ganancia "
            f"{_format_number_es(result.coverage_gain_pct_points, 2)} pp)."
        )
        console.print(
            "Viajes OD recuperados por día: "
            f"{_format_number_es(
                result.average_recovered_passenger_trips,
                2,
            )}."
        )
        console.print(
            "Sensibilidad máxima al punto de corte: "
            f"{_format_number_es(
                result.cut_sensitivity_max_coverage_delta_pct,
                10,
            )} pp."
        )
        console.print(
            "[yellow]El modelo circular fue solicitado explícitamente; "
            "no reemplaza el perfil lineal ni habilita cambios "
            "automáticos.[/yellow]"
        )
    if result.sequence_coverage_pct < 90.0:
        console.print(
            "[yellow]Advertencia de calidad: sólo "
            f"{_format_number_es(result.sequence_coverage_pct, 2)}% "
            "de la demanda OD sigue el orden de la secuencia GTFS "
            "seleccionada. Usa este perfil como diagnóstico exploratorio "
            "hasta revisar variantes o recorridos circulares.[/yellow]"
        )

    peaks = Table(title="Tramo de mayor carga estimada por período")
    peaks.add_column("Sentido")
    peaks.add_column("Período")
    peaks.add_column("Tramo")
    peaks.add_column("Pasajeros/día", justify="right")
    peaks.add_column("Salidas", justify="right")
    peaks.add_column("Pasajeros/salida", justify="right")
    peaks.add_column("Carga estimada", justify="right")
    peaks.add_column("Límite superior IC95", justify="right")
    for direction_row in result.directions:
        for row in direction_row["peak_periods"]:
            load_factor = row["estimated_load_factor_pct"]
            upper_load_factor = row[
                "estimated_load_factor_ci95_upper_pct"
            ]
            peaks.add_row(
                str(direction_row["direction_id"]),
                str(row["period_code"]),
                (
                    f"{row['from_stop_id']} -> "
                    f"{row['to_stop_id']}"
                ),
                _format_number_es(
                    row["average_passenger_crossings_per_day"]
                ),
                _format_number_es(row["scheduled_departures"]),
                _format_optional_number_es(
                    row["estimated_passengers_per_departure"],
                    2,
                ),
                (
                    "N/D"
                    if load_factor is None
                    else f"{_format_number_es(load_factor, 2)}%"
                ),
                (
                    "N/D"
                    if upper_load_factor is None
                    else f"{_format_number_es(upper_load_factor, 2)}%"
                ),
            )
    console.print(peaks)
    console.print(
        "IC95 elegible: "
        f"{result.sampling_uncertainty_eligible_rows:,}/"
        f"{result.output_rows:,} tramos; ancho relativo mediano: "
        + (
            "N/D"
            if result.sampling_uncertainty_median_relative_ci95_width_pct
            is None
            else _format_number_es(
                result.sampling_uncertainty_median_relative_ci95_width_pct,
                2,
            )
            + "%"
        )
        + "."
    )
    console.print(
        "[yellow]La carga estimada es un promedio por salida programada "
        "sobre una secuencia GTFS representativa; no es la carga máxima "
        "observada de un bus individual.[/yellow]"
    )
    console.print(
        "Fechas consideradas: " + ", ".join(result.service_dates)
    )
    console.print(f"Parquet: {result.output_path}")
    console.print(f"Reporte: {result.report_path}")


@app.command("audit-circular-load-readiness")
def audit_circular_load_readiness_command(
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM del Parquet OD.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de oferta y homologación.",
    ),
    top: int = typer.Option(
        20,
        "--top",
        min=1,
        max=200,
        help="Cantidad de candidatos listados en el reporte.",
    ),
) -> None:
    settings = _settings()
    try:
        selected_reference_date = date.fromisoformat(
            reference_date.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    period_token = period.strip().replace("-", "_")
    date_token = selected_reference_date.isoformat().replace("-", "_")
    snapshot, _, network_dir = _reference_gtfs(
        settings,
        selected_reference_date,
        require_network_tables=True,
    )
    try:
        result = audit_circular_load_readiness(
            circularity_path=network_dir / "route_circularity.csv",
            service_crosswalk_path=(
                settings.processed_dir
                / f"stage_service_crosswalk_{date_token}.parquet"
            ),
            od_path=(
                settings.processed_dir
                / f"stage_od_{period_token}.parquet"
            ),
            stop_crosswalk_path=(
                settings.processed_dir
                / f"demand_boardings_{period_token}.parquet"
            ),
            supply_path=(
                settings.processed_dir
                / f"operational_supply_{date_token}.parquet"
            ),
            trip_sequence_path=(
                network_dir / "trip_stop_sequence.parquet"
            ),
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
            day_type=day_type,
            top_n=top,
        )
    except (
        CircularLoadReadinessError,
        LoadProfileError,
        OSError,
        ValueError,
    ) as exc:
        console.print(
            "[red]No se pudo auditar la preparación circular:[/red] "
            f"{exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(title="Preparación de perfiles de carga circulares")
    summary.add_column("Indicador")
    summary.add_column("Resultado", justify="right")
    summary.add_row(
        "Sentidos circulares confirmados",
        str(result.confirmed_circular_route_directions),
    )
    summary.add_row(
        "Con homologación operacional",
        str(result.operationally_mapped_route_directions),
    )
    summary.add_row(
        "Con demanda OD",
        str(result.route_directions_with_od),
    )
    summary.add_row(
        "Listos para revisión humana",
        str(result.ready_route_directions),
    )
    console.print(summary)

    statuses = Table(title="Resultado de las reglas de calidad")
    statuses.add_column("Estado")
    statuses.add_column("Sentidos", justify="right")
    for status, count in result.status_counts.items():
        statuses.add_row(status, str(count))
    console.print(statuses)

    candidates = Table(title="Candidatos prioritarios")
    candidates.add_column("Rango", justify="right")
    candidates.add_column("Recorrido")
    candidates.add_column("Sentido")
    candidates.add_column("Destino")
    candidates.add_column("Nivel")
    candidates.add_column("OD/día", justify="right")
    candidates.add_column("Ganancia", justify="right")
    candidates.add_column("OD recuperados/día", justify="right")
    for row in result.top_ready_candidates:
        candidates.add_row(
            str(row["priority_rank"]),
            str(row["route_id"]),
            str(row["direction_id"]),
            str(row["destination"]),
            str(row["priority_tier"]),
            _format_number_es(row["strict_od_trips_per_day"], 1),
            (
                _format_number_es(
                    row["coverage_gain_pct_points"],
                    2,
                )
                + " pp"
            ),
            _format_number_es(
                row["recovered_od_trips_per_day"],
                1,
            ),
        )
    console.print(candidates)
    console.print(
        f"GTFS temporal: {snapshot.feed_version} "
        f"({snapshot.feed_start_date} a {snapshot.feed_end_date})"
    )
    console.print(
        "[yellow]Control: esta auditoría sólo recomienda candidatos. "
        "Todos requieren revisión humana y ningún perfil se genera o "
        "reemplaza automáticamente.[/yellow]"
    )
    console.print(f"Parquet: {result.output_path}")
    console.print(f"CSV: {result.csv_path}")
    console.print(f"Reporte: {result.report_path}")


@app.command("circular-load-pilot")
def circular_load_pilot_command(
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM del Parquet OD.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de oferta y homologación.",
    ),
    top: int = typer.Option(
        5,
        "--top",
        min=1,
        max=20,
        help="Cantidad de candidatos prioritarios del piloto.",
    ),
    generate: bool = typer.Option(
        False,
        "--generate",
        help=(
            "Genera perfiles faltantes o desactualizados mediante una "
            "solicitud explícita."
        ),
    ),
    force: bool = typer.Option(
        False,
        "--force",
        help="Regenera todos los perfiles; requiere --generate.",
    ),
) -> None:
    settings = _settings()
    try:
        selected_reference_date = date.fromisoformat(
            reference_date.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    period_token = period.strip().replace("-", "_")
    date_token = selected_reference_date.isoformat().replace("-", "_")
    snapshot, _, network_dir = _reference_gtfs(
        settings,
        selected_reference_date,
        require_network_tables=True,
    )
    try:
        result = run_circular_load_pilot(
            readiness_path=(
                settings.processed_dir
                / (
                    f"circular_load_readiness_{date_token}_"
                    f"{day_type.strip().lower()}.parquet"
                )
            ),
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
            top_n=top,
            generate_profiles=generate,
            force=force,
            expected_period=period.strip(),
            expected_reference_date=(
                selected_reference_date.isoformat()
            ),
            expected_day_type=day_type.strip().upper(),
            od_path=(
                settings.processed_dir
                / f"stage_od_{period_token}.parquet"
            ),
            stop_crosswalk_path=(
                settings.processed_dir
                / f"demand_boardings_{period_token}.parquet"
            ),
            service_crosswalk_path=(
                settings.processed_dir
                / f"stage_service_crosswalk_{date_token}.parquet"
            ),
            supply_path=(
                settings.processed_dir
                / f"operational_supply_{date_token}.parquet"
            ),
            trip_sequence_path=(
                network_dir / "trip_stop_sequence.parquet"
            ),
            route_catalog_path=network_dir / "route_catalog.csv",
            route_circularity_path=(
                network_dir / "route_circularity.csv"
            ),
            historical_gtfs_dirs=sorted(
                path
                for path in (settings.raw_dir / "gtfs_history").glob("*")
                if path.is_dir()
            ),
        )
    except (
        CircularLoadPilotError,
        LoadProfileError,
        OSError,
        ValueError,
    ) as exc:
        console.print(
            f"[red]No se pudo evaluar el piloto circular:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(title="Piloto de perfiles de carga circulares")
    summary.add_column("Rango", justify="right")
    summary.add_column("Recorrido")
    summary.add_column("Sentido")
    summary.add_column("Calidad técnica")
    summary.add_column("Revisión operacional")
    summary.add_column("OD recuperados/día", justify="right")
    summary.add_column("Período punta")
    summary.add_column("Carga estimada", justify="right")
    for row in result.pilot_routes:
        peak_load = row["peak_estimated_load_factor_pct"]
        summary.add_row(
            str(row["pilot_rank"]),
            str(row["route_id"]),
            str(row["direction_id"]),
            str(row["model_quality_status"]),
            str(row["operational_review_status"]),
            _format_optional_number_es(
                row["recovered_od_trips_per_day"],
                1,
            ),
            str(row["peak_period_code"] or "N/D"),
            (
                "N/D"
                if peak_load is None
                else f"{_format_number_es(peak_load, 2)}%"
            ),
        )
    console.print(summary)
    console.print(
        f"Calidad técnica aprobada: "
        f"{result.technically_validated_profiles}/"
        f"{result.selected_route_directions}."
    )
    console.print(
        "Brechas de horario: "
        f"{result.schedule_gap_review_profiles}; revisión de capacidad: "
        f"{result.capacity_review_profiles}; monitoreo: "
        f"{result.capacity_monitor_profiles}; dentro del umbral: "
        f"{result.within_planning_threshold_profiles}."
    )
    console.print(
        f"GTFS temporal: {snapshot.feed_version} "
        f"({snapshot.feed_start_date} a {snapshot.feed_end_date})"
    )
    console.print(
        "[yellow]Las cargas son estimaciones de planificación. El piloto "
        "requiere revisión humana y no autoriza un despliegue automático "
        "en toda la red.[/yellow]"
    )
    console.print(f"Parquet: {result.output_path}")
    console.print(f"CSV: {result.csv_path}")
    console.print(f"Reporte: {result.report_path}")


@app.command("simulate-route-capacity")
def simulate_route_capacity_command(
    route: str = typer.Option(
        ...,
        "--route",
        help="Código comercial del recorrido, por ejemplo C02.",
    ),
    direction: int = typer.Option(
        ...,
        "--direction",
        min=0,
        max=1,
        help="Sentido GTFS 0 o 1.",
    ),
    model: str = typer.Option(
        "circular",
        "--model",
        help="LINEAR o CIRCULAR.",
    ),
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM del perfil de carga.",
    ),
    target_load: float = typer.Option(
        85.0,
        "--target-load",
        min=1.0,
        max=100.0,
        help="Carga estimada objetivo, en porcentaje.",
    ),
    demand_changes: str = typer.Option(
        "-10,0,10",
        "--demand-changes",
        help="Cambios porcentuales separados por coma.",
    ),
    max_added_departures: int = typer.Option(
        4,
        "--max-added-departures",
        min=0,
        max=50,
        help="Máximo de salidas adicionales simuladas por período.",
    ),
) -> None:
    settings = _settings()
    selected_model = model.strip().upper()
    if selected_model not in {"LINEAR", "CIRCULAR"}:
        raise typer.BadParameter("--model debe ser LINEAR o CIRCULAR.")
    selected_day_type = day_type.strip().upper()
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise typer.BadParameter(
            "--day-type debe ser LABORAL, SABADO o DOMINGO."
        )
    try:
        selected_demand_changes = tuple(
            float(value.strip())
            for value in demand_changes.split(",")
            if value.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--demand-changes debe contener números separados por coma."
        ) from None
    if not selected_demand_changes:
        raise typer.BadParameter(
            "--demand-changes debe incluir al menos un valor."
        )

    profile_path = ProfileScope(
        period=period.strip(),
        route_id=route,
        day_type=selected_day_type,
        direction_id=direction,
        profile_model=selected_model,
    ).path(settings.processed_dir, ".parquet")
    try:
        result = simulate_capacity_scenarios(
            profile_path=profile_path,
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
            target_load_factor_pct=target_load,
            demand_changes_pct=selected_demand_changes,
            maximum_added_departures=max_added_departures,
        )
    except (CapacityScenarioError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo simular la capacidad:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            f"Escenarios de capacidad {result.route_id} — sentido "
            f"{result.direction_id}"
        )
    )
    summary.add_column("Período")
    summary.add_column("Horario")
    summary.add_column("Demanda")
    summary.add_column("Carga base", justify="right")
    summary.add_column("Salidas media", justify="right")
    summary.add_column("Salidas IC95", justify="right")
    summary.add_column("Límite superior proyectado", justify="right")
    for row in result.period_recommendations:
        summary.add_row(
            str(row["period_code"]),
            str(row["time_range"]),
            f"{_format_number_es(row['demand_change_pct'], 1)}%",
            (
                _format_number_es(
                    row["baseline_peak_load_factor_pct"],
                    2,
                )
                + "%"
            ),
            str(row["required_additional_departures"]),
            str(
                row[
                    "uncertainty_adjusted_required_additional_departures"
                ]
            ),
            (
                _format_number_es(
                    row["projected_peak_load_factor_ci95_upper_pct"],
                    2,
                )
                + "%"
            ),
        )
    console.print(summary)
    console.print(
        f"Punta base: {result.baseline_peak_period_code} "
        f"({result.baseline_peak_time_range}), tramo "
        f"{result.baseline_peak_from_stop_id} -> "
        f"{result.baseline_peak_to_stop_id}, carga "
        f"{_format_number_es(
            result.baseline_peak_load_factor_pct,
            2,
        )}%."
    )
    console.print(
        "Salidas adicionales mínimas: escenario central="
        f"{result.baseline_required_additional_departures}/"
        f"{result.uncertainty_adjusted_baseline_required_additional_departures}; "
        "escenario conservador="
        f"{result.conservative_required_additional_departures}/"
        f"{result.uncertainty_adjusted_conservative_required_additional_departures}."
    )
    if not result.scenario_grid_covers_uncertainty_requirements:
        console.print(
            "[red]La grilla no cubre todos los requerimientos IC95. "
            "Repite el comando con --max-added-departures mayor.[/red]"
        )
    console.print(
        "[yellow]Simulación propuesta: no considera disponibilidad de "
        "flota, costos, tráfico ni regularidad. No modifica la oferta "
        "programada y requiere revisión humana.[/yellow]"
    )
    console.print(f"Parquet: {result.output_path}")
    console.print(f"CSV: {result.csv_path}")
    console.print(f"Reporte: {result.report_path}")


@app.command("evaluate-capacity-feasibility")
def evaluate_capacity_feasibility_command(
    route: str = typer.Option(
        ...,
        "--route",
        help="Código comercial del recorrido, por ejemplo C02.",
    ),
    direction: int = typer.Option(
        ...,
        "--direction",
        min=0,
        max=1,
        help="Sentido GTFS 0 o 1.",
    ),
    model: str = typer.Option(
        "circular",
        "--model",
        help="CIRCULAR; los recorridos lineales aún no están habilitados.",
    ),
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM de los escenarios de capacidad.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de la oferta y del GTFS histórico.",
    ),
    demand_change: float = typer.Option(
        0.0,
        "--demand-change",
        help="Cambio de demanda ya simulado, por ejemplo 0 o 10.",
    ),
    recovery_minutes: float = typer.Option(
        10.0,
        "--recovery-minutes",
        min=0.0,
        max=180.0,
        help="Minutos de recuperación agregados al tiempo GTFS.",
    ),
    reserve_pct: float = typer.Option(
        15.0,
        "--reserve-pct",
        min=0.0,
        max=100.0,
        help="Margen porcentual de flota sobre el requerimiento estimado.",
    ),
    available_spare_buses: int | None = typer.Option(
        None,
        "--available-spare-buses",
        min=0,
        help="Flota de reserva declarada; omitir si aún no se conoce.",
    ),
    cost_per_bus_hour: float | None = typer.Option(
        None,
        "--cost-per-bus-hour",
        min=0.0,
        help="Costo unitario por hora-bus; requiere costo por kilómetro.",
    ),
    cost_per_vehicle_km: float | None = typer.Option(
        None,
        "--cost-per-vehicle-km",
        min=0.0,
        help="Costo unitario por vehículo-km; requiere costo por hora-bus.",
    ),
    currency: str = typer.Option(
        "CLP",
        "--currency",
        help="Moneda de los costos unitarios, por ejemplo CLP.",
    ),
) -> None:
    settings = _settings()
    try:
        selected_reference_date = date.fromisoformat(
            reference_date.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    selected_model = model.strip().upper()
    if selected_model != "CIRCULAR":
        raise typer.BadParameter(
            "--model debe ser CIRCULAR en esta primera versión."
        )
    selected_day_type = day_type.strip().upper()
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise typer.BadParameter(
            "--day-type debe ser LABORAL, SABADO o DOMINGO."
        )
    date_token = selected_reference_date.isoformat().replace("-", "_")
    snapshot, _, network_dir = _reference_gtfs(
        settings,
        selected_reference_date,
        require_network_tables=True,
    )
    capacity_path = CapacityScope(
        period=period.strip(),
        route_id=route,
        direction_id=direction,
        profile_model=selected_model,
        day_type=selected_day_type,
    ).path(settings.processed_dir, "capacity_scenarios", ".parquet")
    try:
        result = evaluate_operational_feasibility(
            capacity_scenarios_path=capacity_path,
            operational_supply_path=(
                settings.processed_dir
                / f"operational_supply_{date_token}.parquet"
            ),
            trip_sequence_path=network_dir / "trip_stop_sequence.parquet",
            route_circularity_path=network_dir / "route_circularity.csv",
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
            gtfs_reference=snapshot.feed_version,
            demand_change_pct=demand_change,
            recovery_minutes=recovery_minutes,
            reserve_pct=reserve_pct,
            available_spare_buses=available_spare_buses,
            cost_per_bus_hour=cost_per_bus_hour,
            cost_per_vehicle_km=cost_per_vehicle_km,
            currency=currency,
        )
    except (OperationalFeasibilityError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo evaluar la factibilidad:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            f"Factibilidad operacional {result.route_id} — sentido "
            f"{result.direction_id} — demanda "
            f"{_format_number_es(result.selected_demand_change_pct, 1)}%"
        )
    )
    summary.add_column("Período")
    summary.add_column("Salidas +", justify="right")
    summary.add_column("Intervalo base", justify="right")
    summary.add_column("Intervalo propuesto", justify="right")
    summary.add_column("Ciclo", justify="right")
    summary.add_column("Buses + reserva", justify="right")
    summary.add_column("Veh-km", justify="right")
    for row in result.period_assessments:
        summary.add_row(
            str(row["period_code"]),
            str(row["required_additional_departures"]),
            f"{_format_number_es(row['baseline_headway_minutes'], 2)} min",
            f"{_format_number_es(row['projected_headway_minutes'], 2)} min",
            f"{_format_number_es(row['cycle_time_minutes'], 2)} min",
            str(row["estimated_additional_buses_with_reserve"]),
            _format_number_es(row["added_vehicle_km"], 2),
        )
    console.print(summary)
    console.print(
        "Base de salidas: límite superior IC95; total por media="
        f"{result.total_mean_required_additional_departures}, "
        f"total ajustado={result.total_required_additional_departures}."
    )
    console.print(
        "Requerimiento máximo estimado: "
        f"{result.maximum_estimated_additional_buses} buses; "
        "horas-bus adicionales/día: "
        f"{_format_number_es(
            result.total_added_vehicle_hours_per_service_day,
            2,
        )}; vehículo-km adicionales/día: "
        f"{_format_number_es(
            result.total_added_vehicle_km_per_service_day,
            2,
        )}."
    )
    if result.estimated_incremental_cost_per_service_day is None:
        console.print(
            "[yellow]Costo no estimado: informa juntos "
            "--cost-per-bus-hour y --cost-per-vehicle-km.[/yellow]"
        )
    else:
        console.print(
            "Costo incremental paramétrico/día: "
            f"{_format_number_es(
                result.estimated_incremental_cost_per_service_day,
                2,
            )} {result.currency}."
        )
    if result.available_spare_buses is None:
        console.print(
            "[yellow]Flota no confirmada: informa "
            "--available-spare-buses con un dato operacional.[/yellow]"
        )
    console.print(f"Estado: {result.overall_status}")
    console.print(
        "[yellow]La flota es una aproximación de planificación. Deben "
        "validarse el horario, las terminales, el tráfico y la asignación "
        "real; no se modifica la oferta oficial.[/yellow]"
    )
    console.print(f"Parquet: {result.output_path}")
    console.print(f"CSV: {result.csv_path}")
    console.print(f"Reporte: {result.report_path}")


@app.command("build-network-kpis")
def build_network_kpis_command(
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM del Parquet de etapas.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de oferta y homologación operacional.",
    ),
) -> None:
    settings = _settings()
    try:
        selected_reference_date = date.fromisoformat(
            reference_date.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    period_token = period.strip().replace("-", "_")
    date_token = selected_reference_date.isoformat().replace("-", "_")
    snapshot, _, network_dir = _reference_gtfs(
        settings,
        selected_reference_date,
        require_network_tables=True,
    )
    try:
        result = build_network_kpis(
            stage_path=(
                settings.processed_dir
                / f"stage_boardings_{period_token}.parquet"
            ),
            crosswalk_path=(
                settings.processed_dir
                / f"stage_service_crosswalk_{date_token}.parquet"
            ),
            supply_path=(
                settings.processed_dir
                / f"operational_supply_{date_token}.parquet"
            ),
            route_catalog_path=network_dir / "route_catalog.csv",
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
            day_type=day_type,
        )
    except (NetworkKpiError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudieron construir los KPIs de red:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            f"KPIs de red — {result.day_type} — {result.period} — "
            f"oferta {result.reference_date}"
        )
    )
    summary.add_column("Métrica")
    summary.add_column("Valor", justify="right")
    summary.add_row("Filas recorrido-sentido-período", f"{result.output_rows:,}")
    summary.add_row("Recorridos", f"{result.unique_routes:,}")
    summary.add_row(
        "Recorrido-sentido",
        f"{result.unique_route_directions:,}",
    )
    summary.add_row(
        "Cobertura de demanda homologada",
        f"{_format_number_es(result.demand_mapping_coverage_pct, 2)}%",
    )
    summary.add_row(
        "Filas comparables",
        f"{result.comparable_rows:,}",
    )
    summary.add_row(
        "Comparables con homologación directa",
        f"{result.high_confidence_comparable_rows:,}",
    )
    summary.add_row(
        "Demanda homologada directamente",
        (
            _format_number_es(
                result.high_confidence_share_of_mapped_demand_pct,
                2,
            )
            + "%"
        ),
    )
    summary.add_row(
        "Demanda sin salidas programadas",
        (
            f"{result.demand_without_supply_rows:,} filas / "
            f"{_format_number_es(
                result.demand_without_supply_average_boardings
            )} subidas promedio"
        ),
    )
    summary.add_row(
        "Demanda sin salidas, homologación directa",
        (
            f"{result.high_confidence_demand_without_supply_rows:,} "
            "filas / "
            + _format_number_es(
                result.high_confidence_demand_without_supply_average_boardings
            )
            + " subidas promedio"
        ),
    )
    summary.add_row(
        "Oferta sin abordajes observados",
        f"{result.supply_without_observed_demand_rows:,} filas",
    )
    summary.add_row(
        "Cobertura sentidos GTFS vigentes",
        (
            _format_number_es(
                result.active_current_gtfs_direction_coverage_pct,
                2,
            )
            + "%"
        ),
    )
    summary.add_row(
        "IC95 t de demanda elegibles",
        (
            f"{result.sampling_uncertainty_eligible_rows:,} / "
            f"{result.output_rows:,} filas"
        ),
    )
    summary.add_row(
        "IC95 con ancho relativo > 50%",
        f"{result.sampling_uncertainty_wide_interval_rows:,} filas",
    )
    summary.add_row(
        "Ancho relativo mediano IC95",
        (
            "N/D"
            if result.sampling_uncertainty_median_relative_ci95_width_pct
            is None
            else (
                _format_number_es(
                    result.sampling_uncertainty_median_relative_ci95_width_pct,
                    2,
                )
                + "%"
            )
        ),
    )
    console.print(summary)
    console.print(
        f"GTFS temporal: {snapshot.feed_version} "
        f"({snapshot.feed_start_date} a {snapshot.feed_end_date})"
    )
    console.print(
        "Fechas de demanda: " + ", ".join(result.service_dates)
    )
    console.print(f"Parquet: {result.output_path}")
    console.print(f"Reporte: {result.report_path}")
    if not result.empirical_calibration_available:
        console.print(
            "[yellow]Calibración pendiente: los IC95 cuantifican "
            "variabilidad entre días, pero aún no validan cobertura "
            "fuera de muestra.[/yellow]"
        )
    console.print(
        "Siguiente consulta: python -m redopt.cli network-ranking "
        "--metric intensity --order high --top 20"
    )


@app.command("audit-network-exceptions")
def audit_network_exceptions_command(
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM del dataset de KPIs.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de los KPIs de red.",
    ),
    top: int = typer.Option(
        20,
        "--top",
        min=1,
        max=200,
        help="Cantidad máxima de excepciones por tipo en el reporte.",
    ),
) -> None:
    settings = _settings()
    try:
        selected_reference_date = date.fromisoformat(
            reference_date.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    selected_period = period.strip()
    try:
        date.fromisoformat(f"{selected_period}-01")
    except ValueError:
        raise typer.BadParameter(
            "--period debe usar el formato AAAA-MM."
        ) from None
    selected_day_type = (
        day_type.strip()
        .upper()
        .replace("Á", "A")
        .replace("É", "E")
        .replace("Í", "I")
        .replace("Ó", "O")
        .replace("Ú", "U")
    )
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise typer.BadParameter(
            "--day-type debe ser LABORAL, SABADO o DOMINGO."
        )
    day_token = selected_day_type.lower()
    period_token = selected_period.replace("-", "_")
    date_token = selected_reference_date.isoformat().replace("-", "_")
    kpi_path = (
        settings.processed_dir
        / f"network_kpis_{period_token}_{date_token}_{day_token}.parquet"
    )
    try:
        result = audit_network_exceptions(
            kpi_path=kpi_path,
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
            top_n=top,
        )
    except (NetworkExceptionAuditError, OSError, ValueError) as exc:
        console.print(
            "[red]No se pudieron auditar las excepciones de red:[/red] "
            f"{exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            f"Auditoría de excepciones — {result.day_type} — "
            f"{result.period} — oferta {result.reference_date}"
        )
    )
    summary.add_column("Métrica")
    summary.add_column("Valor", justify="right")
    summary.add_row(
        "Filas excepcionales",
        f"{result.exception_rows:,}",
    )
    summary.add_row(
        "Casos recorrido-sentido",
        f"{result.exception_case_rows:,}",
    )
    summary.add_row(
        "Demanda sin salidas",
        (
            f"{result.demand_without_supply_rows:,} filas / "
            f"{_format_number_es(
                result.demand_without_supply_average_boardings
            )} subidas promedio / "
            f"{_format_number_es(
                result.demand_without_supply_share_of_network_pct,
                3,
            )}% de la red"
        ),
    )
    summary.add_row(
        "Demanda sin salidas con confianza alta",
        (
            f"{result.high_confidence_demand_without_supply_rows:,} "
            "filas / "
            f"{_format_number_es(
                result.high_confidence_demand_without_supply_average_boardings
            )} subidas promedio"
        ),
    )
    summary.add_row(
        "Oferta sin demanda observada",
        (
            f"{result.supply_without_demand_rows:,} filas / "
            f"{_format_number_es(
                result.supply_without_demand_scheduled_departures
            )} salidas / "
            f"{_format_number_es(
                result.supply_without_demand_share_of_network_pct,
                3,
            )}% de la red"
        ),
    )
    summary.add_row(
        "Prioridad por fila",
        (
            f"alta {result.priority_counts['HIGH']:,} / "
            f"media {result.priority_counts['MEDIUM']:,} / "
            f"baja {result.priority_counts['LOW']:,}"
        ),
    )
    summary.add_row(
        "Prioridad por caso",
        (
            f"alta {result.case_priority_counts['HIGH']:,} / "
            f"media {result.case_priority_counts['MEDIUM']:,} / "
            f"baja {result.case_priority_counts['LOW']:,}"
        ),
    )
    console.print(summary)

    causes = Table(title="Clasificación diagnóstica")
    causes.add_column("Excepción")
    causes.add_column("Código")
    causes.add_column("Evidencia")
    causes.add_column("Filas", justify="right")
    causes.add_column("Subidas", justify="right")
    causes.add_column("Salidas", justify="right")
    for row in result.cause_summary:
        exception_label = (
            "Demanda sin salidas"
            if row["exception_type"]
            == "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
            else "Oferta sin demanda"
        )
        causes.add_row(
            exception_label,
            str(row["probable_cause_code"]),
            str(row["evidence_level"]),
            f"{int(row['rows']):,}",
            _format_number_es(row["average_boardings"]),
            _format_number_es(row["scheduled_departures"]),
        )
    console.print(causes)

    workstreams = Table(title="Colas de trabajo")
    workstreams.add_column("Frente")
    workstreams.add_column("Casos", justify="right")
    workstreams.add_column("Alta", justify="right")
    workstreams.add_column("Subidas", justify="right")
    workstreams.add_column("Salidas", justify="right")
    for row in result.workstream_summary:
        workstreams.add_row(
            str(row["review_workstream"]),
            f"{int(row['cases']):,}",
            f"{int(row['high_priority_cases']):,}",
            _format_number_es(row["average_boardings"]),
            _format_number_es(row["scheduled_departures"]),
        )
    console.print(workstreams)

    cases = Table(title="Casos prioritarios")
    cases.add_column("Prioridad")
    cases.add_column("Frente")
    cases.add_column("Recorrido")
    cases.add_column("Sentido", justify="right")
    cases.add_column("Períodos", justify="right")
    cases.add_column("Causa")
    cases.add_column("Impacto", justify="right")
    cases.add_column("x umbral HIGH", justify="right")
    for row in result.top_cases:
        demand_case = (
            row["exception_type"]
            == "DEMAND_WITHOUT_SCHEDULED_DEPARTURES"
        )
        impact = (
            row["average_boardings"]
            if demand_case
            else row["scheduled_departures"]
        )
        unit = "sub." if demand_case else "sal."
        cases.add_row(
            str(row["audit_priority"]),
            str(row["review_workstream"]),
            str(row["route_id"]),
            str(row["direction_id"]),
            str(row["exception_period_count"]),
            str(row["probable_cause_code"]),
            f"{_format_number_es(impact)} {unit}",
            _format_number_es(
                row["priority_threshold_multiple"],
                2,
            ),
        )
    console.print(cases)

    console.print(
        "[yellow]Las causas son señales diagnósticas, no demuestran por sí "
        "solas déficit o exceso de buses. Confirma vigencias, variantes y "
        "homologación antes de recomendar cambios operacionales.[/yellow]"
    )
    console.print(f"Parquet: {result.output_path}")
    console.print(f"CSV para revisión: {result.csv_path}")
    console.print(f"Casos Parquet: {result.case_output_path}")
    console.print(f"Casos CSV: {result.case_csv_path}")
    console.print(f"Reporte: {result.report_path}")


@app.command("prepare-exception-reviews")
def prepare_exception_reviews_command(
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM de los casos de excepción.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de los casos de excepción.",
    ),
) -> None:
    settings = _settings()
    selected_period = period.strip()
    try:
        date.fromisoformat(f"{selected_period}-01")
    except ValueError:
        raise typer.BadParameter(
            "--period debe usar el formato AAAA-MM."
        ) from None
    try:
        selected_reference_date = date.fromisoformat(reference_date.strip())
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    selected_day_type = (
        day_type.strip()
        .upper()
        .replace("Á", "A")
        .replace("É", "E")
        .replace("Í", "I")
        .replace("Ó", "O")
        .replace("Ú", "U")
    )
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise typer.BadParameter(
            "--day-type debe ser LABORAL, SABADO o DOMINGO."
        )

    period_token = selected_period.replace("-", "_")
    date_token = selected_reference_date.isoformat().replace("-", "_")
    day_token = selected_day_type.lower()
    case_path = settings.processed_dir / (
        f"network_exception_cases_{period_token}_{date_token}_{day_token}.parquet"
    )
    review_path = settings.project_root / "config" / (
        "network_exception_reviews.csv"
    )
    try:
        result = prepare_exception_reviews(
            case_path=case_path,
            review_path=review_path,
            reports_dir=settings.reports_dir,
        )
    except (ExceptionReviewError, OSError, ValueError) as exc:
        console.print(
            "[red]No se pudo preparar la revisión de excepciones:[/red] "
            f"{exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            f"Revisión humana de excepciones — {result.day_type} — "
            f"{result.period} — {result.reference_date}"
        )
    )
    summary.add_column("Métrica")
    summary.add_column("Valor", justify="right")
    summary.add_row("Casos HIGH activos", f"{result.active_case_rows:,}")
    summary.add_row("Pendientes", f"{result.pending_rows:,}")
    summary.add_row(
        "Requieren evidencia",
        f"{result.needs_evidence_rows:,}",
    )
    summary.add_row("Sólo nocturnos", f"{result.night_only_rows:,}")
    summary.add_row("Diurnos o mixtos", f"{result.day_or_mixed_rows:,}")
    summary.add_row("Revisiones inválidas", f"{result.invalid_review_rows:,}")
    summary.add_row("Estado", result.status)
    console.print(summary)

    owners = Table(title="Responsables de evidencia")
    owners.add_column("Responsable")
    owners.add_column("Casos", justify="right")
    owners.add_column("Nocturnos", justify="right")
    owners.add_column("Subidas", justify="right")
    owners.add_column("Salidas", justify="right")
    for row in result.owner_summary:
        owners.add_row(
            str(row["review_owner"]),
            f"{int(row['cases']):,}",
            f"{int(row['night_only']):,}",
            _format_number_es(row["average_boardings"]),
            _format_number_es(row["scheduled_departures"]),
        )
    console.print(owners)
    console.print(
        "[yellow]La cola organiza investigación y evidencia; no autoriza "
        "cambios de oferta ni reasignaciones automáticas.[/yellow]"
    )
    console.print(f"Registro versionado: {result.review_path}")
    console.print(f"Reporte: {result.report_path}")


@app.command("audit-route-variants")
def audit_route_variants_command(
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM de demanda y excepciones.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de oferta y homologación.",
    ),
    top: int = typer.Option(
        20,
        "--top",
        min=1,
        max=200,
        help="Cantidad máxima de candidatos en el resumen.",
    ),
) -> None:
    settings = _settings()
    selected_period = period.strip()
    try:
        date.fromisoformat(f"{selected_period}-01")
    except ValueError:
        raise typer.BadParameter(
            "--period debe usar el formato AAAA-MM."
        ) from None
    try:
        selected_reference_date = date.fromisoformat(
            reference_date.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    selected_day_type = (
        day_type.strip()
        .upper()
        .replace("Á", "A")
        .replace("É", "E")
        .replace("Í", "I")
        .replace("Ó", "O")
        .replace("Ú", "U")
    )
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise typer.BadParameter(
            "--day-type debe ser LABORAL, SABADO o DOMINGO."
        )
    period_token = selected_period.replace("-", "_")
    date_token = selected_reference_date.isoformat().replace("-", "_")
    day_token = selected_day_type.lower()
    snapshot, _, network_dir = _reference_gtfs(
        settings,
        selected_reference_date,
        require_network_tables=True,
    )
    try:
        result = audit_route_variants(
            trip_sequence_path=network_dir
            / "trip_stop_sequence.parquet",
            route_catalog_path=network_dir / "route_catalog.csv",
            supply_path=(
                settings.processed_dir
                / f"operational_supply_{date_token}.parquet"
            ),
            crosswalk_path=(
                settings.processed_dir
                / f"stage_service_crosswalk_{date_token}.parquet"
            ),
            exception_path=(
                settings.processed_dir
                / (
                    f"network_exceptions_{period_token}_{date_token}_"
                    f"{day_token}.parquet"
                )
            ),
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
            day_type=selected_day_type,
            top_n=top,
        )
    except (RouteVariantAuditError, OSError, ValueError) as exc:
        console.print(
            "[red]No se pudieron auditar las variantes:[/red] "
            f"{exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            f"Candidatos de variantes — {result.day_type} — "
            f"{result.period} — oferta {result.reference_date}"
        )
    )
    summary.add_column("Métrica")
    summary.add_column("Valor", justify="right")
    summary.add_row(
        "Familias con candidatos",
        f"{result.candidate_families:,}",
    )
    summary.add_row(
        "Recorrido-par-sentido",
        f"{result.candidate_rows:,}",
    )
    summary.add_row(
        "Nivel de relación",
        (
            f"alto {result.high_relation_rows:,} / "
            f"medio {result.medium_relation_rows:,} / "
            f"bajo {result.low_relation_rows:,}"
        ),
    )
    summary.add_row(
        "Relaciones con excepciones complementarias",
        f"{result.complementary_candidate_rows:,}",
    )
    summary.add_row(
        "Demanda vinculada para revisión",
        (
            _format_number_es(
                result.complementary_average_boardings
            )
            + " subidas promedio"
        ),
    )
    summary.add_row(
        "Oferta vinculada para revisión",
        (
            _format_number_es(
                result.complementary_scheduled_departures
            )
            + " salidas"
        ),
    )
    console.print(summary)
    console.print(
        f"GTFS temporal: {snapshot.feed_version} "
        f"({snapshot.feed_start_date} a {snapshot.feed_end_date})"
    )

    candidates = Table(title="Principales relaciones candidatas")
    candidates.add_column("Nivel")
    candidates.add_column("Familia")
    candidates.add_column("Par")
    candidates.add_column("Sentido", justify="right")
    candidates.add_column("Contención", justify="right")
    candidates.add_column("Jaccard", justify="right")
    candidates.add_column("Excepción complementaria")
    candidates.add_column("Score", justify="right")
    for row in result.top_candidates:
        demand_route = row["demand_exception_route"]
        supply_route = row["supply_exception_route"]
        complementary = (
            f"{demand_route} -> {supply_route}"
            if demand_route and supply_route
            else "-"
        )
        candidates.add_row(
            str(row["relation_level"]),
            str(row["route_family"]),
            f"{row['route_a']} <-> {row['route_b']}",
            str(row["direction_id"]),
            (
                _format_number_es(
                    row["ordered_stop_containment_pct"],
                    2,
                )
                + "%"
            ),
            (
                _format_number_es(
                    row["stop_jaccard_pct"],
                    2,
                )
                + "%"
            ),
            complementary,
            _format_number_es(row["relation_score"], 2),
        )
    console.print(candidates)
    console.print(
        "[yellow]El score prioriza revisión humana. No autoriza fusionar "
        "recorridos ni transferir demanda: destinos diferentes pueden "
        "representar servicios cortos o variantes reales.[/yellow]"
    )
    console.print(f"Parquet: {result.output_path}")
    console.print(f"CSV para revisión: {result.csv_path}")
    console.print(f"Reporte: {result.report_path}")


@app.command("prepare-variant-decisions")
def prepare_variant_decisions_command(
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM de los candidatos.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de los candidatos.",
    ),
) -> None:
    settings = _settings()
    selected_period = period.strip()
    try:
        date.fromisoformat(f"{selected_period}-01")
    except ValueError:
        raise typer.BadParameter(
            "--period debe usar el formato AAAA-MM."
        ) from None
    try:
        selected_reference_date = date.fromisoformat(
            reference_date.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    selected_day_type = (
        day_type.strip()
        .upper()
        .replace("Á", "A")
        .replace("É", "E")
        .replace("Í", "I")
        .replace("Ó", "O")
        .replace("Ú", "U")
    )
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise typer.BadParameter(
            "--day-type debe ser LABORAL, SABADO o DOMINGO."
        )
    period_token = selected_period.replace("-", "_")
    date_token = selected_reference_date.isoformat().replace("-", "_")
    day_token = selected_day_type.lower()
    candidate_path = (
        settings.processed_dir
        / (
            f"route_variant_candidates_{period_token}_{date_token}_"
            f"{day_token}.parquet"
        )
    )
    decision_path = (
        settings.project_root
        / "config"
        / "route_variant_decisions.csv"
    )
    try:
        result = prepare_variant_decisions(
            candidate_path=candidate_path,
            decision_path=decision_path,
            reports_dir=settings.reports_dir,
        )
    except (VariantDecisionError, OSError, ValueError) as exc:
        console.print(
            "[red]No se pudo preparar el registro de decisiones:[/red] "
            f"{exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            f"Decisiones humanas de variantes — {result.day_type} — "
            f"{result.period}"
        )
    )
    summary.add_column("Métrica")
    summary.add_column("Valor", justify="right")
    summary.add_row(
        "Candidatos activos",
        f"{result.active_candidate_rows:,}",
    )
    summary.add_row("Pendientes", f"{result.pending_rows:,}")
    summary.add_row("Aprobados", f"{result.approved_rows:,}")
    summary.add_row("Rechazados", f"{result.rejected_rows:,}")
    summary.add_row(
        "Requieren evidencia",
        f"{result.needs_evidence_rows:,}",
    )
    summary.add_row(
        "Evidencia modificada",
        f"{result.evidence_changed_rows:,}",
    )
    summary.add_row(
        "Decisiones inválidas",
        f"{result.invalid_decision_rows:,}",
    )
    summary.add_row("Estado", result.overall_status)
    console.print(summary)

    if result.validation_errors:
        errors = Table(title="Errores del registro")
        errors.add_column("Decision ID")
        errors.add_column("Campo")
        errors.add_column("Problema")
        for error in result.validation_errors[:50]:
            errors.add_row(
                error["decision_id"],
                error["field"],
                error["message"],
            )
        console.print(errors)
    console.print(f"Registro versionado: {result.decision_path}")
    console.print(f"Reporte: {result.report_path}")
    console.print(
        "[yellow]PENDING es el estado inicial esperado. No cambies una "
        "fila a APPROVED sin revisor, fecha, evidencia, fundamento, "
        "vigencia y alcance. Este registro nunca aplica remapeos "
        "automáticamente.[/yellow]"
    )
    if result.overall_status == "FAIL":
        raise typer.Exit(code=2)


@app.command("audit-variant-evidence")
def audit_variant_evidence_command(
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM de las decisiones y KPIs.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de la oferta y homologación.",
    ),
) -> None:
    settings = _settings()
    selected_period = period.strip()
    try:
        date.fromisoformat(f"{selected_period}-01")
    except ValueError:
        raise typer.BadParameter(
            "--period debe usar el formato AAAA-MM."
        ) from None
    try:
        selected_reference_date = date.fromisoformat(
            reference_date.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    selected_day_type = (
        day_type.strip()
        .upper()
        .replace("Á", "A")
        .replace("É", "E")
        .replace("Í", "I")
        .replace("Ó", "O")
        .replace("Ú", "U")
    )
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise typer.BadParameter(
            "--day-type debe ser LABORAL, SABADO o DOMINGO."
        )
    period_token = selected_period.replace("-", "_")
    date_token = selected_reference_date.isoformat().replace("-", "_")
    day_token = selected_day_type.lower()
    snapshot, gtfs_dir, _ = _reference_gtfs(
        settings,
        selected_reference_date,
    )
    try:
        result = audit_variant_evidence(
            decision_path=(
                settings.project_root
                / "config"
                / "route_variant_decisions.csv"
            ),
            crosswalk_path=(
                settings.processed_dir
                / f"stage_service_crosswalk_{date_token}.parquet"
            ),
            supply_path=(
                settings.processed_dir
                / f"operational_supply_{date_token}.parquet"
            ),
            network_kpi_path=(
                settings.processed_dir
                / (
                    f"network_kpis_{period_token}_{date_token}_"
                    f"{day_token}.parquet"
                )
            ),
            gtfs_feed_info_path=gtfs_dir / "feed_info.txt",
            source_registry_path=(
                settings.project_root
                / "config"
                / "variant_evidence_sources.csv"
            ),
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
        )
    except (VariantEvidenceError, OSError, ValueError) as exc:
        console.print(
            "[red]No se pudo auditar la evidencia de variantes:[/red] "
            f"{exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            f"Evidencia de variantes — {result.day_type} — "
            f"{result.period}"
        )
    )
    summary.add_column("Métrica")
    summary.add_column("Valor", justify="right")
    summary.add_row("Decisiones auditadas", f"{result.decision_rows:,}")
    summary.add_row(
        "Listas para revisión humana",
        f"{result.ready_for_human_review_rows:,}",
    )
    summary.add_row(
        "Requieren evidencia",
        f"{result.needs_evidence_rows:,}",
    )
    summary.add_row(
        "Servicios técnicos distintos",
        f"{result.distinct_technical_service_rows:,}",
    )
    summary.add_row(
        "Código de demanda apoya destino",
        f"{result.target_code_supported_rows:,}",
    )
    summary.add_row(
        "Snapshot operacional alineado",
        str(result.operations_snapshot_covers_reference_date),
    )
    summary.add_row(
        "GTFS alineado",
        str(result.gtfs_feed_covers_reference_date),
    )
    summary.add_row(
        "Brecha temporal GTFS",
        f"{result.gtfs_temporal_gap_days:,} días",
    )
    summary.add_row("Estado", result.overall_status)
    console.print(summary)
    console.print(
        f"GTFS temporal: {snapshot.feed_version} "
        f"({snapshot.feed_start_date} a {snapshot.feed_end_date})"
    )
    console.print(f"Parquet: {result.output_path}")
    console.print(f"CSV: {result.csv_path}")
    console.print(f"Reporte: {result.report_path}")
    if result.needs_evidence_rows:
        console.print(
            "[yellow]La auditoría recomienda mantener PENDING o "
            "registrar NEEDS_EVIDENCE. No existe soporte suficiente "
            "para aprobar overrides.[/yellow]"
        )
    console.print(
        "[yellow]El expediente sólo recomienda una acción humana; no "
        "modifica el registro de decisiones.[/yellow]"
    )


@app.command("prepare-evidence-requests")
def prepare_evidence_requests_command(
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM del expediente de evidencia.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de la evidencia auditada.",
    ),
    top: int = typer.Option(
        20,
        "--top",
        min=1,
        max=200,
        help="Cantidad máxima de solicitudes mostradas.",
    ),
) -> None:
    settings = _settings()
    selected_period = period.strip()
    try:
        date.fromisoformat(f"{selected_period}-01")
    except ValueError:
        raise typer.BadParameter(
            "--period debe usar el formato AAAA-MM."
        ) from None
    try:
        selected_reference_date = date.fromisoformat(
            reference_date.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    selected_day_type = (
        day_type.strip()
        .upper()
        .replace("Á", "A")
        .replace("É", "E")
        .replace("Í", "I")
        .replace("Ó", "O")
        .replace("Ú", "U")
    )
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise typer.BadParameter(
            "--day-type debe ser LABORAL, SABADO o DOMINGO."
        )
    period_token = selected_period.replace("-", "_")
    date_token = selected_reference_date.isoformat().replace("-", "_")
    day_token = selected_day_type.lower()
    evidence_path = settings.processed_dir / (
        f"route_variant_evidence_{period_token}_{date_token}_"
        f"{day_token}.parquet"
    )
    try:
        result = prepare_evidence_requests(
            evidence_path=evidence_path,
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
        )
    except (EvidenceRequestError, OSError, ValueError) as exc:
        console.print(
            "[red]No se pudo preparar la cola de evidencia:[/red] "
            f"{exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            f"Solicitudes de evidencia — {result.day_type} — "
            f"{result.period}"
        )
    )
    summary.add_column("Métrica")
    summary.add_column("Valor", justify="right")
    summary.add_row(
        "Decisiones que requieren evidencia",
        f"{result.needs_evidence_rows:,}",
    )
    summary.add_row("Solicitudes abiertas", f"{result.open_request_rows:,}")
    summary.add_row(
        "Prioridad HIGH",
        f"{result.high_priority_requests:,}",
    )
    summary.add_row(
        "Prioridad MEDIUM",
        f"{result.medium_priority_requests:,}",
    )
    summary.add_row(
        "Abordajes promedio involucrados",
        _format_number_es(
            result.unique_impacted_average_boardings,
            4,
        ),
    )
    summary.add_row(
        "Salidas programadas involucradas",
        _format_number_es(
            result.unique_impacted_scheduled_departures,
            4,
        ),
    )
    summary.add_row("Estado", result.status)
    console.print(summary)

    requests = pd.read_parquet(result.output_path).head(top)
    if not requests.empty:
        queue = Table(title=f"Cola priorizada — top {len(requests)}")
        queue.add_column("Solicitud")
        queue.add_column("Prioridad")
        queue.add_column("Responsable")
        queue.add_column("Fuente -> destino")
        queue.add_column("Sentido", justify="right")
        queue.add_column("Tipo")
        queue.add_column("Períodos")
        for row in requests.itertuples(index=False):
            queue.add_row(
                str(row.request_id),
                str(row.request_priority),
                str(row.evidence_owner),
                f"{row.source_route_id} -> {row.target_route_id}",
                str(row.direction_id),
                str(row.request_type),
                str(row.complementary_periods),
            )
        console.print(queue)
    console.print(f"Parquet: {result.output_path}")
    console.print(f"CSV: {result.csv_path}")
    console.print(f"Reporte: {result.report_path}")
    console.print(
        "[yellow]La cola especifica qué evidencia solicitar. No cambia "
        "decisiones, no remapea demanda y no habilita acciones "
        "automáticas.[/yellow]"
    )


@app.command("propose-variant-overrides")
def propose_variant_overrides_command(
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM de los KPIs y decisiones.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de la homologación y los KPIs.",
    ),
) -> None:
    settings = _settings()
    selected_period = period.strip()
    try:
        date.fromisoformat(f"{selected_period}-01")
    except ValueError:
        raise typer.BadParameter(
            "--period debe usar el formato AAAA-MM."
        ) from None
    try:
        selected_reference_date = date.fromisoformat(
            reference_date.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    selected_day_type = (
        day_type.strip()
        .upper()
        .replace("Á", "A")
        .replace("É", "E")
        .replace("Í", "I")
        .replace("Ó", "O")
        .replace("Ú", "U")
    )
    if selected_day_type not in {"LABORAL", "SABADO", "DOMINGO"}:
        raise typer.BadParameter(
            "--day-type debe ser LABORAL, SABADO o DOMINGO."
        )
    period_token = selected_period.replace("-", "_")
    date_token = selected_reference_date.isoformat().replace("-", "_")
    day_token = selected_day_type.lower()
    try:
        result = propose_variant_overrides(
            decision_path=(
                settings.project_root
                / "config"
                / "route_variant_decisions.csv"
            ),
            crosswalk_path=(
                settings.processed_dir
                / f"stage_service_crosswalk_{date_token}.parquet"
            ),
            network_kpi_path=(
                settings.processed_dir
                / (
                    f"network_kpis_{period_token}_{date_token}_"
                    f"{day_token}.parquet"
                )
            ),
            processed_dir=settings.processed_dir,
            reports_dir=settings.reports_dir,
        )
    except (VariantOverrideError, OSError, ValueError) as exc:
        console.print(
            "[red]No se pudo generar la propuesta de overrides:[/red] "
            f"{exc}"
        )
        raise typer.Exit(code=2) from None

    summary = Table(
        title=(
            f"Propuestas de override — {result.day_type} — "
            f"{result.period}"
        )
    )
    summary.add_column("Métrica")
    summary.add_column("Valor", justify="right")
    summary.add_row("Decisiones activas", f"{result.active_decisions:,}")
    summary.add_row("Pendientes", f"{result.pending_decisions:,}")
    summary.add_row(
        "Aprobadas para evaluar",
        f"{result.approved_override_decisions:,}",
    )
    summary.add_row(
        "Aprobaciones vigentes",
        f"{result.applicable_override_decisions:,}",
    )
    summary.add_row("Filas propuestas", f"{result.proposal_rows:,}")
    summary.add_row(
        "Abordajes promedio simulados",
        _format_number_es(
            result.projected_average_boardings_transferred,
            4,
        ),
    )
    summary.add_row(
        "Intensidad máxima proyectada",
        (
            "N/D"
            if result.maximum_projected_capacity_intensity_pct is None
            else (
                f"{_format_number_es(
                    result.maximum_projected_capacity_intensity_pct,
                    4,
                )}%"
            )
        ),
    )
    summary.add_row("Estado", result.status)
    console.print(summary)
    console.print(f"Parquet: {result.output_path}")
    console.print(f"CSV: {result.csv_path}")
    console.print(f"Reporte: {result.report_path}")
    if result.status == "BLOCKED_PENDING_GOVERNANCE":
        console.print(
            "[yellow]No se generaron propuestas porque las decisiones "
            "siguen pendientes. Éste es el bloqueo de seguridad "
            "esperado.[/yellow]"
        )
    console.print(
        "[yellow]El resultado es sólo una simulación para revisión. "
        "No modifica la homologación ni aplica cambios "
        "automáticamente.[/yellow]"
    )


@app.command("network-ranking")
def network_ranking(
    metric: str = typer.Option(
        "intensity",
        "--metric",
        help=(
            "intensity, boardings-per-departure, boardings-per-km "
            "o boardings."
        ),
    ),
    order: str = typer.Option(
        "high",
        "--order",
        help="high para mayores valores o low para menores.",
    ),
    top: int = typer.Option(
        20,
        "--top",
        min=1,
        max=200,
        help="Cantidad máxima de filas mostradas.",
    ),
    operating_period: str | None = typer.Option(
        None,
        "--operating-period",
        help="Código operacional, por ejemplo PMA, TPMA o PTA1.",
    ),
    direction: int | None = typer.Option(
        None,
        "--direction",
        min=0,
        max=1,
        help="Sentido GTFS 0 o 1.",
    ),
    min_boardings: float = typer.Option(
        100.0,
        "--min-boardings",
        min=0.0,
        help="Subidas promedio mínimas para entrar al ranking.",
    ),
    minimum_mapping_confidence: str = typer.Option(
        "high",
        "--minimum-mapping-confidence",
        help=(
            "high usa sólo parámetros directos; mixed agrega filas "
            "mixtas; any incluye también fallbacks."
        ),
    ),
    day_type: str = typer.Option(
        "LABORAL",
        "--day-type",
        help="LABORAL, SABADO o DOMINGO.",
    ),
    period: str = typer.Option(
        "2026-04",
        "--period",
        help="Período AAAA-MM del dataset.",
    ),
    reference_date: str = typer.Option(
        "2026-04-13",
        "--reference-date",
        help="Fecha AAAA-MM-DD de oferta y homologación.",
    ),
) -> None:
    settings = _settings()
    try:
        selected_reference_date = date.fromisoformat(
            reference_date.strip()
        )
    except ValueError:
        raise typer.BadParameter(
            "--reference-date debe usar el formato AAAA-MM-DD."
        ) from None
    day_token = (
        day_type.strip()
        .upper()
        .replace("Á", "A")
        .replace("É", "E")
        .replace("Í", "I")
        .replace("Ó", "O")
        .replace("Ú", "U")
        .lower()
    )
    period_token = period.strip().replace("-", "_")
    date_token = selected_reference_date.isoformat().replace("-", "_")
    kpi_path = (
        settings.processed_dir
        / f"network_kpis_{period_token}_{date_token}_{day_token}.parquet"
    )
    try:
        result = rank_network_kpis(
            kpi_path=kpi_path,
            reports_dir=settings.reports_dir,
            metric=metric,
            order=order,
            top_n=top,
            period_code=operating_period,
            direction_id=direction,
            min_average_boardings=min_boardings,
            minimum_mapping_confidence=minimum_mapping_confidence,
        )
    except (NetworkKpiError, OSError, ValueError) as exc:
        console.print(
            f"[red]No se pudo construir el ranking de red:[/red] {exc}"
        )
        raise typer.Exit(code=2) from None

    metric_labels = {
        "intensity": "Índice abordajes/capacidad",
        "boardings-per-departure": "Abordajes por salida",
        "boardings-per-km": "Abordajes por km-vehículo",
        "boardings": "Abordajes promedio",
    }
    ranking = Table(
        title=(
            f"Ranking de red — {metric_labels[result.metric]} — "
            f"{result.order.upper()} — {result.day_type}"
        )
    )
    ranking.add_column("#", justify="right")
    ranking.add_column("Recorrido")
    ranking.add_column("Sentido", justify="right")
    ranking.add_column("Destino")
    ranking.add_column("Período")
    ranking.add_column("Horario")
    ranking.add_column("Subidas", justify="right")
    ranking.add_column("Salidas", justify="right")
    ranking.add_column("A/C", justify="right")
    ranking.add_column("Subidas/salida", justify="right")
    for row in result.rows:
        ranking.add_row(
            str(row["rank"]),
            str(row["route_id"]),
            str(row["direction_id"]),
            str(row["destination"]),
            str(row["period_code"]),
            str(row["time_range"]),
            _format_number_es(row["average_boardings"]),
            _format_number_es(row["scheduled_departures"]),
            (
                _format_number_es(
                    row["boarding_capacity_intensity_pct"],
                    2,
                )
                + "%"
            ),
            _format_number_es(
                row["boardings_per_departure"],
                2,
            ),
        )
    console.print(ranking)
    console.print(
        f"Filas elegibles: {result.eligible_rows:,} | "
        f"mínimo de subidas: {_format_number_es(
            result.min_average_boardings
        )} | confianza mínima: "
        f"{result.minimum_mapping_confidence.upper()}"
    )
    console.print(
        "[yellow]Este ranking es diagnóstico, no una recomendación "
        "automática de modificar frecuencias. Deben revisarse regularidad, "
        "carga por tramo, costos y restricciones operacionales.[/yellow]"
    )
    console.print(f"Reporte: {result.report_path}")


if __name__ == "__main__":
    app()
