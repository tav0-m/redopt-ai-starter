from __future__ import annotations

from pathlib import Path

import pandas as pd
import typer
from rich.console import Console
from rich.table import Table

from redopt.analysis.demand import DemandSummaryError, build_demand_summary
from redopt.config import Settings
from redopt.ingestion.demand import (
    DemandValidationError,
    ingest_demand_workbook,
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


def _settings() -> Settings:
    root = Path(__file__).resolve().parents[2]
    settings = Settings.load(root)
    settings.ensure_directories()
    return settings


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


@app.command("map-route")
def map_route(
    route: str = typer.Option(..., help="route_id o nombre corto."),
    direction: str | None = typer.Option(None, help="Sentido 0 o 1."),
    destination: str | None = typer.Option(
        None,
        help="Destino exacto mostrado por route-destinations.",
    ),
) -> None:
    settings = _settings()
    gtfs_dir = settings.raw_dir / "gtfs"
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


if __name__ == "__main__":
    app()
