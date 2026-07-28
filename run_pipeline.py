from __future__ import annotations

import argparse
import sys
from pathlib import Path
from time import perf_counter

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "src"))

from redopt.config import Settings
from redopt.ingestion.gtfs import download_and_extract_gtfs
from redopt.processing.network import build_network_tables
from redopt.validation.gtfs import validate_gtfs


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Ejecuta el pipeline base GTFS de RedOpt AI."
    )
    parser.add_argument(
        "--force-download",
        action="store_true",
        help="Vuelve a descargar el GTFS aunque ya exista.",
    )
    args = parser.parse_args()

    settings = Settings.load(ROOT)
    settings.ensure_directories()
    pipeline_started = perf_counter()

    print("[1/3] Descargando y extrayendo GTFS...")
    stage_started = perf_counter()
    gtfs_dir = download_and_extract_gtfs(
        url=settings.gtfs_url,
        raw_dir=settings.raw_dir,
        force=args.force_download,
    )
    print(f"      Tiempo: {perf_counter() - stage_started:.2f} s")

    print("[2/3] Validando GTFS...")
    stage_started = perf_counter()
    report = validate_gtfs(gtfs_dir, settings.reports_dir)
    print(
        f"      Errores críticos: {len(report['critical_errors'])} | "
        f"Advertencias: {len(report['warnings'])} | "
        f"Tiempo: {perf_counter() - stage_started:.2f} s"
    )
    if report["critical_errors"]:
        for error in report["critical_errors"]:
            print(f"      - {error}")
        raise SystemExit("El pipeline se detuvo por errores críticos.")

    print("[3/3] Construyendo tablas analíticas...")
    stage_started = perf_counter()
    outputs = build_network_tables(gtfs_dir, settings.processed_dir)
    print(f"      Tiempo: {perf_counter() - stage_started:.2f} s")

    print(
        "\nPipeline base GTFS completado en "
        f"{perf_counter() - pipeline_started:.2f} s."
    )
    for name, path in outputs.items():
        print(f"- {name}: {path}")


if __name__ == "__main__":
    main()
