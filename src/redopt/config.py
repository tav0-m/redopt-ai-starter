from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


def _configured_path(project_root: Path, value: str) -> Path:
    expanded = Path(os.path.expandvars(os.path.expanduser(value.strip())))
    if not expanded.is_absolute():
        expanded = project_root / expanded
    return expanded.resolve()


@dataclass(frozen=True)
class Settings:
    project_root: Path
    gtfs_url: str
    stages_url: str
    operations_url: str
    data_dir: Path
    reports_dir: Path

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def interim_dir(self) -> Path:
        return self.data_dir / "interim"

    @property
    def processed_dir(self) -> Path:
        return self.data_dir / "processed"

    @classmethod
    def load(cls, project_root: Path | None = None) -> "Settings":
        root = (project_root or Path.cwd()).resolve()
        load_dotenv(root / ".env")

        return cls(
            project_root=root,
            gtfs_url=os.getenv(
                "DTPM_GTFS_URL",
                "https://www.dtpm.cl/descargas/gtfs/GTFS_20260704.zip",
            ),
            stages_url=os.getenv(
                "DTPM_STAGES_URL",
                (
                    "https://www.dtpm.cl/descargas/modelos_y_matrices/"
                    "Etapas-2026-04.zip"
                ),
            ),
            operations_url=os.getenv(
                "DTPM_OPERATIONS_URL",
                (
                    "https://www.dtpm.cl/descargas/poss26/"
                    "16-Consolidado-Parametros-2026-07-04.xlsx"
                ),
            ),
            data_dir=_configured_path(
                root,
                os.getenv("REDOPT_DATA_DIR", "data"),
            ),
            reports_dir=_configured_path(
                root,
                os.getenv("REDOPT_REPORTS_DIR", "reports"),
            ),
        )

    def ensure_directories(self) -> None:
        for path in (
            self.raw_dir,
            self.interim_dir,
            self.processed_dir,
            self.reports_dir,
            self.reports_dir / "maps",
        ):
            path.mkdir(parents=True, exist_ok=True)
