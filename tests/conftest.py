from collections.abc import Iterator
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest


@pytest.fixture
def workspace_tmp_path() -> Iterator[Path]:
    """Crea temporales únicos en una carpeta escribible del proyecto."""
    temporary_root = Path(__file__).resolve().parents[1] / "data" / "interim"
    temporary_root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="pytest-", dir=temporary_root) as directory:
        yield Path(directory)
