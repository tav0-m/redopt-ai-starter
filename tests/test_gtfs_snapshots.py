from __future__ import annotations

import hashlib
import io
import json
from datetime import date
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from redopt.ingestion.gtfs_snapshots import (
    GtfsSnapshotSpec,
    build_gtfs_snapshot_inventory,
    discover_gtfs_snapshots,
    load_gtfs_snapshot_registry,
    select_gtfs_snapshot,
    snapshot_network_dir,
    sync_registered_gtfs_snapshot,
)


def _write_snapshot(
    path: Path,
    *,
    version: str,
    start: str,
    end: str,
) -> None:
    path.mkdir(parents=True)
    (path / "feed_info.txt").write_text(
        (
            "feed_version,feed_start_date,feed_end_date\n"
            f"{version},{start.replace('-', '')},{end.replace('-', '')}\n"
        ),
        encoding="utf-8",
    )
    for filename in (
        "routes.txt",
        "trips.txt",
        "stops.txt",
        "stop_times.txt",
    ):
        (path / filename).write_text("id\n1\n", encoding="utf-8")


def _snapshot_zip() -> bytes:
    output = io.BytesIO()
    with ZipFile(output, "w", ZIP_DEFLATED) as archive:
        archive.writestr(
            "feed_info.txt",
            (
                "feed_version,feed_start_date,feed_end_date\n"
                "VTEST,20260321,20261231\n"
            ),
        )
        for filename in (
            "routes.txt",
            "trips.txt",
            "stops.txt",
            "stop_times.txt",
        ):
            archive.writestr(filename, "id\n1\n")
    return output.getvalue()


class _FakeResponse:
    def __init__(self, payload: bytes) -> None:
        self.payload = payload

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def raise_for_status(self) -> None:
        return None

    def iter_content(self, chunk_size: int) -> list[bytes]:
        assert chunk_size == 1024 * 1024
        return [self.payload]


def test_select_gtfs_snapshot_uses_latest_start_that_covers_date(
    workspace_tmp_path: Path,
) -> None:
    raw_dir = workspace_tmp_path / "raw"
    _write_snapshot(
        raw_dir / "gtfs_history" / "2026-03-21",
        version="V161",
        start="2026-03-21",
        end="2026-12-31",
    )
    _write_snapshot(
        raw_dir / "gtfs",
        version="V166",
        start="2026-07-04",
        end="2026-12-31",
    )

    april = select_gtfs_snapshot(raw_dir, date(2026, 4, 13))
    july = select_gtfs_snapshot(raw_dir, date(2026, 7, 10))

    assert april.feed_version == "V161"
    assert april.storage == "HISTORICAL"
    assert april.temporal_gap_days(date(2026, 4, 13)) == 0
    assert july.feed_version == "V166"
    assert july.storage == "CURRENT"


def test_inventory_records_selection_and_processed_namespace(
    workspace_tmp_path: Path,
) -> None:
    raw_dir = workspace_tmp_path / "raw"
    reports_dir = workspace_tmp_path / "reports"
    _write_snapshot(
        raw_dir / "gtfs_history" / "2026-03-21",
        version="V161",
        start="2026-03-21",
        end="2026-12-31",
    )

    result = build_gtfs_snapshot_inventory(
        raw_dir=raw_dir,
        reports_dir=reports_dir,
        reference_date=date(2026, 4, 13),
    )
    selected = select_gtfs_snapshot(raw_dir, date(2026, 4, 13))

    assert result.covering_snapshot_count == 1
    assert result.selected_snapshot is not None
    assert result.selected_snapshot["feed_version"] == "V161"
    assert (
        snapshot_network_dir(workspace_tmp_path / "processed", selected)
        == workspace_tmp_path
        / "processed"
        / "gtfs_snapshots"
        / "2026-03-21"
    )
    payload = json.loads(Path(result.report_path).read_text("utf-8"))
    assert payload["reference_date"] == "2026-04-13"


def test_sync_registered_snapshot_checks_hash_and_reuses_installation(
    workspace_tmp_path: Path,
    monkeypatch,
) -> None:
    payload = _snapshot_zip()
    digest = hashlib.sha256(payload).hexdigest()
    spec = GtfsSnapshotSpec(
        snapshot_id="DTPM-GTFS-TEST",
        source_url="https://www.dtpm.cl/descargas/gtfs/test.zip",
        expected_sha256=digest,
        expected_feed_version="VTEST",
        expected_feed_start_date=date(2026, 3, 21),
        expected_feed_end_date=date(2026, 12, 31),
        purpose="prueba",
    )
    calls = 0

    def fake_get(*args: object, **kwargs: object) -> _FakeResponse:
        nonlocal calls
        calls += 1
        return _FakeResponse(payload)

    monkeypatch.setattr(
        "redopt.ingestion.gtfs_snapshots.requests.get",
        fake_get,
    )
    history_dir = workspace_tmp_path / "gtfs_history"

    first = sync_registered_gtfs_snapshot(
        spec=spec,
        history_dir=history_dir,
    )
    second = sync_registered_gtfs_snapshot(
        spec=spec,
        history_dir=history_dir,
    )

    assert first.reused_existing_snapshot is False
    assert second.reused_existing_snapshot is True
    assert calls == 1
    snapshots = discover_gtfs_snapshots(workspace_tmp_path)
    assert snapshots[0].sha256 == digest
    assert snapshots[0].source_url == spec.source_url


def test_versioned_registry_contains_verified_april_snapshot() -> None:
    registry_path = (
        Path(__file__).resolve().parents[1]
        / "config"
        / "gtfs_snapshots.csv"
    )

    registry = load_gtfs_snapshot_registry(registry_path)
    spec = registry["DTPM-GTFS-20260321"]

    assert spec.expected_feed_version == "V161.20260314"
    assert spec.expected_feed_start_date == date(2026, 3, 21)
    assert spec.expected_feed_end_date == date(2026, 12, 31)
    assert (
        spec.expected_sha256
        == "7e83c578a9e2baad9b5583dfd3fc5ca969f1fbae98dfd7fe6a41bba7aa16bbf2"
    )
