from __future__ import annotations

import io
import shutil
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pytest
import requests

from redopt.ingestion.gtfs import GtfsIngestionError, download_and_extract_gtfs


def _gtfs_zip(
    marker: str,
    *,
    extra_members: dict[str, str] | None = None,
) -> bytes:
    output = io.BytesIO()
    with ZipFile(output, "w", ZIP_DEFLATED) as archive:
        archive.writestr(
            "feed_info.txt",
            (
                "feed_publisher_name,feed_publisher_url,feed_lang,feed_version\n"
                f"RedOpt,https://example.com,es,{marker}\n"
            ),
        )
        for filename in ("routes.txt", "trips.txt", "stops.txt", "stop_times.txt"):
            archive.writestr(filename, "id\n1\n")
        archive.writestr("marker.txt", marker)
        for filename, content in (extra_members or {}).items():
            archive.writestr(filename, content)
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


def test_download_installs_lineage_and_reuses_verified_cache(
    workspace_tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = _gtfs_zip("V1")
    calls = 0

    def fake_get(*args: object, **kwargs: object) -> _FakeResponse:
        nonlocal calls
        calls += 1
        return _FakeResponse(payload)

    monkeypatch.setattr("redopt.ingestion.gtfs.requests.get", fake_get)
    raw_dir = workspace_tmp_path / "raw"
    url = "https://example.com/gtfs-v1.zip"

    first = download_and_extract_gtfs(url, raw_dir)
    second = download_and_extract_gtfs(url, raw_dir)

    assert first == second == raw_dir / "gtfs"
    assert calls == 1
    assert (first / "marker.txt").read_text(encoding="utf-8") == "V1"
    assert f"url={url}" in (raw_dir / "gtfs_download_metadata.txt").read_text(
        encoding="utf-8"
    )
    canonical_metadata = (first / "gtfs_download_metadata.txt").read_text(
        encoding="utf-8"
    )
    assert f"url={url}" in canonical_metadata
    assert "sha256=" in canonical_metadata
    assert not (raw_dir / "gtfs_extracted").exists()


def test_url_change_downloads_and_installs_the_new_feed(
    workspace_tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payloads = {
        "https://example.com/gtfs-v1.zip": _gtfs_zip("V1"),
        "https://example.com/gtfs-v2.zip": _gtfs_zip("V2"),
    }
    requested_urls: list[str] = []

    def fake_get(url: str, *args: object, **kwargs: object) -> _FakeResponse:
        requested_urls.append(url)
        return _FakeResponse(payloads[url])

    monkeypatch.setattr("redopt.ingestion.gtfs.requests.get", fake_get)
    raw_dir = workspace_tmp_path / "raw"

    download_and_extract_gtfs("https://example.com/gtfs-v1.zip", raw_dir)
    result = download_and_extract_gtfs("https://example.com/gtfs-v2.zip", raw_dir)

    assert requested_urls == list(payloads)
    assert (result / "marker.txt").read_text(encoding="utf-8") == "V2"
    metadata = (result / "gtfs_download_metadata.txt").read_text(encoding="utf-8")
    assert "url=https://example.com/gtfs-v2.zip" in metadata


def test_modified_cached_archive_is_downloaded_again(
    workspace_tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = _gtfs_zip("V1")
    calls = 0

    def fake_get(*args: object, **kwargs: object) -> _FakeResponse:
        nonlocal calls
        calls += 1
        return _FakeResponse(payload)

    monkeypatch.setattr("redopt.ingestion.gtfs.requests.get", fake_get)
    raw_dir = workspace_tmp_path / "raw"
    url = "https://example.com/gtfs.zip"
    download_and_extract_gtfs(url, raw_dir)
    (raw_dir / "gtfs_latest.zip").write_bytes(b"contenido alterado")

    result = download_and_extract_gtfs(url, raw_dir)

    assert calls == 2
    assert (raw_dir / "gtfs_latest.zip").read_bytes() == payload
    assert (result / "marker.txt").read_text(encoding="utf-8") == "V1"


def test_unsafe_zip_is_rejected_and_previous_installation_is_preserved(
    workspace_tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    good_payload = _gtfs_zip("ESTABLE")
    unsafe_payload = _gtfs_zip("INSEGURO", extra_members={"../escape.txt": "no"})
    responses = iter((good_payload, unsafe_payload))

    def fake_get(*args: object, **kwargs: object) -> _FakeResponse:
        return _FakeResponse(next(responses))

    monkeypatch.setattr("redopt.ingestion.gtfs.requests.get", fake_get)
    raw_dir = workspace_tmp_path / "raw"
    result = download_and_extract_gtfs("https://example.com/gtfs.zip", raw_dir)
    previous_archive = (raw_dir / "gtfs_latest.zip").read_bytes()

    with pytest.raises(GtfsIngestionError, match="ruta insegura"):
        download_and_extract_gtfs(
            "https://example.com/gtfs.zip",
            raw_dir,
            force=True,
        )

    assert not (workspace_tmp_path / "escape.txt").exists()
    assert (result / "marker.txt").read_text(encoding="utf-8") == "ESTABLE"
    assert (raw_dir / "gtfs_latest.zip").read_bytes() == previous_archive


def test_failed_forced_download_preserves_previous_installation(
    workspace_tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = _gtfs_zip("ESTABLE")
    monkeypatch.setattr(
        "redopt.ingestion.gtfs.requests.get",
        lambda *args, **kwargs: _FakeResponse(payload),
    )
    raw_dir = workspace_tmp_path / "raw"
    result = download_and_extract_gtfs("https://example.com/gtfs.zip", raw_dir)
    previous_archive = (raw_dir / "gtfs_latest.zip").read_bytes()

    def failed_get(*args: object, **kwargs: object) -> _FakeResponse:
        raise requests.ConnectionError("sin conexión")

    monkeypatch.setattr("redopt.ingestion.gtfs.requests.get", failed_get)
    with pytest.raises(GtfsIngestionError, match="No se pudo descargar"):
        download_and_extract_gtfs(
            "https://example.com/gtfs.zip",
            raw_dir,
            force=True,
        )

    assert (result / "marker.txt").read_text(encoding="utf-8") == "ESTABLE"
    assert (raw_dir / "gtfs_latest.zip").read_bytes() == previous_archive


def test_failed_final_copy_restores_previous_archive_and_feed(
    workspace_tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    responses = iter((_gtfs_zip("ESTABLE"), _gtfs_zip("NUEVO")))
    monkeypatch.setattr(
        "redopt.ingestion.gtfs.requests.get",
        lambda *args, **kwargs: _FakeResponse(next(responses)),
    )
    raw_dir = workspace_tmp_path / "raw"
    canonical_dir = download_and_extract_gtfs(
        "https://example.com/gtfs.zip",
        raw_dir,
    )
    previous_archive = (raw_dir / "gtfs_latest.zip").read_bytes()
    original_copytree = shutil.copytree

    def failing_copytree(source: Path, destination: Path, *args, **kwargs):
        if Path(destination) == canonical_dir:
            Path(destination).mkdir()
            (Path(destination) / "partial.txt").write_text(
                "incompleto",
                encoding="utf-8",
            )
            raise OSError("fallo simulado")
        return original_copytree(source, destination, *args, **kwargs)

    monkeypatch.setattr("redopt.ingestion.gtfs.shutil.copytree", failing_copytree)

    with pytest.raises(GtfsIngestionError, match="restauró"):
        download_and_extract_gtfs(
            "https://example.com/gtfs.zip",
            raw_dir,
            force=True,
        )

    assert (canonical_dir / "marker.txt").read_text(encoding="utf-8") == "ESTABLE"
    assert not (canonical_dir / "partial.txt").exists()
    assert (raw_dir / "gtfs_latest.zip").read_bytes() == previous_archive


def test_incomplete_feed_is_not_promoted(
    workspace_tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = io.BytesIO()
    with ZipFile(output, "w", ZIP_DEFLATED) as archive:
        archive.writestr("routes.txt", "route_id\n1\n")

    monkeypatch.setattr(
        "redopt.ingestion.gtfs.requests.get",
        lambda *args, **kwargs: _FakeResponse(output.getvalue()),
    )
    raw_dir = workspace_tmp_path / "raw"

    with pytest.raises(GtfsIngestionError, match="GTFS completo"):
        download_and_extract_gtfs("https://example.com/incomplete.zip", raw_dir)

    assert not (raw_dir / "gtfs").exists()
    assert not (raw_dir / "gtfs_latest.zip").exists()
