import os
import time
from pathlib import Path

import pytest

pytest.importorskip("dotenv")

from crawler.config import settings  # noqa: E402
from crawler.services.snapshots import scan_snapshots  # noqa: E402


def _make_file(path: Path, contents: str, age_seconds: int = 0) -> Path:
    path.write_text(contents, encoding="utf-8")
    if age_seconds:
        past = time.time() - age_seconds
        os.utime(path, (past, past))
    return path


def test_scan_snapshots_returns_hosts_and_files(tmp_path, monkeypatch):
    root = tmp_path / "html"
    host_dir = root / "example.com"
    host_dir.mkdir(parents=True)

    # Older file to ensure ordering by modified time descending.
    older = _make_file(host_dir / "example-old.html", "<html>old</html>", age_seconds=60)
    newest = _make_file(host_dir / "example-new.html", "<html>new</html>", age_seconds=1)

    monkeypatch.setattr(settings, "html_storage_path", str(root))
    hosts = scan_snapshots()

    assert len(hosts) == 1
    host = hosts[0]
    assert host["host"] == "example.com"
    assert len(host["files"]) == 2
    # newest first
    assert host["files"][0]["name"] == newest.name
    assert host["files"][1]["name"] == older.name
    assert host["files"][0]["download_url"].startswith("/snapshots/download?path=")


def test_scan_snapshots_empty_when_root_missing(tmp_path, monkeypatch):
    root = tmp_path / "nope"
    monkeypatch.setattr(settings, "html_storage_path", str(root))
    hosts = scan_snapshots()
    assert hosts == []
