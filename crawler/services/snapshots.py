"""
Helpers for discovering saved HTML snapshots on disk for UI display.
"""

from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List
from urllib.parse import quote

from crawler.config import settings


def scan_snapshots() -> List[Dict[str, Any]]:
    """
    Walk the configured HTML storage root and return a host->files structure.
    Files are ordered newest-first for each host and include a download URL used by the dashboard.
    """
    root = Path(settings.html_storage_path)
    if not root.exists():
        return []

    hosts: List[Dict[str, Any]] = []
    for host_dir in sorted([p for p in root.iterdir() if p.is_dir()], key=lambda p: p.name):
        files: List[Dict[str, Any]] = []
        for file in sorted(
            [p for p in host_dir.glob("*.html") if p.is_file()],
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        ):
            rel_path = file.relative_to(root).as_posix()
            stat = file.stat()
            files.append(
                {
                    "name": file.name,
                    "relative_path": rel_path,
                    "size": stat.st_size,
                    "modified": datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc).isoformat(),
                    "download_url": f"/snapshots/download?path={quote(rel_path)}",
                }
            )
        hosts.append({"host": host_dir.name, "files": files})
    return hosts
