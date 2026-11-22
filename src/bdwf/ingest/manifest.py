"""Code nhóm viết (không thuộc thuml).

Manifest CSV của một lần ingest: mỗi file một dòng, kèm trạng thái (FR-ING-4).
Phase 5 đọc lại bằng `read_manifest` để chia file theo node.
"""
from __future__ import annotations

import csv
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING

from bdwf.ingest.noaa import RemoteFile, hdfs_path_for, parse_key

if TYPE_CHECKING:
    from bdwf.ingest.ghcnh_ingest import IngestReport

COLUMNS = ["key", "hdfs_path", "size_bytes", "status", "fetched_at_utc", "node", "error"]


def write_manifest(report: IngestReport, path: Path, node: str, raw_root: str = "/raw/ghcnh") -> None:
    """Ghi theo thứ tự downloaded, skipped, failed. `fetched_at_utc` chỉ có ở dòng downloaded
    (thời điểm ghi manifest, ngay sau khi tải xong)."""
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    rows = ([(f, "downloaded", now, "") for f in report.downloaded]
            + [(f, "skipped", "", "") for f in report.skipped]
            + [(f, "failed", "", err) for f, err in report.failed])
    _write_rows(rows, path, node, raw_root)


def write_planned_manifest(files: list[RemoteFile], path: Path, node: str, raw_root: str = "/raw/ghcnh") -> None:
    """Manifest kế hoạch (Phase 5, E2/E3): cùng cột, status `planned`, `node` là node sẽ ingest file đó."""
    _write_rows([(f, "planned", "", "") for f in files], path, node, raw_root)


def _write_rows(rows: list[tuple[RemoteFile, str, str, str]], path: Path, node: str, raw_root: str) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(COLUMNS)
        for f, status, at, err in rows:
            w.writerow([f.key, hdfs_path_for(f, raw_root), f.size, status, at, node, err])


def read_manifest(path: Path) -> list[RemoteFile]:
    with open(path, encoding="utf-8", newline="") as fh:
        return [parse_key(r["key"], int(r["size_bytes"])) for r in csv.DictReader(fh)]
