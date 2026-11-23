"""Code nhóm viết (không thuộc thuml).

Manifest CSV của một lần ingest: mỗi file một dòng, kèm trạng thái (FR-ING-4).
Phase 5 đọc lại bằng `read_manifest` để chia file theo node.
"""
from __future__ import annotations

import csv
import logging
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING

from bdwf.ingest.noaa import RemoteFile, hdfs_path_for, parse_key

if TYPE_CHECKING:
    from bdwf.ingest.ghcnh_ingest import IngestReport

log = logging.getLogger(__name__)

# Chờ giữa các lần thử khi mở manifest bị PermissionError (OneDrive/antivirus giữ khóa tạm thời): tổng 14 s
LOCK_WAITS = (2, 3, 4, 5)

def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


COLUMNS = ["key", "hdfs_path", "size_bytes", "status", "fetched_at_utc", "node", "error"]


def write_manifest(report: IngestReport, path: Path, node: str, raw_root: str = "/raw/ghcnh") -> None:
    """Ghi theo thứ tự downloaded, skipped, failed. `fetched_at_utc` chỉ có ở dòng downloaded
    (thời điểm ghi manifest, ngay sau khi tải xong)."""
    now = _now()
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


class ManifestWriter:
    """Ghi manifest từng dòng ngay khi mỗi file xong (flush), để ingest nhiều giờ bị ngắt chỉ mất file đang dở.

    Mở file để ghi NGAY khi khởi tạo (lỗi quyền ghi hiện sớm, trước khi tải gì; mở kiểu append nên không cắt nội dung cũ).
    Chạy lại cùng đường dẫn: dòng `downloaded` của lần trước được giữ nguyên (giờ tải, node cũ); dòng khác của lần
    trước bỏ đi vì file sẽ được xét lại. Dòng cuối dở dang/file hỏng được bỏ qua, không làm chết lần chạy lại.
    Mỗi key đúng một dòng: `record` cho key đã có dòng `downloaded` thì thay dòng đó (ghi lại file khi `close`)."""

    def __init__(self, path: Path, node: str, raw_root: str = "/raw/ghcnh", sleep=None):
        self.path, self.node, self.raw_root = Path(path), node, raw_root
        for wait in (*LOCK_WAITS, None):  # chỉ PermissionError mới thử lại; lỗi khác (đĩa đầy...) báo ngay
            try:
                self._open()
                return
            except PermissionError as e:
                if wait is None:
                    raise
                log.warning("manifest %s bị khóa (%s), thử lại sau %s s", self.path, e, wait)
                (sleep or time.sleep)(wait)

    def _open(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "a", encoding="utf-8"):
            pass
        self._lock = threading.Lock()  # `record` được gọi từ nhiều luồng ingest
        self._rows = self._load_downloaded()
        self._replaced = False
        self._rewrite()
        self._fh = open(self.path, "a", encoding="utf-8", newline="")
        self._csv = csv.writer(self._fh)

    def _load_downloaded(self) -> dict[str, list]:
        rows: dict[str, list] = {}
        try:
            with open(self.path, encoding="utf-8", errors="replace", newline="") as fh:
                for r in csv.reader(fh):
                    if len(r) == len(COLUMNS) and r[3] == "downloaded" and r[4] and r[5]:
                        try:
                            parse_key(r[0], int(r[2]))
                        except ValueError:
                            continue
                        rows[r[0]] = r
        except csv.Error:
            pass  # file hỏng giữa chừng: giữ những dòng đã đọc được
        return rows

    def _rewrite(self) -> None:
        tmp = self.path.with_name(self.path.name + ".tmp")
        with open(tmp, "w", encoding="utf-8", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(COLUMNS)
            w.writerows(self._rows.values())
        os.replace(tmp, self.path)

    def record(self, f: RemoteFile, status: str, err: str = "") -> None:
        if status == "skipped" and f.key in self._rows:
            return  # đã ghi `downloaded` ở lần trước: giữ dòng cũ
        row = [f.key, hdfs_path_for(f, self.raw_root), f.size, status,
               _now() if status == "downloaded" else "", self.node, err]
        with self._lock:
            self._replaced |= f.key in self._rows
            self._rows[f.key] = row
            self._csv.writerow(row)
            self._fh.flush()

    def close(self) -> None:
        self._fh.close()
        if self._replaced:
            try:
                self._rewrite()
            except OSError as e:  # các dòng đã nằm trên đĩa; lần khởi động sau tự khử trùng. Không che lỗi gốc/kết quả
                log.warning("không ghi lại được %s để khử trùng key (%s); lần chạy sau sẽ tự khử", self.path, e)
            self._replaced = False


def planned_nodes(path: Path) -> set[str]:
    """Các node ghi trong những dòng `planned` (manifest kế hoạch của plan_ladder); manifest khác -> set()."""
    with open(path, encoding="utf-8", newline="") as fh:
        return {r["node"] for r in csv.DictReader(fh) if r.get("status") == "planned" and r.get("node")}


def read_manifest(path: Path) -> list[RemoteFile]:
    with open(path, encoding="utf-8", newline="") as fh:
        return [parse_key(r["key"], int(r["size_bytes"])) for r in csv.DictReader(fh)]
