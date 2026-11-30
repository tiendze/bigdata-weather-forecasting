"""Code nhóm viết (không thuộc thuml).

Giao diện HDFS tối thiểu cho ingest, cài bằng CLI `hdfs dfs` (FR-ING-1, FR-ING-3).
"""
from __future__ import annotations

import posixpath
import subprocess
import threading
from pathlib import Path
from typing import Callable, Protocol


class HdfsFileExists(RuntimeError):
    """`put` bị từ chối vì đích đã có (tiến trình khác vừa ghi). Không bao giờ ghi đè file HDFS."""


class HdfsClient(Protocol):
    def list_names(self, hdfs_dir: str) -> set[str]: ...   # tên file trong thư mục; chưa có thư mục -> set()
    # tạo thư mục cha nếu cần; replication=None: dùng mặc định của cụm
    def put(self, local: Path, hdfs_path: str, replication: int | None = None) -> None: ...


def _run(args: list[str]):
    # phiên riêng: Ctrl+C ở terminal (docker exec -it) không giết lệnh `hdfs` đang chạy dở
    return subprocess.run(args, capture_output=True, text=True, start_new_session=True)


class HdfsCli:
    """`hdfs dfs -ls -C | -mkdir -p | -put | -get`. `runner` tiêm được để test không cần Hadoop."""

    def __init__(self, runner: Callable[[list[str]], object] = _run):
        self._run = runner
        self._made: set[str] = set()  # mỗi thư mục chỉ `-mkdir -p` một lần (mỗi lệnh `hdfs` tốn một lần khởi động JVM)
        self._lock = threading.Lock()  # nhiều luồng ingest dùng chung: không put trước khi mkdir xong, không mkdir lặp

    def _fail(self, args: list[str], r) -> RuntimeError:
        return RuntimeError(f"{' '.join(args)} -> rc={r.returncode}: {r.stderr.strip()}")

    def list_names(self, hdfs_dir: str) -> set[str]:
        args = ["hdfs", "dfs", "-ls", "-C", hdfs_dir]
        r = self._run(args)
        if r.returncode != 0:
            if "No such file or directory" in r.stderr:
                return set()
            raise self._fail(args, r)
        return {posixpath.basename(line.strip()) for line in r.stdout.splitlines() if line.strip()}

    def list_sizes(self, hdfs_dir: str) -> dict[str, int]:
        """`hdfs dfs -ls`: {tên file: size byte} của các file (không thư mục) trong `hdfs_dir`; chưa có thư mục -> {}."""
        args = ["hdfs", "dfs", "-ls", hdfs_dir]
        r = self._run(args)
        if r.returncode != 0:
            if "No such file or directory" in r.stderr:
                return {}
            raise self._fail(args, r)
        sizes: dict[str, int] = {}
        for line in r.stdout.splitlines():
            parts = line.split()
            if len(parts) >= 8 and parts[0].startswith("-") and parts[4].isdigit():   # bỏ "Found N items" và thư mục
                sizes[posixpath.basename(parts[-1])] = int(parts[4])
        return sizes

    def put(self, local: Path, hdfs_path: str, replication: int | None = None) -> None:
        # HDFS tự ghi `<tên>._COPYING_` rồi đổi tên khi xong, nên không có file dở mang tên thật.
        # Tùy chọn chung `-D` phải đứng TRƯỚC lệnh con `-put`.
        d = posixpath.dirname(hdfs_path)
        opt = ["-D", f"dfs.replication={replication}"] if replication is not None else []
        with self._lock:
            if d not in self._made:
                args = ["hdfs", "dfs", "-mkdir", "-p", d]
                r = self._run(args)
                if r.returncode != 0:
                    raise self._fail(args, r)
                self._made.add(d)
        args = ["hdfs", "dfs", *opt, "-put", str(local), hdfs_path]
        r = self._run(args)
        if r.returncode != 0:
            if "File exists" in r.stderr:
                raise HdfsFileExists(self._fail(args, r).args[0])
            raise self._fail(args, r)

    def get(self, hdfs_path: str, local: Path) -> None:
        """`hdfs dfs -get`: chép một file HDFS về `local`. Đích đã có thì lệnh lỗi; người gọi tự dọn trước."""
        args = ["hdfs", "dfs", "-get", hdfs_path, str(local)]
        r = self._run(args)
        if r.returncode != 0:
            raise self._fail(args, r)
