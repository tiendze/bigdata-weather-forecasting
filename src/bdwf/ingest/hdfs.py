"""Code nhóm viết (không thuộc thuml).

Giao diện HDFS tối thiểu cho ingest, cài bằng CLI `hdfs dfs` (FR-ING-1, FR-ING-3).
"""
from __future__ import annotations

import posixpath
import subprocess
from pathlib import Path
from typing import Callable, Protocol


class HdfsFileExists(RuntimeError):
    """`put` bị từ chối vì đích đã có (tiến trình khác vừa ghi). Không bao giờ ghi đè file HDFS."""


class HdfsClient(Protocol):
    def list_names(self, hdfs_dir: str) -> set[str]: ...   # tên file trong thư mục; chưa có thư mục -> set()
    # tạo thư mục cha nếu cần; replication=None: dùng mặc định của cụm
    def put(self, local: Path, hdfs_path: str, replication: int | None = None) -> None: ...


def _run(args: list[str]):
    return subprocess.run(args, capture_output=True, text=True)


class HdfsCli:
    """`hdfs dfs -ls -C | -mkdir -p | -put`. `runner` tiêm được để test không cần Hadoop."""

    def __init__(self, runner: Callable[[list[str]], object] = _run):
        self._run = runner
        self._made: set[str] = set()  # mỗi thư mục chỉ `-mkdir -p` một lần (mỗi lệnh `hdfs` tốn một lần khởi động JVM)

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

    def put(self, local: Path, hdfs_path: str, replication: int | None = None) -> None:
        # HDFS tự ghi `<tên>._COPYING_` rồi đổi tên khi xong, nên không có file dở mang tên thật.
        # Tùy chọn chung `-D` phải đứng TRƯỚC lệnh con `-put`.
        d = posixpath.dirname(hdfs_path)
        opt = ["-D", f"dfs.replication={replication}"] if replication is not None else []
        steps = [] if d in self._made else [["hdfs", "dfs", "-mkdir", "-p", d]]
        steps.append(["hdfs", "dfs", *opt, "-put", str(local), hdfs_path])
        for args in steps:
            r = self._run(args)
            if r.returncode != 0:
                if "-put" in args and "File exists" in r.stderr:
                    raise HdfsFileExists(self._fail(args, r).args[0])
                raise self._fail(args, r)
            if "-mkdir" in args:
                self._made.add(d)
