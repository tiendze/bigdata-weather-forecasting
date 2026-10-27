"""Code nhóm viết (không thuộc thuml).

Giao diện HDFS tối thiểu cho ingest, cài bằng CLI `hdfs dfs` (FR-ING-1, FR-ING-3).
"""
from __future__ import annotations

import posixpath
import subprocess
from pathlib import Path
from typing import Callable, Protocol


class HdfsClient(Protocol):
    def list_names(self, hdfs_dir: str) -> set[str]: ...   # tên file trong thư mục; chưa có thư mục -> set()
    def put(self, local: Path, hdfs_path: str) -> None: ...  # tạo thư mục cha nếu cần


def _run(args: list[str]):
    return subprocess.run(args, capture_output=True, text=True)


class HdfsCli:
    """`hdfs dfs -ls -C | -mkdir -p | -put`. `runner` tiêm được để test không cần Hadoop."""

    def __init__(self, runner: Callable[[list[str]], object] = _run):
        self._run = runner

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

    def put(self, local: Path, hdfs_path: str) -> None:
        # HDFS tự ghi `<tên>._COPYING_` rồi đổi tên khi xong, nên không có file dở mang tên thật.
        for args in (["hdfs", "dfs", "-mkdir", "-p", posixpath.dirname(hdfs_path)],
                     ["hdfs", "dfs", "-put", str(local), hdfs_path]):
            r = self._run(args)
            if r.returncode != 0:
                raise self._fail(args, r)
