"""Code nhóm viết (không thuộc thuml).

Ghi lại commit git và môi trường chạy để gắn vào file kết quả (NFR-6, NFR-7).
"""
from __future__ import annotations

import importlib.metadata as md
import platform
import socket
import subprocess
from pathlib import Path

_PACKAGES = ("torch", "pyspark", "pandas", "numpy", "pyarrow")


def _git(repo: str | Path, *args: str) -> str:
    out = subprocess.run(["git", "-C", str(repo), *args], capture_output=True,
                         text=True, check=True)
    return out.stdout


def git_commit(repo: str | Path = ".") -> tuple[str, bool]:
    """Trả về (hash đầy đủ của HEAD, working tree có thay đổi chưa commit hay không)."""
    h = _git(repo, "rev-parse", "HEAD").strip()
    dirty = bool(_git(repo, "status", "--porcelain").strip())
    return h, dirty


def _gpu_name() -> str | None:
    try:
        import torch
    except ImportError:
        return None
    if torch.cuda.is_available():
        return torch.cuda.get_device_name(0)
    return None


def collect_env() -> dict:
    """Thu thập thông tin máy và phiên bản gói; gói chưa cài thì bỏ qua."""
    import psutil

    packages = {}
    for name in _PACKAGES:
        try:
            packages[name] = md.version(name)
        except md.PackageNotFoundError:
            pass
    return {
        "hostname": socket.gethostname(),
        "os": platform.platform(),
        "cpu": platform.processor() or platform.machine(),
        "cpu_count": psutil.cpu_count(logical=True),
        "ram_gb": round(psutil.virtual_memory().total / 1024**3, 2),
        "python": platform.python_version(),
        "packages": packages,
        "gpu": _gpu_name(),
    }
