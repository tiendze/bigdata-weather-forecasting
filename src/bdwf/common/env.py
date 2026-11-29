"""Code nhóm viết (không thuộc thuml).

Ghi lại commit git và môi trường chạy để gắn vào file kết quả (NFR-6, NFR-7).
"""
from __future__ import annotations

import importlib.metadata as md
import os
import platform
import re
import socket
import subprocess
from pathlib import Path

_PACKAGES = ("torch", "pyspark", "pandas", "numpy", "pyarrow")


def _git(repo: str | Path, *args: str) -> str:
    out = subprocess.run(["git", "-C", str(repo), *args], capture_output=True,
                         text=True, check=True)
    return out.stdout


_HASH_RE = re.compile(r"^[0-9a-f]{40}$")
_PACKAGE_ROOT = Path(__file__).resolve().parents[3]  # src/bdwf/common/env.py -> thư mục gốc code


def _packed_commit(repo: str | Path) -> tuple[str, bool] | None:
    """Commit ghi sẵn khi không có .git (Kaggle: code đóng gói bởi scripts/pack_kaggle_code.py).

    Nguồn: file `GIT_COMMIT` trong `repo` (dòng 1 = hash đầy đủ, dòng 2 tùy chọn `dirty`/`clean`);
    riêng `repo` mặc định "." còn xét biến `BDWF_GIT_COMMIT` (+ `BDWF_GIT_DIRTY=1`) rồi file `GIT_COMMIT`
    ở gốc code. Repo khác (vd. submodule thuml) chỉ xét file trong chính nó, tránh gán nhầm commit.
    Không có nguồn nào -> None (không tự điền "unknown")."""
    default = str(repo) == "."
    env_hash = os.environ.get("BDWF_GIT_COMMIT") if default else None
    if env_hash:
        return _check_hash(env_hash.strip(), "BDWF_GIT_COMMIT"), os.environ.get("BDWF_GIT_DIRTY") == "1"
    for d in (Path(repo), _PACKAGE_ROOT) if default else (Path(repo),):
        f = d / "GIT_COMMIT"
        if f.is_file():
            lines = f.read_text(encoding="utf-8").split()
            if not lines or len(lines) > 2 or (len(lines) == 2 and lines[1] not in ("dirty", "clean")):
                raise ValueError(f"{f}: dòng 1 là hash, dòng 2 tùy chọn dirty/clean; nhận {lines!r}")
            return _check_hash(lines[0], str(f)), len(lines) == 2 and lines[1] == "dirty"
    return None


def _check_hash(h: str, source: str) -> str:
    if not _HASH_RE.match(h):
        raise ValueError(f"{source}: GIT_COMMIT phải là hash 40 ký tự hex, nhận {h!r}")
    return h


def git_commit(repo: str | Path = ".") -> tuple[str, bool]:
    """Trả về (hash đầy đủ của HEAD, working tree có thay đổi chưa commit hay không).

    Git là nguồn chính. Chỉ khi lệnh git lỗi (không có .git / không có git) mới dùng commit đóng gói
    sẵn (`_packed_commit`); không có thì ném lại đúng lỗi của git."""
    try:
        h = _git(repo, "rev-parse", "HEAD").strip()
        # Chỉ tính file đã theo dõi: file untracked (vd. ảnh chụp màn hình ở gốc repo) không làm dirty.
        dirty = bool(_git(repo, "status", "--porcelain", "--untracked-files=no").strip())
    except (subprocess.CalledProcessError, FileNotFoundError):
        packed = _packed_commit(repo)
        if packed is None:
            raise
        return packed
    return h, dirty


def git_status_porcelain(repo: str | Path = ".", limit: int = 50) -> list[str] | None:
    """`git status --porcelain` đầy đủ (kể cả untracked), tối đa `limit` dòng đầu, để chẩn đoán vì sao
    `git_dirty` = true. Không có git / không có .git -> None."""
    try:
        out = _git(repo, "status", "--porcelain")
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None
    return out.splitlines()[:limit]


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
