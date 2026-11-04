"""Code nhóm viết (không thuộc thuml).

Đóng gói code để đưa lên Kaggle Dataset riêng tư `bdwf-code` (Phase 4 Task 6; repo riêng tư nên không `git clone`).
Chỉ dựng thư mục tạm; KHÔNG gọi kaggle. Lệnh upload được in ra để người dùng tự chạy.

    python scripts/pack_kaggle_code.py --slug <owner>/bdwf-code [--out dist/bdwf-code] [--allow-dirty]

Thư mục tạo ra: src/, config/, third_party/Time-Series-Library/ (bỏ .git, dataset, pic, tutorial, ...),
GIT_COMMIT (dòng 1 = hash HEAD, dòng 2 = clean|dirty; `bdwf.common.env.git_commit` đọc khi không có .git),
dataset-metadata.json. Từ chối đóng gói khi cây làm việc có thay đổi chưa commit, trừ khi có --allow-dirty.
"""
from __future__ import annotations

import argparse
import json
import re
import shutil
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

from bdwf.common.env import git_commit  # noqa: E402

SLUG_RE = re.compile(r"^[A-Za-z0-9_-]+/[A-Za-z0-9_-]+$")  # cùng quy tắc với bdwf.spark.export (không import để khỏi cần pandas/pyarrow)
TSLIB = Path("third_party") / "Time-Series-Library"
TSLIB_DROP = {".git", "dataset", "pic", "tutorial", "checkpoints", "results", "test_results"}  # chỉ ở gốc TSLib
ALWAYS_DROP = {".git", "__pycache__"}


class DirtyTreeError(RuntimeError):
    pass


def _ignore(top: Path | None = None, drop_top: frozenset[str] = frozenset()):
    """Bộ lọc cho copytree: luôn bỏ .git/__pycache__/*.pyc; `drop_top` chỉ bỏ trực tiếp dưới thư mục `top`."""
    def ignore(directory: str, names: list[str]) -> set[str]:
        at_top = top is not None and Path(directory) == top
        return {n for n in names if n in ALWAYS_DROP or n.endswith((".pyc", ".egg-info")) or (at_top and n in drop_top)}
    return ignore


def _prepare_out(out: Path) -> None:
    """Tạo `out` rỗng. Chỉ xóa nội dung cũ nếu đó là bản đóng gói trước (có dataset-metadata.json)."""
    if out.exists():
        if any(out.iterdir()) and not (out / "dataset-metadata.json").is_file():
            raise ValueError(f"{out} không rỗng và không phải bản đóng gói cũ (thiếu dataset-metadata.json); chọn --out khác")
        shutil.rmtree(out)
    out.mkdir(parents=True)


def pack(repo: Path, out: Path, slug: str, *, allow_dirty: bool = False,
         git_state: tuple[str, bool] | None = None) -> Path:
    """Dựng thư mục `out` từ `repo`. `git_state` = (hash, dirty), mặc định lấy từ git của `repo`."""
    if not isinstance(slug, str) or not SLUG_RE.match(slug):
        raise ValueError(f"slug phải có dạng <owner>/<name> (chỉ chữ, số, '-', '_'), nhận {slug!r}")
    repo, out = Path(repo), Path(out)
    commit, dirty = git_state if git_state is not None else git_commit(repo)
    if dirty and not allow_dirty:
        raise DirtyTreeError("cây làm việc có thay đổi chưa commit: hãy commit trước (để GIT_COMMIT trỏ đúng code), "
                             "hoặc chạy lại với --allow-dirty (GIT_COMMIT sẽ ghi 'dirty')")
    _prepare_out(out)
    for rel in (Path("src"), Path("config")):
        shutil.copytree(repo / rel, out / rel, ignore=_ignore())
    shutil.copytree(repo / TSLIB, out / TSLIB, ignore=_ignore(repo / TSLIB, frozenset(TSLIB_DROP)))
    (out / "GIT_COMMIT").write_text(f"{commit}\n{'dirty' if dirty else 'clean'}\n", encoding="utf-8")
    meta = {"title": "bdwf-code", "id": slug, "licenses": [{"name": "CC0-1.0"}],
            "subtitle": "Code nhóm IE405: src, config, Time-Series-Library (ghim)",
            "description": (f"Code của đồ án IE405 (dự báo thời tiết trên dữ liệu lớn) tại commit {commit}"
                            f"{' (dirty)' if dirty else ''}: src/bdwf, config/, third_party/Time-Series-Library (thuml, "
                            "không sửa). Dùng cho notebook kaggle_vn_train.ipynb. File GIT_COMMIT ghi commit.")}
    (out / "dataset-metadata.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    return out


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):  # console cp1252 không in được tiếng Việt
        stream.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description="Đóng gói code thành thư mục Kaggle Dataset (không gọi kaggle).")
    ap.add_argument("--slug", required=True, help="<owner>/bdwf-code")
    ap.add_argument("--out", default="dist/bdwf-code", type=Path)
    ap.add_argument("--allow-dirty", action="store_true")
    args = ap.parse_args(argv)
    try:
        out = pack(REPO_ROOT, args.out, args.slug, allow_dirty=args.allow_dirty)
    except (DirtyTreeError, ValueError) as e:
        print(f"LỖI: {e}", file=sys.stderr)
        return 1
    first = (out / "GIT_COMMIT").read_text(encoding="utf-8").split()
    n = sum(1 for p in out.rglob("*") if p.is_file())
    size = sum(p.stat().st_size for p in out.rglob("*") if p.is_file()) / 1e6
    print(f"Đã dựng {out} ({n} file, {size:.1f} MB), GIT_COMMIT = {' '.join(first)}")
    print("\nLần đầu (tạo Dataset riêng tư):")
    print(f"  kaggle datasets create -p {out.as_posix()} --dir-mode zip")
    print("Các lần sau (cập nhật):")
    print(f'  kaggle datasets version -p {out.as_posix()} -m "bdwf-code {first[0][:7]}" --dir-mode zip')
    return 0


if __name__ == "__main__":
    sys.exit(main())
