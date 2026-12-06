"""Code nhóm viết (không thuộc thuml).

Ghi file kết quả thí nghiệm JSON có thời điểm, commit, cấu hình, môi trường, số đo
(FR-EXP-1, NFR-6, NFR-7). Bố cục: results/<experiment>/<YYYYmmddTHHMMSSZ>_<commit7>[_r<run_index>].json
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from bdwf.common.env import collect_env, git_commit, git_status_porcelain


def write_result(experiment: str, config: dict, metrics: dict, *, out_dir: str | Path = "results",
                 env: dict | None = None, run_index: int | None = None, notes: str = "",
                 result_dir: str | Path | None = None) -> Path:
    commit, dirty = git_commit()
    now = datetime.now(timezone.utc)
    record = {
        "experiment": experiment,
        "timestamp_utc": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_commit": commit,
        "git_dirty": dirty,
        "git_status_porcelain": git_status_porcelain(),
        "config": config,
        "env": collect_env() if env is None else env,
        "metrics": metrics,
        "run_index": run_index,
        "notes": notes,
    }
    directory = Path(result_dir) if result_dir is not None else Path(out_dir) / experiment
    directory.mkdir(parents=True, exist_ok=True)
    stem = f"{now.strftime('%Y%m%dT%H%M%SZ')}_{commit[:7]}"
    if run_index is not None:
        stem += f"_r{run_index}"
    path = directory / f"{stem}.json"
    n = 0
    while path.exists():
        n += 1
        path = directory / f"{stem}_{n}.json"
    path.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")
    return path
