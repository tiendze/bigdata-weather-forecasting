"""Code nhóm viết (không thuộc thuml).

Ghi file kết quả thí nghiệm JSON có thời điểm, commit, cấu hình, môi trường, số đo
(FR-EXP-1, NFR-6, NFR-7). Tên file: <YYYYmmddTHHMMSSZ>_<commit7>[_r<run_index>].json.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from bdwf.common.env import collect_env, git_commit, git_status_porcelain

FACTORIZED_RESULTS = Path("models/vietnam/factorized")

_RESULT_DIRECTORIES = {
    **{experiment: Path("benchmarks") / experiment
       for experiment in ("E1", "E2", "E3", "E4", "E5", "E5b", "E7", "E7b", "E8")},
    "E2_fetch": Path("benchmarks/E2/fetch"),
    "E3_rejected": Path("benchmarks/E3/rejected"),
    "E5_prepare": Path("benchmarks/E5/prepare"),
    "E5_fetch": Path("benchmarks/E5/fetch"),
    "E5_rejected": Path("benchmarks/E5/rejected"),
    "stream_run": Path("benchmarks/E7/stream_runs"),
    "stream_check": Path("benchmarks/E7/checks"),
    "E7b_run": Path("benchmarks/E7b/stream_runs"),
    "E7b_check": Path("benchmarks/E7b/checks"),
    "vn_accuracy": Path("models/vietnam/runs"),
    "vn_climatology": Path("models/vietnam/climatology"),
    "vn_ckpt_check": Path("models/vietnam/checks"),
    "weather_repro": Path("models/weather/runs"),
    "p2_read_check": Path("pipeline/read_check"),
    "p3_code_survey": Path("pipeline/code_survey"),
    "p3_clean": Path("pipeline/clean"),
    "p3_build": Path("pipeline/build"),
    "p3_describe": Path("pipeline/profile/runs"),
    "p3_export": Path("pipeline/export"),
    "predict": Path("pipeline/predict"),
    "fsck": Path("cluster/fsck"),
    "ingest_placement": Path("cluster/ingest_placement"),
}


def result_directory(out_dir: str | Path, experiment: str) -> Path:
    """Thư mục ghi kết quả; mã trong trường experiment vẫn giữ nguyên."""
    return Path(out_dir) / _RESULT_DIRECTORIES.get(experiment, Path(experiment))


def result_files(out_dir: str | Path, experiment: str) -> list[Path]:
    """Đọc cả bản ghi mới và bản ghi tải về theo bố cục cũ."""
    directory = result_directory(out_dir, experiment)
    current = sorted(directory.glob("*.json"))
    legacy_dir = Path(out_dir) / experiment
    if legacy_dir == directory:
        return current
    by_name = {path.name: path for path in current}
    for path in sorted(legacy_dir.glob("*.json")):
        migrated = by_name.get(path.name)
        if migrated is None or path.read_bytes() != migrated.read_bytes():
            current.append(path)
    return sorted(current, key=lambda path: path.name)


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
    directory = Path(result_dir) if result_dir is not None else result_directory(out_dir, experiment)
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
