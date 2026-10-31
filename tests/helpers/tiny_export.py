"""Code nhóm viết (không thuộc thuml).

Tạo thư mục export nhỏ đúng bố cục `data/vn_3h/` (FR-PRO-5) để test `check_export` và các loader ML (Phase 4):
2 trạm `VMS1`, `VMS2` x 8 kênh = 16 cột, 10 mốc 3 giờ từ 2010-01-01 00:00 UTC. Cần pyarrow + pandas.

    from tests.helpers.tiny_export import make_tiny_export
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

# Chép từ bdwf.spark.features.CHANNELS (không import để helper chạy được khi không có pyspark, ví dụ trên Kaggle);
# tests/spark/test_export.py có test so khớp hai danh sách.
CHANNELS = ["temperature", "dew_point_temperature", "relative_humidity", "pressure",
            "wind_speed", "wind_dir_sin", "wind_dir_cos", "visibility"]
# Chép từ bdwf.common.splits.SPLITS (cùng lý do); test_tiny_export_meta_has_build_dataset_keys so khớp.
SPLITS = {"train": ["2010-01-01 00:00", "2021-12-31 21:00"], "val": ["2022-01-01 00:00", "2023-12-31 21:00"],
          "test": ["2024-01-01 00:00", "2025-12-31 21:00"]}
STATIONS = ["VMS1", "VMS2"]
N_STEPS = 10
STEP_HOURS = 3
START = "2010-01-01 00:00"


def make_tiny_export(dir: Path, *, drop_row: int | None = None, mask_drop_col: bool = False,
                     long_gap_row: int | None = None, interp_row: int | None = None) -> Path:
    """Ghi `wide_values.parquet`, `wide_mask.parquet`, `stats.json`, `meta.json`, `coverage.json` vào `dir`.

    Hợp lệ (check_export qua) khi không bật tùy chọn nào. Các tùy chọn:
    - `drop_row=i`: bỏ dòng thời gian thứ i khỏi CẢ HAI file wide (ts hụt một bước -> lỗi "3h").
    - `mask_drop_col=True`: bỏ một cột khỏi `wide_mask` (lệch `meta["columns"]` -> lỗi "columns").
    - `long_gap_row=i`: 3 mốc liên tiếp từ dòng i của cột đầu tiên là NaN với mask 0 (khoảng thiếu dài; hợp lệ).
    - `interp_row=i`: dòng i của cột đầu tiên có giá trị nhưng mask 0 (điểm nội suy; hợp lệ).
    """
    dir = Path(dir)
    dir.mkdir(parents=True, exist_ok=True)
    columns = [f"{s}__{c}" for s in STATIONS for c in CHANNELS]
    ts = pd.date_range(START, periods=N_STEPS, freq=f"{STEP_HOURS}h")
    rng = np.random.default_rng(0)
    values = pd.DataFrame(rng.normal(size=(N_STEPS, len(columns))), columns=columns)
    mask = pd.DataFrame(np.ones((N_STEPS, len(columns)), dtype="int32"), columns=columns)

    first = columns[0]
    if long_gap_row is not None:
        rows = list(range(long_gap_row, min(long_gap_row + 3, N_STEPS)))
        values.loc[rows, first] = np.nan
        mask.loc[rows, first] = 0
    if interp_row is not None:
        mask.loc[interp_row, first] = 0

    values.insert(0, "ts", ts)
    mask.insert(0, "ts", ts)
    if mask_drop_col:
        mask = mask.drop(columns=columns[-1])
    if drop_row is not None:
        values = values.drop(index=drop_row).reset_index(drop=True)
        mask = mask.drop(index=drop_row).reset_index(drop=True)

    values.to_parquet(dir / "wide_values.parquet", index=False)
    mask.to_parquet(dir / "wide_mask.parquet", index=False)

    end = (ts[-1]).strftime("%Y-%m-%d %H:%M")
    meta = {"scope": "vn", "countries": ["VM"], "stations": STATIONS, "channels": list(CHANNELS),
            "columns": columns, "start": START, "end": end, "step_hours": STEP_HOURS, "n_steps": N_STEPS,
            # các khóa còn lại giống `build_dataset` (Phase 4 đọc); test_tiny_export_meta_has_build_dataset_keys giữ đồng bộ
            "splits": SPLITS, "min_coverage": 0.8, "max_gap": 2,
            "rules_version": 1, "git_commit": "tiny", "stats_fallback_stations": []}
    stats = {c: {"mean": 0.0, "std": 1.0, "n": N_STEPS, "std_was_zero": False} for c in columns}
    coverage = {s: {"coverage": 1.0, "kept": True} for s in STATIONS}
    for name, obj in (("meta.json", meta), ("stats.json", stats), ("coverage.json", coverage)):
        (dir / name).write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    return dir
