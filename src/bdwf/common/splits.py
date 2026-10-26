"""Code nhóm viết (không thuộc thuml).

Hằng số look-back, horizon, bước thời gian và chia train/val/test dùng chung cho
Baseline A, B và Proposed (so sánh công bằng, CLAUDE.md §3).
"""
from __future__ import annotations

import pandas as pd

LOOKBACK = 96
HORIZONS_VN = (8, 16, 40, 56)
HORIZONS_WEATHER = (96, 192, 336, 720)
STEP_HOURS = 3

SPLITS: dict[str, tuple[str, str]] = {
    "train": ("2010-01-01 00:00", "2021-12-31 21:00"),
    "val": ("2022-01-01 00:00", "2023-12-31 21:00"),
    "test": ("2024-01-01 00:00", "2025-12-31 21:00"),
}


def split_index_range(ts: pd.DatetimeIndex, split: str) -> tuple[int, int]:
    """Khoảng chỉ số [i0, i1) của split trong `ts`; mốc cuối của split được tính (bao gồm)."""
    start, end = SPLITS[split]
    i0 = int(ts.searchsorted(pd.Timestamp(start), side="left"))
    i1 = int(ts.searchsorted(pd.Timestamp(end), side="right"))
    return i0, i1
