"""Code nhóm viết (không thuộc thuml).

Hằng số look-back, horizon, bước thời gian và chia train/val/test dùng chung cho
Baseline A, B và Proposed (so sánh công bằng, CLAUDE.md §3).
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta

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

SplitRanges = Mapping[str, Sequence[str]]


def contiguous_splits(start: str, end: str, train_end: str, val_end: str,
                      step_hours: int) -> dict[str, tuple[str, str]]:
    """Chia một lưới UTC thành ba khoảng liền nhau, gồm cả hai đầu mỗi khoảng."""
    fmt = "%Y-%m-%d %H:%M"
    start_at, train_at, val_at, end_at = (datetime.strptime(value, fmt) for value in
                                          (start, train_end, val_end, end))
    if step_hours <= 0:
        raise ValueError("Bước lưới phải dương")
    step = timedelta(hours=step_hours)
    if not start_at <= train_at < val_at < end_at:
        raise ValueError("Cần start <= train-end < val-end < end")
    if any((point - start_at) % step for point in (train_at, val_at, end_at)):
        raise ValueError("Các mốc cuối phải nằm trên lưới tính từ start")
    return {"train": (start, train_end),
            "val": ((train_at + step).strftime(fmt), val_end),
            "test": ((val_at + step).strftime(fmt), end)}


def split_index_range(ts: pd.DatetimeIndex, split: str, ranges: SplitRanges | None = None) -> tuple[int, int]:
    """Khoảng chỉ số [i0, i1) của split trong `ts`; mốc cuối của split được tính (bao gồm)."""
    start, end = (SPLITS if ranges is None else ranges)[split]
    i0 = int(ts.searchsorted(pd.Timestamp(start), side="left"))
    i1 = int(ts.searchsorted(pd.Timestamp(end), side="right"))
    return i0, i1
