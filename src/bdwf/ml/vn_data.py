"""Code nhóm viết (không thuộc thuml).

Nạp tập Việt Nam 3 giờ (`data/vn_3h/`, FR-PRO-5) và hai Dataset PyTorch dùng chung quy tắc cửa sổ
`bdwf.ml.windows` (FR-ML-3..6):
- `WideWindowDataset`: một mẫu = một cửa sổ, mọi trạm x kênh (Proposed, token = trạm x biến).
- `StationWindowDataset`: một mẫu = (cửa sổ, trạm) (Baseline A, B).

Bố cục cột là trạm-chính (station-major), giống `meta["columns"]` và `wide_values.parquet`:
cột = s*K + k, tên "<trạm>__<kênh>".
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
import torch
from torch.utils.data import Dataset

from bdwf.common.splits import SplitRanges, split_index_range
from bdwf.ml.windows import slice_window, window_starts


@dataclass
class VNArrays:
    values: np.ndarray      # (T, C) float32, đã z-score, thiếu dài -> 0.0, giá trị nội suy giữ nguyên
    mask: np.ndarray        # (T, C) float32 thuộc {0, 1}
    ts: pd.DatetimeIndex
    columns: list[str]
    stations: list[str]
    channels: list[str]
    mean: np.ndarray        # (C,) theo stats.json
    std: np.ndarray         # (C,) theo stats.json (Phase 3 đã đặt std = 1.0 khi std gốc bằng 0)
    splits: SplitRanges | None = None  # mốc đích từ meta.json, nếu có


def load_vn_arrays(data_dir: str | Path, stations: list[str] | None = None) -> VNArrays:
    """Đọc `wide_values.parquet`, `wide_mask.parquet`, `stats.json`, `meta.json` trong `data_dir`.

    Chuẩn hóa (v - mean) / std theo `stats.json` rồi mới `nan_to_num(nan=0.0)`: khoảng thiếu dài
    (NaN, mask 0) thành 0.0 (= trung bình train), điểm nội suy (có giá trị, mask 0) giữ nguyên.
    `stations` khác None: chỉ giữ cột của các trạm đó (giữ thứ tự trong `meta["stations"]`).
    """
    d = Path(data_dir)
    meta = json.loads((d / "meta.json").read_text(encoding="utf-8"))
    stats = json.loads((d / "stats.json").read_text(encoding="utf-8"))
    columns: list[str] = list(meta["columns"])
    kept_stations: list[str] = list(meta["stations"])
    if stations is not None:
        unknown = sorted(set(stations) - set(kept_stations))
        if unknown:
            raise ValueError(f"trạm không có trong meta.json: {unknown}")
        kept_stations = [s for s in kept_stations if s in set(stations)]
        columns = [c for c in columns if c.split("__", 1)[0] in set(kept_stations)]

    vals = pd.read_parquet(d / "wide_values.parquet", columns=["ts", *columns])
    msk = pd.read_parquet(d / "wide_mask.parquet", columns=["ts", *columns])
    ts = pd.DatetimeIndex(vals["ts"])
    if not ts.equals(pd.DatetimeIndex(msk["ts"])):
        raise ValueError("ts của wide_values và wide_mask không khớp")

    mean = np.array([stats[c]["mean"] for c in columns], dtype=np.float64)
    std = np.array([stats[c]["std"] for c in columns], dtype=np.float64)
    z = (vals[columns].to_numpy(dtype=np.float64) - mean) / std
    return VNArrays(
        values=np.nan_to_num(z, nan=0.0).astype(np.float32),
        mask=msk[columns].to_numpy(dtype=np.float32),
        ts=ts, columns=columns, stations=kept_stations, channels=list(meta["channels"]),
        mean=mean.astype(np.float32), std=std.astype(np.float32), splits=meta.get("splits"))


def rank_stations(cov: dict) -> list[str]:
    """Mọi trạm có `kept` = true của `coverage.json` (đã đọc thành dict), coverage giảm dần, bằng nhau thì theo tên tăng dần."""
    kept = [(s, v["coverage"]) for s, v in cov.items() if v["kept"]]
    kept.sort(key=lambda t: (-t[1], t[0]))
    return [s for s, _ in kept]


def top_stations_by_coverage(coverage_json: Path, n: int) -> list[str]:
    """`n` trạm đầu của `rank_stations` (kept, coverage giảm dần, bằng nhau thì theo tên tăng dần)."""
    return rank_stations(json.loads(Path(coverage_json).read_text(encoding="utf-8")))[:n]


class WideWindowDataset(Dataset):
    """Proposed: mẫu i = cửa sổ starts[i], x (L, C), y (H, C), m (H, C), float32."""

    def __init__(self, arr: VNArrays, split: str, lookback: int, horizon: int):
        self.arr, self.lookback, self.horizon = arr, lookback, horizon
        self.starts = window_starts(len(arr.ts), lookback, horizon, split_index_range(arr.ts, split, arr.splits))

    def __len__(self) -> int:
        return len(self.starts)

    def __getitem__(self, i):
        s = int(self.starts[i])
        x, y = slice_window(self.arr.values, s, self.lookback, self.horizon)
        _, m = slice_window(self.arr.mask, s, self.lookback, self.horizon)
        return tuple(torch.from_numpy(np.array(a, dtype=np.float32)) for a in (x, y, m))


class StationWindowDataset(Dataset):
    """Baseline A, B: mẫu k = (cửa sổ k // S, trạm k % S), x (L, K), y (H, K), m (H, K)."""

    def __init__(self, arr: VNArrays, split: str, lookback: int, horizon: int):
        self.arr, self.lookback, self.horizon = arr, lookback, horizon
        self.n_stations = len(arr.stations)
        self.n_channels = len(arr.channels)
        self.starts = window_starts(len(arr.ts), lookback, horizon, split_index_range(arr.ts, split, arr.splits))

    def __len__(self) -> int:
        return len(self.starts) * self.n_stations

    def __getitem__(self, k):
        i, st = divmod(int(k), self.n_stations)
        s = int(self.starts[i])
        c0, c1 = st * self.n_channels, (st + 1) * self.n_channels
        x, y = slice_window(self.arr.values[:, c0:c1], s, self.lookback, self.horizon)
        _, m = slice_window(self.arr.mask[:, c0:c1], s, self.lookback, self.horizon)
        return tuple(torch.from_numpy(np.array(a, dtype=np.float32)) for a in (x, y, m))
