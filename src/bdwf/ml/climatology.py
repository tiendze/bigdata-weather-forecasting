"""Baseline Climatology trên tập Việt Nam, dùng trung bình train theo lịch UTC."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

from bdwf.common.results import write_result
from bdwf.common.splits import HORIZONS_VN, LOOKBACK, SPLITS, STEP_HOURS, split_index_range
from bdwf.ml.evaluate import score
from bdwf.ml.windows import window_starts

if TYPE_CHECKING:
    from bdwf.ml.vn_data import VNArrays


def fit_climatology(ts: pd.DatetimeIndex, values: np.ndarray, mask: np.ndarray) -> np.ndarray:
    """Trung bình tháng × giờ UTC × cột trạm/kênh, chỉ dùng quan trắc train có mask."""
    if ts.tz is not None:
        ts = ts.tz_convert("UTC")
    month_hour = (ts.month.to_numpy() - 1, ts.hour.to_numpy())
    observed = mask > 0
    shape = (12, 24, values.shape[1])
    totals = np.zeros(shape, dtype=np.float64)
    counts = np.zeros(shape, dtype=np.int64)
    np.add.at(totals, month_hour, np.where(observed, values, 0.0))
    np.add.at(counts, month_hour, observed)

    hourly_totals, hourly_counts = totals.sum(axis=0), counts.sum(axis=0)
    column_counts = hourly_counts.sum(axis=0)
    if np.any(column_counts == 0):
        raise ValueError("Có cột trạm/kênh thiếu toàn bộ quan trắc trong tập train")
    column_means = hourly_totals.sum(axis=0) / column_counts
    # Ô thiếu dùng trung bình cùng giờ qua các tháng, rồi trung bình toàn train của cột.
    hourly_means = np.divide(hourly_totals, hourly_counts,
                             out=np.broadcast_to(column_means, hourly_totals.shape).copy(), where=hourly_counts > 0)
    return np.divide(totals, counts, out=np.broadcast_to(hourly_means, shape).copy(), where=counts > 0)


def _merge_scores(parts: list[dict], count_key: str, keys: tuple[str, ...]) -> dict:
    count = sum(part[count_key] for part in parts)
    merged = {count_key: count}
    for key in keys:
        if parts[0][key] is None:
            merged[key] = None
        elif key == "rmse_phys":
            merged[key] = (sum(part[key] ** 2 * part[count_key] for part in parts) / max(count, 1)) ** 0.5
        else:
            merged[key] = sum(part[key] * part[count_key] for part in parts) / max(count, 1)
    return merged


def evaluate_climatology(arr: VNArrays, lookback: int = LOOKBACK, horizons: tuple[int, ...] = HORIZONS_VN,
                         *, batch_windows: int = 128) -> dict[int, dict]:
    """Chấm cùng cửa sổ test, mask và công thức của các mô hình Việt Nam."""
    if min(lookback, batch_windows) < 1 or any(horizon < 1 for horizon in horizons):
        raise ValueError("Look-back, horizon và số cửa sổ mỗi lô phải dương")
    ts = arr.ts if arr.ts.tz is None else arr.ts.tz_convert("UTC").tz_localize(None)
    train_start, train_end = split_index_range(ts, "train", arr.splits)
    train = slice(train_start, train_end)
    climatology = fit_climatology(ts[train], arr.values[train], arr.mask[train])
    by_time = climatology[ts.month.to_numpy() - 1, ts.hour.to_numpy()]
    test = split_index_range(ts, "test", arr.splits)
    results = {}
    for horizon in horizons:
        starts = window_starts(len(ts), lookback, horizon, test)
        if not len(starts):
            raise ValueError(f"Tập test thiếu cửa sổ cho horizon {horizon}")
        offsets = lookback + np.arange(horizon)
        parts = []
        for i in range(0, len(starts), batch_windows):
            targets = starts[i:i + batch_windows, None] + offsets
            parts.append(score(by_time[targets], arr.values[targets], arr.mask[targets],
                               arr.mean, arr.std, arr.columns))
        metrics = _merge_scores(parts, "n_points", ("mse_norm", "mae_norm"))
        if not metrics["n_points"]:
            raise ValueError(f"Tập test thiếu điểm đích có quan trắc cho horizon {horizon}")
        metrics["n_windows"] = len(starts)
        metrics["per_variable"] = {
            channel: _merge_scores([part["per_variable"][channel] for part in parts], "n",
                                   ("mse_norm", "mae_norm", "mae_phys", "rmse_phys"))
            for channel in arr.channels
        }
        results[horizon] = metrics
    return results


def main(argv: list[str] | None = None) -> Path:
    parser = argparse.ArgumentParser(description="Chấm baseline Climatology trên tập Việt Nam")
    parser.add_argument("--data", type=Path, default=Path("data/vn_3h"), help="Thư mục dữ liệu Việt Nam đã xuất")
    parser.add_argument("--results-dir", type=Path, default=Path("results"))
    args = parser.parse_args(argv)

    from bdwf.ml.vn_data import load_vn_arrays

    meta = json.loads((args.data / "meta.json").read_text(encoding="utf-8"))
    if meta.get("scope") != "vn" or meta.get("step_hours") != STEP_HOURS:
        parser.error("Cần tập Việt Nam trên lưới 3 giờ")
    arr = load_vn_arrays(args.data)
    results = evaluate_climatology(arr)
    config = {"model": "Climatology", "groups": ["month", "hour_utc", "station", "channel"],
              "fallback": ["hour_utc", "train_column_mean"], "data_dir": str(args.data),
              "data_meta_commit": meta["git_commit"], "stations": arr.stations, "n_stations": len(arr.stations),
              "channels": arr.channels, "lookback": LOOKBACK, "step_hours": STEP_HOURS,
              "splits": SPLITS if arr.splits is None else arr.splits}
    path = write_result("vn_climatology", config, {"horizons": results}, out_dir=args.results_dir)
    for horizon, metrics in results.items():
        print(f'H={horizon:2d}  MSE={metrics["mse_norm"]:.6f}  MAE={metrics["mae_norm"]:.6f}  '
              f'n_points={metrics["n_points"]}')
    print(f"Đã ghi {path}")
    return path


if __name__ == "__main__":
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    main()
