"""Code nhóm viết (không thuộc thuml).

Hàm chấm điểm chung cho Baseline A, B và Proposed (so sánh công bằng, CLAUDE.md §3):
cùng mask, cùng z-score, cùng công thức. Chỉ dùng numpy, không import torch.
"""
from __future__ import annotations

import numpy as np

NO_PHYS_CHANNELS = ("wind_dir_sin", "wind_dir_cos")


def station_to_wide(a: np.ndarray, n_stations: int) -> np.ndarray:
    """(N·S, H, K) → (N, H, S·K). Trục đầu: cửa sổ chậm, trạm chạy nhanh nhất;
    cột wide = s*K + k (trạm là nhóm ngoài, kênh bên trong, như wide_values.parquet)."""
    ns, h, k = a.shape
    n = ns // n_stations
    return (a.reshape(n, n_stations, h, k).transpose(0, 2, 1, 3)
            .reshape(n, h, n_stations * k))


def wide_to_station(a: np.ndarray, n_stations: int) -> np.ndarray:
    """Nghịch đảo của `station_to_wide`: (N, H, S·K) → (N·S, H, K)."""
    n, h, sk = a.shape
    k = sk // n_stations
    return (a.reshape(n, h, n_stations, k).transpose(0, 2, 1, 3)
            .reshape(n * n_stations, h, k))


def score(pred: np.ndarray, target: np.ndarray, mask: np.ndarray, mean: np.ndarray,
          std: np.ndarray, columns: list[str]) -> dict:
    """Chấm điểm trên các điểm có mask > 0.

    pred/target/mask: (N, H, C) chuẩn hóa, bố cục wide; `columns` dạng "<trạm>__<kênh>".
    Trả về mse_norm, mae_norm, n_points và per_variable[kênh] gộp mọi trạm với
    mae_norm, mse_norm, mae_phys, rmse_phys (sau khi đảo z-score v·std + mean), n.
    Kênh trong NO_PHYS_CHANNELS có mae_phys = rmse_phys = None.
    """
    keep = np.asarray(mask) > 0
    # Che giá trị rác/NaN ở chỗ mask = 0 trước khi tính.
    p = np.where(keep, pred, 0.0).astype(np.float64)
    t = np.where(keep, target, 0.0).astype(np.float64)
    err = p - t
    n_points = int(keep.sum())
    denom = max(n_points, 1)
    out = {"mse_norm": float((err ** 2).sum() / denom),
           "mae_norm": float(np.abs(err).sum() / denom),
           "n_points": n_points, "per_variable": {}}

    mean = np.asarray(mean, dtype=np.float64)
    std = np.asarray(std, dtype=np.float64)
    channels = [c.rsplit("__", 1)[-1] for c in columns]
    for ch in dict.fromkeys(channels):
        idx = [i for i, c in enumerate(channels) if c == ch]
        kv = keep[:, :, idx]
        n = int(kv.sum())
        d = max(n, 1)
        e = err[:, :, idx]
        v = {"mae_norm": float(np.abs(e).sum() / d), "mse_norm": float((e ** 2).sum() / d),
             "mae_phys": None, "rmse_phys": None, "n": n}
        if ch not in NO_PHYS_CHANNELS:
            ep = (p[:, :, idx] * std[idx] + mean[idx]) - (t[:, :, idx] * std[idx] + mean[idx])
            ep = np.where(kv, ep, 0.0)
            v["mae_phys"] = float(np.abs(ep).sum() / d)
            v["rmse_phys"] = float(np.sqrt((ep ** 2).sum() / d))
        out["per_variable"][ch] = v
    return out


def score_station_subset(pred: np.ndarray, target: np.ndarray, mask: np.ndarray, mean: np.ndarray,
                         std: np.ndarray, columns: list[str], stations: list[str]) -> dict:
    """Dùng cùng nhóm trạm đích khi so các mô hình có số trạm đầu vào khác nhau."""
    column_stations = [name.split("__", 1)[0] for name in columns]
    selected = set(stations)
    if missing := selected.difference(column_stations):
        raise ValueError(f"Trạm chấm điểm không có trong đầu ra: {', '.join(sorted(missing))}")
    if not selected:
        raise ValueError("Cần ít nhất một trạm chấm điểm")
    idx = [i for i, station in enumerate(column_stations) if station in selected]
    return score(pred[..., idx], target[..., idx], mask[..., idx], mean[idx], std[idx], [columns[i] for i in idx])
