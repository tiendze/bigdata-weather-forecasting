"""Code nhóm viết (không thuộc thuml).

Quy tắc cửa sổ trượt dùng chung cho DataLoader PyTorch (huấn luyện) và Spark
(dự báo/streaming). Chỉ dùng numpy, không import torch, để Spark executor dùng lại được.
"""
from __future__ import annotations

import numpy as np


def window_starts(n_steps: int, lookback: int, horizon: int,
                  target_range: tuple[int, int]) -> np.ndarray:
    """Mọi chỉ số bắt đầu s (int64, tăng dần) của cửa sổ hợp lệ.

    Điều kiện (PD-9): s >= 0, t0 <= s + lookback và s + lookback + horizon <= t1,
    trong đó [t0, t1) là `target_range`. Đầu vào có thể nằm ở split trước, chỉ điểm đích
    phải nằm trong split. `n_steps` chỉ để đọc hiểu, không ảnh hưởng kết quả.
    """
    t0, t1 = target_range
    return np.arange(max(0, t0 - lookback), t1 - lookback - horizon + 1, dtype=np.int64)


def slice_window(values: np.ndarray, s: int, lookback: int,
                 horizon: int) -> tuple[np.ndarray, np.ndarray]:
    """Cắt cửa sổ: (values[s : s+lookback], values[s+lookback : s+lookback+horizon])."""
    return (values[s:s + lookback],
            values[s + lookback:s + lookback + horizon])
