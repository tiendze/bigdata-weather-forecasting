"""Code nhóm viết (không thuộc thuml).

Tóm tắt các lần lặp thí nghiệm: lần đầu ghi riêng, báo trung bình ± độ lệch chuẩn
của các lần đo còn lại.
"""
from __future__ import annotations

import statistics


def summarize_runs(values: list[float]) -> dict:
    if len(values) < 4:
        raise ValueError("cần ít nhất 4 giá trị: 1 lần đầu + >= 3 lần đo")
    measured = values[1:]
    return {
        "first_run": values[0],
        "mean": statistics.mean(measured),
        "std": statistics.stdev(measured),
        "n_measured": len(measured),
    }
