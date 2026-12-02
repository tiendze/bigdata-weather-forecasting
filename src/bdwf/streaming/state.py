"""Code nhóm viết (không thuộc thuml).

State theo trạm cho job Structured Streaming (FR-SRV-3, X1): giữ tối đa `LOOKBACK` (96) mốc gần nhất của mỗi trạm
(đã z-score) và phát MỘT cửa sổ cho mỗi mốc mới nhận mà đủ 96 mốc tính tới nó. Cửa sổ trùng từng phần tử với
`bdwf.spark.windows.station_windows` (Phase 6) trên cùng chuỗi: cùng z-score (float64, (v - mean) / std,
nan_to_num(nan=0.0), float32), `t_start` = mốc đầu của đầu vào.

- `advance`: lõi thuần numpy/pandas (buffer cũ + dòng mới của MỘT trạm -> buffer mới, cửa sổ, số trùng/trễ).
- `update_station_state`: hàm cho `groupBy("station").applyInPandasWithState` (không timeout).
Không import pyspark (test chạy trên host).

Quy tắc với dòng mới (sắp ổn định theo ts): ts đã có trong buffer hoặc vừa nhận trong batch -> trùng, bỏ, đếm `n_dup`;
ts nhỏ hơn mốc cuối đã nhận (mà không có trong buffer) -> đến trễ, bỏ, đếm `n_late`; còn lại nhận.
"""
from __future__ import annotations

from typing import Iterable, Iterator

import numpy as np
import pandas as pd

from bdwf.common.channels import CHANNELS
from bdwf.common.splits import LOOKBACK

K = len(CHANNELS)
STATE_SCHEMA = "ts array<bigint>, x array<float>, n_dup bigint, n_late bigint"       # x = (<= lookback)×8 phẳng theo hàng
WINDOW_OUT_SCHEMA = ("station string, t_start timestamp, ts_last timestamp, x array<float>, sent_at double, "
                     "warmup boolean, n_dup bigint, n_late bigint")                  # n_dup/n_late: cộng dồn của trạm


def station_mean_std(stats: dict, station: str) -> tuple[np.ndarray, np.ndarray]:
    """(mean, std) float64 độ dài 8 của trạm từ stats.json ("<trạm>__<kênh>")."""
    cols = [f"{station}__{c}" for c in CHANNELS]
    return (np.array([stats[c]["mean"] for c in cols], dtype=np.float64),
            np.array([stats[c]["std"] for c in cols], dtype=np.float64))


def advance(buf_ts: np.ndarray, buf_x: np.ndarray, n_dup: int, n_late: int, new: pd.DataFrame,
            mean: np.ndarray, std: np.ndarray, lookback: int) -> tuple[np.ndarray, np.ndarray, int, int, list[dict]]:
    """Nhận các dòng `new` (ts epoch giây, 8 kênh, sent_at, warmup) của MỘT trạm vào buffer (ts int64 tăng dần,
    x float32 (n, 8) đã z-score).

    Trả (buffer ts, buffer x: tối đa `lookback` dòng cuối, n_dup, n_late, các cửa sổ). Mỗi cửa sổ là dict
    `t_start`/`ts_last` (epoch giây), `x` (float32 lookback*8 phẳng theo hàng), `sent_at`, `warmup` (của message mốc
    cuối), `n_dup`/`n_late` (cộng dồn lúc nhận mốc cuối)."""
    new = new.sort_values("ts", kind="stable")
    seen = set(buf_ts.tolist())
    last = int(buf_ts[-1]) if len(buf_ts) else None
    keep, counts = [], []
    for i, t in enumerate(new["ts"].to_numpy(dtype=np.int64).tolist()):
        if t in seen:
            n_dup += 1
        elif last is not None and t < last:
            n_late += 1
        else:
            seen.add(t)
            last = t
            keep.append(i)
            counts.append((n_dup, n_late))
    acc = new.iloc[keep]
    z = (acc[list(CHANNELS)].astype("float64").to_numpy() - mean) / std              # như station_windows
    all_ts = np.concatenate([buf_ts, acc["ts"].to_numpy(dtype=np.int64)])
    all_x = np.concatenate([buf_x, np.nan_to_num(z, nan=0.0).astype(np.float32)])
    sent_at, warmup = acc["sent_at"].to_numpy(dtype=np.float64), acc["warmup"].to_numpy(dtype=bool)
    windows = []
    for j in range(len(acc)):
        end = len(buf_ts) + j + 1
        if end >= lookback:
            windows.append({"t_start": int(all_ts[end - lookback]), "ts_last": int(all_ts[end - 1]),
                            "x": all_x[end - lookback:end].reshape(-1), "sent_at": float(sent_at[j]),
                            "warmup": bool(warmup[j]), "n_dup": counts[j][0], "n_late": counts[j][1]})
    return all_ts[-lookback:], all_x[-lookback:], n_dup, n_late, windows


def _epoch_to_datetime(values: list[int]) -> np.ndarray:
    """Epoch giây -> datetime64[ns] naive UTC (phiên Spark UTC)."""
    return np.array(values, dtype=np.int64).astype("datetime64[s]").astype("datetime64[ns]")


def windows_frame(station: str, windows: list[dict]) -> pd.DataFrame:
    """Các cửa sổ của `advance` -> DataFrame theo `WINDOW_OUT_SCHEMA` (rỗng vẫn đủ cột, đúng kiểu)."""
    def col(key, dtype):
        return np.array([w[key] for w in windows], dtype=dtype)

    return pd.DataFrame({"station": pd.Series([station] * len(windows), dtype=object),
                         "t_start": _epoch_to_datetime([w["t_start"] for w in windows]),
                         "ts_last": _epoch_to_datetime([w["ts_last"] for w in windows]),
                         "x": pd.Series([w["x"] for w in windows], dtype=object),
                         "sent_at": col("sent_at", np.float64), "warmup": col("warmup", bool),
                         "n_dup": col("n_dup", np.int64), "n_late": col("n_late", np.int64)})


def update_station_state(key: tuple, pdf_iter: Iterable[pd.DataFrame], state, *, stats: dict,
                         lookback: int = LOOKBACK) -> Iterator[pd.DataFrame]:
    """Hàm cho `applyInPandasWithState` (bọc bằng functools.partial): key = (station,), state theo `STATE_SCHEMA`.

    Gộp mọi khung pandas của trạm trong micro-batch, gọi `advance`, cập nhật state (chỉ giá trị Python thuần: state
    được pickle sang JVM) và yield MỘT DataFrame `WINDOW_OUT_SCHEMA` (có thể rỗng)."""
    station = str(key[0])
    new = pd.concat(list(pdf_iter), ignore_index=True)
    if state.exists:
        ts, x, n_dup, n_late = state.get
        buf_ts = np.asarray(ts, dtype=np.int64)
        buf_x = np.asarray(x, dtype=np.float32).reshape(-1, K)
    else:
        buf_ts, buf_x, n_dup, n_late = np.empty(0, dtype=np.int64), np.empty((0, K), dtype=np.float32), 0, 0
    mean, std = station_mean_std(stats, station)
    buf_ts, buf_x, n_dup, n_late, windows = advance(buf_ts, buf_x, int(n_dup), int(n_late), new, mean, std, lookback)
    state.update((buf_ts.tolist(), buf_x.reshape(-1).tolist(), int(n_dup), int(n_late)))
    yield windows_frame(station, windows)
