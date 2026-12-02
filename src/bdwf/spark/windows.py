"""Code nhóm viết (không thuộc thuml).

Tạo cửa sổ trượt bằng Spark cho dự báo phân tán (FR-SRV-1, AD-9). Dùng đúng quy tắc cửa sổ và cách z-score của
DataLoader huấn luyện (`bdwf.ml.windows`, `bdwf.ml.vn_data.load_vn_arrays`) để Spark và PyTorch cho cùng một
cửa sổ từng phần tử:
- `station_windows`: hàm thuần pandas/numpy cho MỘT trạm (test được không cần Spark; Phase 7 streaming dùng lại).
- `make_windows`: nối hàm đó vào `groupBy("station").applyInPandas`, không bao giờ collect dữ liệu cửa sổ về driver.

Giả định: múi giờ phiên Spark là UTC (`spark.sql.session.timeZone=UTC`), vì `ts` và `target_range` đều là giờ UTC
và pandas nhận `ts` dưới dạng naive theo múi giờ phiên.
"""
from __future__ import annotations

from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

from bdwf.common.channels import CHANNELS
from bdwf.ml.windows import slice_window, window_starts

if TYPE_CHECKING:       # pyspark chỉ cần cho kiểu: test streaming trên host import station_windows mà không có pyspark
    from pyspark.sql import DataFrame

WINDOW_SCHEMA = "station string, t_start timestamp, x array<float>"     # x = L×8 phẳng theo hàng, đã z-score, thiếu dài = 0


def station_windows(pdf: pd.DataFrame, stats: dict, lookback: int, horizon: int,
                    target_range: tuple[str, str] | None = None, last_n: int | None = None) -> pd.DataFrame:
    """Cửa sổ của MỘT trạm: DataFrame `station, t_start, x` (cột `x` là np.ndarray float32 độ dài lookback*8).

    `pdf` có cột `station` (một giá trị duy nhất), `ts` và 8 cột `CHANNELS`. Sắp theo `ts`, z-score
    (v - mean) / std theo `stats["<trạm>__<kênh>"]` bằng đúng phép tính của `load_vn_arrays` (float64, rồi
    nan_to_num(nan=0.0), rồi float32): khoảng thiếu dài (NaN) thành 0.0, điểm nội suy giữ nguyên, không nhìn mask.
    `t_start` = `ts` của mốc ĐẦU TIÊN của đầu vào. `target_range` = (đầu, cuối) "YYYY-MM-DD HH:MM" UTC, đổi sang
    chỉ số bằng searchsorted trái/phải như `split_index_range` (cuối bao gồm) rồi `window_starts`;
    None: mọi cửa sổ có đủ lookback (suy luận, không cần đích tương lai). `last_n`: chỉ n cửa sổ cuối (s lớn nhất)
    sau khi áp `target_range`. Trạm có ít hơn `lookback` mốc: không có cửa sổ.
    """
    station = str(pdf["station"].iloc[0])
    pdf = pdf.sort_values("ts")
    ts = pd.DatetimeIndex(pdf["ts"])
    if ts.tz is not None:
        ts = ts.tz_convert("UTC").tz_localize(None)
    n = len(ts)

    cols = [f"{station}__{c}" for c in CHANNELS]
    mean = np.array([stats[c]["mean"] for c in cols], dtype=np.float64)
    std = np.array([stats[c]["std"] for c in cols], dtype=np.float64)
    z = (pdf[list(CHANNELS)].to_numpy(dtype=np.float64) - mean) / std
    values = np.nan_to_num(z, nan=0.0).astype(np.float32)

    if target_range is None:
        idx_range = (0, n + horizon)
    else:
        start, end = target_range
        idx_range = (int(ts.searchsorted(pd.Timestamp(start), side="left")),
                     int(ts.searchsorted(pd.Timestamp(end), side="right")))
    starts = window_starts(n, lookback, horizon, idx_range) if n >= lookback else np.empty(0, dtype=np.int64)
    if last_n is not None:
        starts = starts[max(0, len(starts) - last_n):] if last_n > 0 else starts[:0]

    xs = [slice_window(values, int(s), lookback, horizon)[0].reshape(-1) for s in starts]
    return pd.DataFrame({"station": [station] * len(starts),
                         "t_start": ts[starts].to_numpy() if len(starts) else np.array([], dtype="datetime64[ns]"),
                         "x": pd.Series(xs, dtype=object)})


def make_windows(df_grid: DataFrame, stats: dict, lookback: int, horizon: int,
                 target_range: tuple[str, str] | None = None, last_n: int | None = None) -> DataFrame:
    """Cửa sổ của mọi trạm trong `df_grid` (cột `station, ts`, 8 `CHANNELS`) theo `WINDOW_SCHEMA`.

    Mỗi trạm được xử lý độc lập trên executor bằng `station_windows`; `stats` (dict từ stats.json) được đóng gói
    cùng hàm. Xem `station_windows` về ý nghĩa `target_range` và `last_n`.
    """
    def per_station(pdf: pd.DataFrame) -> pd.DataFrame:
        return station_windows(pdf, stats, lookback, horizon, target_range, last_n)

    return df_grid.select("station", "ts", *CHANNELS).groupBy("station").applyInPandas(per_station, schema=WINDOW_SCHEMA)
