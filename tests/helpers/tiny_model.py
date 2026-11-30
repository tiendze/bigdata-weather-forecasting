"""Code nhóm viết (không thuộc thuml).

Helper test dùng chung cho `tests/spark/test_predict.py` và `tests/experiments/test_e5_single.py` (FR-SRV-1, E5):
export THẬT một DLinear nhỏ bằng `bdwf.ml.export.export_checkpoint` và dựng cửa sổ giả đúng `WINDOW_SCHEMA`.
Không import pyspark ở mức module (`windows_df` import `WINDOW_SCHEMA` khi gọi) nên chạy được trên host không có Spark.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import torch

from bdwf.ml.export import export_checkpoint
from bdwf.ml.models import build_model, load_config
from tests.helpers.tiny_export import CHANNELS, STATIONS

K = len(CHANNELS)
HP = load_config()["dlinear"]["params"]


def make_model_dir(path, lookback, horizon, data_meta_commit="tiny", seed=0):
    """Export thật một DLinear nhỏ (vai trò A, mọi trạm dùng chung trọng số) vào `path`; trả về path."""
    torch.manual_seed(seed)
    model = build_model("dlinear", K, lookback, horizon, HP).eval()
    meta = {"model": "dlinear", "role": "A", "n_channels": K, "lookback": lookback, "horizon": horizon,
            "hparams": HP, "channels": list(CHANNELS), "stations": list(STATIONS),
            "columns": [f"{s}__{c}" for s in STATIONS for c in CHANNELS],
            "mean": [0.0] * K, "std": [1.0] * K, "data_meta_commit": data_meta_commit, "seed": seed}
    export_checkpoint(model, meta, path, torch.randn(2, lookback, K))
    return path


def windows_pdf(n, lookback, seed=0, offset=0):
    """n cửa sổ giả: station S0..S2, t_start duy nhất (offset + i) * 3 giờ, x ngẫu nhiên float32 độ dài lookback*K."""
    rng = np.random.default_rng(seed)
    idx = np.arange(offset, offset + n)
    return pd.DataFrame({
        "station": [f"S{i % 3}" for i in idx],
        "t_start": pd.Timestamp("2020-01-01") + pd.to_timedelta(idx * 3, unit="h"),
        "x": pd.Series(list(rng.normal(size=(n, lookback * K)).astype(np.float32)), dtype=object)})


def windows_df(spark, pdf):
    """pandas -> DataFrame Spark theo WINDOW_SCHEMA (createDataFrame không nhận np.float32 nên đổi x sang list float)."""
    from bdwf.spark.windows import WINDOW_SCHEMA

    rows = [(s, t.to_pydatetime(), x.tolist()) for s, t, x in zip(pdf["station"], pdf["t_start"], pdf["x"])]
    return spark.createDataFrame(rows, WINDOW_SCHEMA)
