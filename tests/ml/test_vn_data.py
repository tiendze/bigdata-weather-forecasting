"""Code nhóm viết (không thuộc thuml). Test nạp tập VN và hai dataset (FR-ML-3..6).

`tiny_export` chỉ có 10 mốc từ 2010-01-01 nên split "val"/"test" rỗng; các test cửa sổ dùng "train"
(look-back 4, horizon 2 -> 5 cửa sổ).
"""
from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest
import torch

from bdwf.ml.vn_data import (StationWindowDataset, WideWindowDataset, load_vn_arrays,
                             top_stations_by_coverage)
from bdwf.ml.windows import slice_window
from tests.helpers.tiny_export import CHANNELS, make_tiny_export

GAP_ROW = 3     # long_gap_row: dòng 3..5 của cột đầu là NaN, mask 0
INTERP_ROW = 5  # interp_row: dòng 5 của cột đầu có giá trị, mask 0


@pytest.fixture
def tiny_export_with_long_gap(tmp_path):
    return make_tiny_export(tmp_path / "vn_3h_gap", long_gap_row=GAP_ROW)


@pytest.fixture
def tiny_export_with_interp(tmp_path):
    return make_tiny_export(tmp_path / "vn_3h_interp", interp_row=INTERP_ROW)


def raw_value(d, row, col):
    return float(pd.read_parquet(d / "wide_values.parquet").iloc[row, 1 + col])


def stats(d):
    return json.loads((d / "stats.json").read_text(encoding="utf-8"))


def write_cov(d, cov):
    obj = {s: {"coverage": c, "kept": True} for s, c in cov.items()}
    (d / "coverage.json").write_text(json.dumps(obj), encoding="utf-8")


def test_normalization_uses_stats_json(tiny_export):
    st = stats(tiny_export)
    col = "VMS1__temperature"
    st[col] = {"mean": 2.0, "std": 4.0, "n": 10, "std_was_zero": False}
    (tiny_export / "stats.json").write_text(json.dumps(st), encoding="utf-8")
    a = load_vn_arrays(tiny_export)
    raw = raw_value(tiny_export, row=0, col=0)
    assert a.columns[0] == col
    assert a.values[0, 0] == pytest.approx((raw - 2.0) / 4.0, rel=1e-5)
    assert a.mean[0] == 2.0 and a.std[0] == 4.0


def test_arrays_dtype_and_shape(tiny_export):
    a = load_vn_arrays(tiny_export)
    assert a.values.shape == (10, 16) and a.mask.shape == (10, 16)
    assert a.values.dtype == np.float32 and a.mask.dtype == np.float32
    assert not np.isnan(a.values).any()
    assert set(np.unique(a.mask)) <= {0.0, 1.0}
    assert a.stations == ["VMS1", "VMS2"] and a.channels == CHANNELS
    assert isinstance(a.ts, pd.DatetimeIndex) and len(a.ts) == 10


def test_long_gap_filled_zero_after_norm(tiny_export_with_long_gap):
    a = load_vn_arrays(tiny_export_with_long_gap)
    assert a.values[GAP_ROW, 0] == 0.0 and a.mask[GAP_ROW, 0] == 0.0


def test_interpolated_value_kept_with_mask_zero(tiny_export_with_interp):
    a = load_vn_arrays(tiny_export_with_interp)
    assert a.values[INTERP_ROW, 0] != 0.0 and a.mask[INTERP_ROW, 0] == 0.0


def test_wide_dataset_shapes(tiny_export):
    ds = WideWindowDataset(load_vn_arrays(tiny_export), "train", 4, 2)
    assert len(ds) == 5
    x, y, m = ds[0]
    assert x.shape == (4, 16) and y.shape == (2, 16) and m.shape == (2, 16)
    assert x.dtype == y.dtype == m.dtype == torch.float32


def test_split_without_data_is_empty(tiny_export):
    a = load_vn_arrays(tiny_export)
    for cls in (WideWindowDataset, StationWindowDataset):
        ds = cls(a, "test", 4, 2)
        assert len(ds) == 0 and len(ds.starts) == 0


def test_window_datasets_use_metadata_split_boundaries(tiny_export):
    path = tiny_export / "meta.json"
    meta = json.loads(path.read_text(encoding="utf-8"))
    ts = pd.read_parquet(tiny_export / "wide_values.parquet", columns=["ts"])["ts"]
    meta["splits"] = {name: [str(ts.iloc[a]), str(ts.iloc[b])]
                      for name, a, b in (("train", 0, 5), ("val", 6, 7), ("test", 8, 9))}
    path.write_text(json.dumps(meta), encoding="utf-8")

    arr = load_vn_arrays(tiny_export)
    for cls in (WideWindowDataset, StationWindowDataset):
        for split, starts in (("train", [0]), ("val", [2]), ("test", [4])):
            ds = cls(arr, split, lookback=4, horizon=2)
            assert ds.starts.tolist() == starts


def test_station_dataset_order_matches_wide_columns(tiny_export):
    a = load_vn_arrays(tiny_export)
    w, s = WideWindowDataset(a, "train", 4, 2), StationWindowDataset(a, "train", 4, 2)
    assert len(s) == len(w) * 2 and np.array_equal(w.starts, s.starts)
    assert torch.equal(s[1][0], w[0][0][:, 8:16])          # cửa sổ 0, trạm 1
    assert torch.equal(s[1][1], w[0][1][:, 8:16]) and torch.equal(s[1][2], w[0][2][:, 8:16])
    assert torch.equal(s[2][0], w[1][0][:, 0:8])           # cửa sổ 1, trạm 0
    assert s[0][0].shape == (4, 8) and s[0][1].shape == (2, 8) and s[0][2].shape == (2, 8)


def test_loader_window_matches_shared_rule(tiny_export):
    a = load_vn_arrays(tiny_export)
    ds = WideWindowDataset(a, "train", 4, 2)
    x, y = slice_window(a.values, int(ds.starts[0]), 4, 2)
    assert np.array_equal(ds[0][0].numpy(), x) and np.array_equal(ds[0][1].numpy(), y)
    _, mask_y = slice_window(a.mask, int(ds.starts[0]), 4, 2)
    assert np.array_equal(ds[0][2].numpy(), mask_y)


def test_station_subset(tiny_export):
    a = load_vn_arrays(tiny_export, stations=["VMS2"])
    assert a.columns == [f"VMS2__{c}" for c in CHANNELS]
    assert a.stations == ["VMS2"] and a.values.shape == (10, 8) and a.mask.shape == (10, 8)
    assert a.mean.shape == (8,) and a.std.shape == (8,)


def test_top_stations_deterministic(tmp_path):
    write_cov(tmp_path, {"B": 0.9, "A": 0.9, "C": 0.95})
    assert top_stations_by_coverage(tmp_path / "coverage.json", 2) == ["C", "A"]


def test_rank_stations_from_dict_is_the_single_ranking_rule():
    from bdwf.ml.vn_data import rank_stations
    cov = {"B": {"coverage": 0.9, "kept": True}, "A": {"coverage": 0.9, "kept": True},
           "C": {"coverage": 0.95, "kept": True}, "Z": {"coverage": 0.99, "kept": False}}
    assert rank_stations(cov) == ["C", "A", "B"]


def test_top_stations_skips_not_kept_and_caps_n(tmp_path):
    obj = {"A": {"coverage": 0.99, "kept": False}, "B": {"coverage": 0.9, "kept": True},
           "C": {"coverage": 0.8, "kept": True}}
    (tmp_path / "coverage.json").write_text(json.dumps(obj), encoding="utf-8")
    assert top_stations_by_coverage(tmp_path / "coverage.json", 5) == ["B", "C"]
