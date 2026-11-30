"""Code nhóm viết (không thuộc thuml).

Test `bdwf.spark.windows` (FR-SRV-1, AD-9): cửa sổ Spark phải trùng từng phần tử với DataLoader huấn luyện
(`StationWindowDataset`) trên fixture `tiny_export`. stats.json được ghi đè bằng mean/std khác nhau theo cột để
z-score không phải phép đồng nhất.
"""
import json

import numpy as np
import pandas as pd
import pytest

from bdwf.common.splits import SPLITS
from bdwf.ml.vn_data import StationWindowDataset, load_vn_arrays
from bdwf.ml.windows import slice_window
from bdwf.spark.features import CHANNELS
from bdwf.spark.windows import WINDOW_SCHEMA, make_windows, station_windows
from tests.helpers.tiny_export import N_STEPS, STATIONS, make_tiny_export

L, H = 4, 2
K = len(CHANNELS)


def _nontrivial_stats(export_dir):
    """Ghi đè stats.json: mean/std khác nhau theo cột (mean = 0.3 * (i+1), std = 0.5 + 0.25 * i)."""
    path = export_dir / "stats.json"
    stats = json.loads(path.read_text(encoding="utf-8"))
    for i, key in enumerate(stats):
        stats[key].update(mean=0.3 * (i + 1), std=0.5 + 0.25 * i)
    path.write_text(json.dumps(stats), encoding="utf-8")
    return stats


def _grid_pdf(export_dir):
    """wide (tiny export) -> bảng dài của `grid/`: station, country, ts, 8 kênh, mask_<kênh>."""
    vals = pd.read_parquet(export_dir / "wide_values.parquet")
    msk = pd.read_parquet(export_dir / "wide_mask.parquet")
    parts = []
    for st in STATIONS:
        df = pd.DataFrame({"station": st, "country": "VM", "ts": vals["ts"]})
        for c in CHANNELS:
            df[c] = vals[f"{st}__{c}"].to_numpy()
        for c in CHANNELS:
            df[f"mask_{c}"] = msk[f"{st}__{c}"].to_numpy()
        parts.append(df)
    return pd.concat(parts, ignore_index=True)


def _grid_df(spark, tmp_path, export_dir, keep=None):
    """Ghi bảng dài thành thư mục parquet rồi đọc lại bằng Spark (như `grid/` thật). `keep`: lọc pandas trước khi ghi."""
    pdf = _grid_pdf(export_dir)
    if keep is not None:
        pdf = keep(pdf)
    grid_dir = tmp_path / "grid"
    grid_dir.mkdir()
    pdf.to_parquet(grid_dir / "grid.parquet", index=False, coerce_timestamps="us")   # Spark 3.x không đọc ns
    return spark.read.parquet(str(grid_dir))


def _collect(out):
    """Chỉ dùng trong test nhỏ: {(trạm, t_start): x}."""
    return {(r.station, pd.Timestamp(r.t_start)): np.array(r.x, dtype=np.float32) for r in out.collect()}


@pytest.mark.parametrize("variant", [{}, {"long_gap_row": 2}, {"interp_row": 3}])
def test_spark_and_loader_windows_identical(spark, tmp_path, variant):
    export = make_tiny_export(tmp_path / "export", **variant)
    stats = _nontrivial_stats(export)
    arr = load_vn_arrays(export)
    grid = _grid_df(spark, tmp_path, export)

    # split train (tiny export chỉ có 2010, không có test): Spark phải trùng StationWindowDataset từng phần tử
    out = make_windows(grid, stats, L, H, target_range=SPLITS["train"])
    assert out.schema.simpleString() == spark.createDataFrame([], WINDOW_SCHEMA).schema.simpleString()
    got = _collect(out)
    ds = StationWindowDataset(arr, "train", L, H)
    assert len(ds) == (N_STEPS - L - H + 1) * len(STATIONS) == len(got) == 10
    for k in range(len(ds)):
        i, st = divmod(k, len(STATIONS))
        key = (STATIONS[st], arr.ts[int(ds.starts[i])])
        np.testing.assert_array_equal(got[key], ds[k][0].numpy().reshape(-1))

    # target_range=None: mọi cửa sổ đủ lookback (s = 0..n-L), so với cắt trực tiếp trên mảng của loader
    got_all = _collect(make_windows(grid, stats, L, H))
    assert len(got_all) == (N_STEPS - L + 1) * len(STATIONS) == 14
    for si, st in enumerate(STATIONS):
        for s in range(N_STEPS - L + 1):
            x, _ = slice_window(arr.values[:, si * K:(si + 1) * K], s, L, H)
            np.testing.assert_array_equal(got_all[(st, arr.ts[s])], x.reshape(-1))


def test_normalisation_is_not_identity(tmp_path):
    export = make_tiny_export(tmp_path / "export")
    stats = _nontrivial_stats(export)
    pdf = _grid_pdf(export)
    out = station_windows(pdf[pdf["station"] == "VMS1"], stats, L, H)
    raw = pdf.loc[pdf["station"] == "VMS1", CHANNELS[0]].to_numpy()[:L]
    assert not np.allclose(out["x"].iloc[0][::K], raw, atol=1e-3)
    mean, std = stats["VMS1__temperature"]["mean"], stats["VMS1__temperature"]["std"]
    np.testing.assert_allclose(out["x"].iloc[0][::K], (raw - mean) / std, rtol=1e-6)


def test_long_gap_becomes_zero_and_interpolated_point_is_kept(tmp_path):
    # dòng 2..4 của VMS1__temperature là NaN (mask 0); dòng 6 có giá trị nhưng mask 0 (nội suy)
    export = make_tiny_export(tmp_path / "export", long_gap_row=2)
    stats = _nontrivial_stats(export)
    pdf = _grid_pdf(export)
    pdf = pdf[pdf["station"] == "VMS1"]
    w = station_windows(pdf, stats, L, H)
    x0 = w["x"].iloc[0].reshape(L, K)                       # cửa sổ s = 0 gồm dòng 0..3
    assert x0[2, 0] == 0.0 and x0[3, 0] == 0.0 and x0[0, 0] != 0.0 and x0[1, 0] != 0.0
    assert (x0[2, 1:] != 0.0).all()                         # kênh khác của cùng dòng không bị đụng

    export2 = make_tiny_export(tmp_path / "export2", interp_row=1)
    stats2 = _nontrivial_stats(export2)
    pdf2 = _grid_pdf(export2)
    pdf2 = pdf2[pdf2["station"] == "VMS1"]
    assert (pdf2["mask_temperature"] == 0).sum() == 1
    v = pdf2["temperature"].to_numpy()[1]
    expected = np.float32((v - stats2["VMS1__temperature"]["mean"]) / stats2["VMS1__temperature"]["std"])
    assert station_windows(pdf2, stats2, L, H)["x"].iloc[0].reshape(L, K)[1, 0] == expected != 0.0


def test_station_with_fewer_steps_than_lookback_has_no_windows(spark, tmp_path):
    export = make_tiny_export(tmp_path / "export")
    stats = _nontrivial_stats(export)
    grid = _grid_df(spark, tmp_path, export,
                    keep=lambda p: p[(p["station"] == "VMS1") | (p["ts"] < p["ts"].min() + pd.Timedelta(hours=3 * (L - 1)))])
    got = _collect(make_windows(grid, stats, L, H))
    assert {st for st, _ in got} == {"VMS1"}                 # VMS2 chỉ còn L-1 mốc
    assert len(got) == N_STEPS - L + 1
    # hàm thuần: cũng không sinh cửa sổ, kể cả khi có target_range
    pdf = _grid_pdf(export)
    short = pdf[(pdf["station"] == "VMS2")].head(L - 1)
    assert station_windows(short, stats, L, H).empty
    assert station_windows(short, stats, L, H, target_range=SPLITS["train"]).empty


@pytest.mark.parametrize("target_range, last_n, expected", [
    (SPLITS["train"], None, N_STEPS - L - H + 1),           # 5: đích nằm trong [0, n)
    (None, None, N_STEPS - L + 1),                          # 7: đủ lookback, không cần đích
    (SPLITS["train"], 2, 2),
    (None, 3, 3),
    (None, 100, N_STEPS - L + 1),                           # last_n lớn hơn số cửa sổ: giữ hết
    (("2010-01-01 06:00", "2010-01-02 00:00"), None, 4),  # đích idx 2..8 (i0 = 2, i1 = 9; mốc cuối bao gồm) -> s = max(0, 2-4)..9-4-2 = 0..3
])
def test_windows_per_station_match_formula(tmp_path, target_range, last_n, expected):
    export = make_tiny_export(tmp_path / "export")
    stats = _nontrivial_stats(export)
    pdf = _grid_pdf(export)
    for st in STATIONS:
        w = station_windows(pdf[pdf["station"] == st], stats, L, H, target_range, last_n)
        assert len(w) == expected
        assert (w["station"] == st).all() and w["t_start"].is_monotonic_increasing
        assert all(x.shape == (L * K,) and x.dtype == np.float32 for x in w["x"])


def test_last_n_keeps_largest_starts(tmp_path):
    export = make_tiny_export(tmp_path / "export")
    stats = _nontrivial_stats(export)
    pdf = _grid_pdf(export)
    pdf = pdf[pdf["station"] == "VMS1"]
    full = station_windows(pdf, stats, L, H)
    last = station_windows(pdf, stats, L, H, last_n=2)
    assert list(last["t_start"]) == list(full["t_start"].iloc[-2:])
    np.testing.assert_array_equal(np.stack(last["x"]), np.stack(full["x"].iloc[-2:]))
