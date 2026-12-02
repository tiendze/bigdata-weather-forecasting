"""Code nhóm viết (không thuộc thuml).

Test các hàm đọc/biến đổi dữ liệu của dashboard streaming (FR-SRV-3): đọc phần cuối sink Parquet, khử chuẩn hóa nhiệt độ,
nhiệt độ thật từ lưới, tóm tắt latency. Chạy trên host không có streamlit/pyspark: Parquet giả ghi bằng pyarrow.
"""
import os

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from bdwf.common.channels import CHANNELS
from bdwf.streaming import dashboard
from bdwf.streaming.dashboard import (PRED_COLUMNS, actual_temperature, forecast_temperature, latency_summary,
                                      latest_predictions)

H = 8
C = len(CHANNELS)


def pred_rows(station, k, base_proc, n_rows, horizon=H, warmup=False, ts0="2024-01-01 00:00"):
    """n_rows dòng dự báo của một trạm; processed_at = base_proc + i, y[h, 0] = h (kênh 0), kênh khác = 9."""
    rows = []
    for i in range(n_rows):
        y = np.full((horizon, C), 9.0, dtype=np.float32)
        y[:, 0] = np.arange(horizon)
        ts_last = pd.Timestamp(ts0) + pd.Timedelta(hours=3 * (k + i))
        rows.append({"station": station, "t_start": ts_last - pd.Timedelta(hours=3 * 95), "ts_last": ts_last,
                     "horizon": horizon, "y": y.ravel().tolist(), "model": "m", "run_id": "r",
                     "sent_at": base_proc + i - 2.0, "warmup": warmup, "processed_at": base_proc + i,
                     "n_dup": 0, "n_late": 0, "batch_id": k})
    return pd.DataFrame(rows)


def write_part(folder, name, df, mtime):
    path = folder / name
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), path)
    os.utime(path, (mtime, mtime))
    return path


@pytest.fixture
def sink(tmp_path):
    """3 file part, mtime tăng dần: a (cũ nhất) -> c (mới nhất); thêm _SUCCESS và _spark_metadata phải bị bỏ qua."""
    folder = tmp_path / "predictions"
    folder.mkdir()
    write_part(folder, "part-a.snappy.parquet", pred_rows("VM_A", 0, 100.0, 5), 1000)
    write_part(folder, "part-b.snappy.parquet", pred_rows("VM_B", 1, 200.0, 5), 2000)
    write_part(folder, "part-c.snappy.parquet", pred_rows("VM_A", 2, 300.0, 5), 3000)
    (folder / "_SUCCESS").write_text("")
    meta = folder / "_spark_metadata"
    meta.mkdir()
    # file parquet đặt trong thư mục "_" phải bị bỏ (nếu bị đọc sẽ có processed_at = 9999)
    write_part(meta, "0.parquet", pred_rows("VM_X", 9, 9999.0, 3), 9000)
    return folder


def test_latest_predictions_n_newest_in_order(sink):
    df = latest_predictions(str(sink), 7)
    assert list(df.columns) == PRED_COLUMNS
    assert len(df) == 7
    # 7 dòng mới nhất = 2 dòng cuối của file b (203, 204) + 5 dòng của file c
    assert df["processed_at"].tolist() == [203.0, 204.0, 300.0, 301.0, 302.0, 303.0, 304.0]
    assert df.index.tolist() == list(range(7))
    assert set(df["station"]) <= {"VM_A", "VM_B"}


def test_latest_predictions_sorted_by_processed_at_then_station(tmp_path):
    folder = tmp_path / "p"
    folder.mkdir()
    both = pd.concat([pred_rows("VM_B", 0, 100.0, 2), pred_rows("VM_A", 0, 100.0, 2)], ignore_index=True)
    write_part(folder, "part-0.parquet", both, 1000)
    df = latest_predictions(str(folder), 10)
    assert list(zip(df["processed_at"], df["station"])) == [(100.0, "VM_A"), (100.0, "VM_B"), (101.0, "VM_A"),
                                                            (101.0, "VM_B")]


def test_latest_predictions_reads_only_needed_files(sink, monkeypatch):
    read = []
    real = dashboard._read_parquet

    def spy(path):
        read.append(os.path.basename(path))
        return real(path)

    monkeypatch.setattr(dashboard, "_read_parquet", spy)
    df = latest_predictions(str(sink), 3)  # nhỏ hơn 5 dòng của file mới nhất
    assert read == ["part-c.snappy.parquet"]
    assert df["processed_at"].tolist() == [302.0, 303.0, 304.0]
    read.clear()
    latest_predictions(str(sink), 8)  # cần thêm file b, không cần a
    assert read == ["part-c.snappy.parquet", "part-b.snappy.parquet"]
    read.clear()
    assert len(latest_predictions(str(sink), 1000)) == 15  # hết file thì dừng, không đọc _spark_metadata
    assert "0.parquet" not in read


def test_latest_predictions_missing_or_empty_dir(tmp_path):
    for path in (tmp_path / "chua_co", tmp_path):
        df = latest_predictions(str(path), 10)
        assert len(df) == 0
        assert list(df.columns) == PRED_COLUMNS
    (tmp_path / "_SUCCESS").write_text("")
    assert len(latest_predictions(str(tmp_path), 10)) == 0


def test_latest_predictions_time_columns_naive_datetime(sink):
    df = latest_predictions(str(sink), 3)
    for c in ("t_start", "ts_last"):
        assert str(df[c].dtype).startswith("datetime64")
        assert df[c].dt.tz is None
    assert df["ts_last"].iloc[0] == pd.Timestamp("2024-01-01 00:00") + pd.Timedelta(hours=3 * 4)
    assert len(df["y"].iloc[0]) == H * C


def test_latest_predictions_tz_aware_converted_to_naive_utc(tmp_path):
    folder = tmp_path / "p"
    folder.mkdir()
    df = pred_rows("VM_A", 0, 100.0, 2)
    for c in ("t_start", "ts_last"):
        df[c] = df[c].dt.tz_localize("UTC")
    write_part(folder, "part-0.parquet", df, 1000)
    out = latest_predictions(str(folder), 5)
    assert out["ts_last"].dt.tz is None
    assert out["ts_last"].iloc[0] == pd.Timestamp("2024-01-01 00:00")


STATS = {"VM_A__temperature": {"mean": 25.0, "std": 4.0}, "VM_B__temperature": {"mean": 10.0, "std": 1.0}}


def test_forecast_temperature_denormalizes_channel0_only():
    row = pred_rows("VM_A", 0, 100.0, 1).iloc[0]  # z[h, 0] = h, các kênh khác = 9
    out = forecast_temperature(row, STATS)
    assert list(out.columns) == ["target_ts", "temperature_pred"]
    assert len(out) == H
    assert out["temperature_pred"].tolist() == [25.0 + 4.0 * h for h in range(H)]  # z=0 -> mean, z=1 -> mean+std
    ts_last = row["ts_last"]
    assert out["target_ts"].tolist() == [ts_last + pd.Timedelta(hours=3 * (h + 1)) for h in range(H)]


def test_forecast_temperature_uses_station_stats_and_horizon():
    row = pred_rows("VM_B", 0, 100.0, 1, horizon=4).iloc[0]
    out = forecast_temperature(row, STATS)
    assert len(out) == 4
    assert out["temperature_pred"].tolist() == [10.0 + h for h in range(4)]


def make_grid(tz="UTC"):
    ts = pd.date_range("2024-01-01 00:00", periods=6, freq="3h", tz=tz)
    a = pd.DataFrame({"station": "VM_A", "ts": ts, "temperature": [20.0, np.nan, 22.0, 23.0, 24.0, 25.0]})
    b = pd.DataFrame({"station": "VM_B", "ts": ts, "temperature": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]})
    return pd.concat([b, a], ignore_index=True)


@pytest.mark.parametrize("tz", ["UTC", None])
def test_actual_temperature_inclusive_station_filter_keeps_nan(tz):
    out = actual_temperature(make_grid(tz), "VM_A", pd.Timestamp("2024-01-01 00:00"), pd.Timestamp("2024-01-01 09:00"))
    assert list(out.columns) == ["ts", "temperature"]
    assert out["ts"].tolist() == list(pd.date_range("2024-01-01 00:00", periods=4, freq="3h"))
    assert out["ts"].dt.tz is None
    assert out["temperature"].isna().tolist() == [False, True, False, False]  # NaN giữ nguyên, không nội suy
    assert out["temperature"].dropna().tolist() == [20.0, 22.0, 23.0]


def test_actual_temperature_no_rows():
    out = actual_temperature(make_grid(), "VM_Z", pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02"))
    assert len(out) == 0
    assert list(out.columns) == ["ts", "temperature"]


def test_latency_summary_skips_warmup():
    df = pd.concat([pred_rows("VM_A", 0, 100.0, 1, warmup=True),
                    pred_rows("VM_A", 1, 200.0, 1),  # latency 2.0
                    pred_rows("VM_B", 2, 300.0, 1)], ignore_index=True)
    df.loc[1, "sent_at"] = 200.0 - 1.0  # latency 1.0
    df.loc[2, "sent_at"] = 300.0 - 5.0  # latency 5.0 (dòng mới nhất)
    df.loc[0, "sent_at"] = 100.0 - 99.0  # warm-up: phải bị bỏ dù latency lớn
    s = latency_summary(df)
    assert s == {"n": 2, "latest_s": 5.0, "median_s": 3.0, "max_s": 5.0}


def test_latency_summary_empty():
    empty = {"n": 0, "latest_s": None, "median_s": None, "max_s": None}
    assert latency_summary(latest_predictions("khong/co/thu/muc", 5)) == empty
    assert latency_summary(pred_rows("VM_A", 0, 100.0, 2, warmup=True)) == empty
