"""Code nhóm viết (không thuộc thuml).

Dashboard Streamlit cho job streaming (X1, FR-SRV-3): nhiệt độ thật vs dự báo của một trạm, latency gần nhất.
Đọc bản sao cục bộ của sink dự báo (Parquet, nhiều file part, mỗi micro-batch thêm file) trên node-1; giờ UTC, nhiệt độ °C.

Các hàm thuần (`latest_predictions`, `forecast_temperature`, `actual_temperature`, `latency_summary`) không cần streamlit
và không import pyspark nên test được trên host; streamlit chỉ import trong `main`. Chạy:
  streamlit run src/bdwf/streaming/dashboard.py -- --pred <thư mục dự báo> --grid data/vn_3h_grid \
      --stats data/vn_3h_stats.json [--n 2000] [--refresh 5]
"""
from __future__ import annotations

import argparse
import os

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from bdwf.common.channels import CHANNELS

PRED_COLUMNS = ["station", "t_start", "ts_last", "horizon", "y", "model", "run_id", "sent_at", "warmup",
                "processed_at", "n_dup", "n_late", "batch_id"]
STEP = pd.Timedelta(hours=3)  # lưới 3 giờ


def _read_parquet(path: str) -> pd.DataFrame:
    return pq.read_table(path).to_pandas()


def _naive_utc(s: pd.Series) -> pd.Series:
    """Cột thời gian -> datetime64[ns] naive, giờ UTC (nếu có múi giờ thì đổi sang UTC rồi bỏ múi giờ)."""
    s = pd.to_datetime(s)
    if s.dt.tz is not None:
        s = s.dt.tz_convert("UTC").dt.tz_localize(None)
    return s.astype("datetime64[ns]")


def _parquet_files(folder: str) -> list[str]:
    """File *.parquet trong thư mục sink (bỏ file/thư mục bắt đầu bằng "_" hoặc "."), mới nhất (mtime) trước."""
    files = []
    for root, dirs, names in os.walk(folder):
        dirs[:] = [d for d in dirs if not d.startswith(("_", "."))]
        files += [os.path.join(root, f) for f in names if f.endswith(".parquet") and not f.startswith(("_", "."))]
    return sorted(files, key=os.path.getmtime, reverse=True)


def latest_predictions(pred_path: str, n: int) -> pd.DataFrame:
    """`n` dòng dự báo mới nhất của sink cục bộ, tăng dần theo (processed_at, station); chỉ đọc đủ file mới nhất, không đọc cả thư mục.

    Chưa có file nào (dashboard mở trước khi job ghi) -> DataFrame rỗng có đủ cột `PRED_COLUMNS`."""
    parts, rows = [], 0
    for path in _parquet_files(pred_path):
        df = _read_parquet(path)
        parts.append(df)
        rows += len(df)
        if rows >= n:
            break
    if not parts:
        return pd.DataFrame({c: pd.Series(dtype=object) for c in PRED_COLUMNS})
    df = pd.concat(parts, ignore_index=True).sort_values(["processed_at", "station"], kind="stable")
    df = df.tail(n).reset_index(drop=True)
    for c in ("t_start", "ts_last"):
        df[c] = _naive_utc(df[c])
    return df[PRED_COLUMNS]


def forecast_temperature(row, stats: dict) -> pd.DataFrame:
    """Một dòng dự báo -> (target_ts, temperature_pred °C), `horizon` dòng; bước h ứng với ts_last + (h+1)*3 giờ.

    `y` phẳng (horizon, 8) ở thang z-score; lấy kênh temperature (kênh 0), khử chuẩn hóa v = z*std + mean."""
    horizon = int(row["horizon"])
    z = np.asarray(row["y"], dtype=np.float64).reshape(horizon, len(CHANNELS))[:, 0]
    st = stats[f"{row['station']}__temperature"]
    target = pd.Timestamp(row["ts_last"]) + STEP * np.arange(1, horizon + 1)
    return pd.DataFrame({"target_ts": target, "temperature_pred": z * st["std"] + st["mean"]})


def actual_temperature(grid_df: pd.DataFrame, station: str, start, end) -> pd.DataFrame:
    """Nhiệt độ thật (ts naive UTC, temperature) của trạm trong [start, end] (gồm hai đầu); giá trị thiếu giữ NaN."""
    g = grid_df[grid_df["station"] == station][["ts", "temperature"]]
    g = g.assign(ts=_naive_utc(g["ts"]))
    g = g[(g["ts"] >= pd.Timestamp(start)) & (g["ts"] <= pd.Timestamp(end))]
    return g.sort_values("ts").reset_index(drop=True)


def latency_summary(df: pd.DataFrame) -> dict:
    """Latency (processed_at - sent_at, giây) của các dòng không warm-up: dòng mới nhất (cuối `df`), trung vị, max."""
    live = df[~df["warmup"].astype(bool)]
    lat = live["processed_at"] - live["sent_at"]
    if len(lat) == 0:
        return {"n": 0, "latest_s": None, "median_s": None, "max_s": None}
    return {"n": int(len(lat)), "latest_s": float(lat.iloc[-1]), "median_s": float(lat.median()),
            "max_s": float(lat.max())}


def main() -> None:
    import streamlit as st

    ap = argparse.ArgumentParser()
    ap.add_argument("--pred", required=True, help="thư mục Parquet dự báo cục bộ (logs/stream/<run>/predictions)")
    ap.add_argument("--grid", default="data/vn_3h_grid")
    ap.add_argument("--stats", default="data/vn_3h_stats.json")
    ap.add_argument("--n", type=int, default=2000)
    ap.add_argument("--refresh", type=int, default=5)
    args = ap.parse_args()

    @st.cache_data
    def load_grid(path: str) -> pd.DataFrame:
        return pd.read_parquet(path, columns=["station", "ts", "temperature"])

    @st.cache_data
    def load_stats(path: str) -> dict:
        import json

        with open(path, encoding="utf-8") as f:
            return json.load(f)

    st.set_page_config(page_title="Dự báo thời tiết streaming", layout="wide")
    st.title("Dự báo nhiệt độ streaming (X1)")
    st.caption("Chạy trên node-1 (local, không phải cụm). Giờ UTC, nhiệt độ °C.")
    grid, stats = load_grid(args.grid), load_stats(args.stats)
    # lựa chọn cố định (không phụ thuộc n dòng mới nhất) để Streamlit không đặt lại trạm đang chọn khi làm mới
    stations = sorted(k.split("__")[0] for k in stats if k.endswith("__temperature"))

    @st.fragment(run_every=args.refresh)
    def live() -> None:
        df = latest_predictions(args.pred, args.n)
        if df.empty:
            st.info("Chưa có dự báo nào trong " + args.pred)
            return
        station = st.selectbox("Trạm", stations, key="station")
        sdf = df[df["station"] == station]
        if sdf.empty:
            st.info(f"Trạm {station} chưa có dự báo trong {len(df)} dòng mới nhất.")
            return
        newest = sdf.iloc[-1]
        fc = forecast_temperature(newest, stats).set_index("target_ts")["temperature_pred"]
        start = newest["ts_last"] - pd.Timedelta(days=2)
        actual = actual_temperature(grid, station, start, fc.index[-1]).set_index("ts")["temperature"]
        nxt = pd.Series({r["ts_last"] + STEP: forecast_temperature(r, stats)["temperature_pred"].iloc[0]
                         for _, r in sdf.iterrows() if r["ts_last"] + STEP >= start}, dtype=float)
        st.line_chart(pd.DataFrame({"nhiệt độ thật": actual, "dự báo 1 ngày (mới nhất)": fc,
                                    "dự báo 3 giờ tới (các lần gần đây)": nxt}))

        lat = latency_summary(df)
        cols = st.columns(6)
        fmt = lambda v: "-" if v is None else f"{v:.2f} s"  # noqa: E731
        cols[0].metric("Latency gần nhất", fmt(lat["latest_s"]))
        cols[1].metric(f"Latency trung vị ({args.n} dòng gần nhất)", fmt(lat["median_s"]))
        cols[2].metric(f"Latency max ({args.n} dòng gần nhất)", fmt(lat["max_s"]))
        cols[3].metric(f"Số dự báo không warm-up ({args.n} dòng gần nhất)", lat["n"])
        cols[4].metric("batch_id mới nhất", int(df["batch_id"].iloc[-1]))
        cols[5].metric("ts_last mới nhất", str(df["ts_last"].max()))
        st.dataframe(df.drop(columns=["y"]).tail(10), use_container_width=True)

    live()


if __name__ == "__main__":
    main()
