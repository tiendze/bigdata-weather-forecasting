"""Code nhóm viết (không thuộc thuml).

Job dự báo phân tán (FR-SRV-1, FR-ML-9): đọc `<features>/grid` + `stats.json` + `meta.json`, dựng cửa sổ bằng Spark
(`bdwf.spark.windows.make_windows`), chạy model TorchScript trên executor bằng `mapInPandas`
(`bdwf.spark.predict.predict_windows`) và ghi Parquet `PRED_SCHEMA` (z-score, một dòng mỗi cửa sổ) vào `--out`
với dfs.replication=1 (/predictions nhân bản 1). Lookback/horizon lấy từ `config.json` của model.

`--model` PHẢI là `hdfs://…` khi master là cụm (Spark 3.5 không addFile thư mục cục bộ ở chế độ không phải local).
`--stations N`: N trạm đầu của meta.json["stations"] (đã sắp theo tên); bỏ trống = tất cả. `--split`: tập đích của
cửa sổ (mặc định test; none = mọi cửa sổ đủ lookback). `--last-n`: chỉ n cửa sổ cuối mỗi trạm.

`--compare-npz` (đường dẫn cục bộ của driver, `test_preds.npz` Phase 4, bố cục (N, H, S*K) theo `window_starts` của
split đang dùng): kiểm `meta.json` git_commit == config data_meta_commit và các trạm có trong config["stations"]
TRƯỚC khi chạy, rồi so một mẫu NHỎ đã lọc (cửa sổ đầu/giữa/cuối của tối đa 3 trạm, collect <= 9 dòng) với npz.
Dung sai 1e-4 (GPU so với CPU, như scripts/check_checkpoints.py). Chạy trong container tools:

    spark-submit --master spark://localhost:7077 --py-files /workspace/dist/bdwf.zip \
        --conf spark.hadoop.dfs.replication=1 /workspace/src/bdwf/spark/jobs/predict_job.py \
        --features hdfs:///features/vn_3h --model hdfs:///models/A_h8_l96 --out hdfs:///predictions/A_h8_l96_vn_test \
        --compare-npz checkpoints/A_h8_l96/test_preds.npz
"""
from __future__ import annotations

import argparse
import json
import sys

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bdwf.common.results import write_result
from bdwf.common.splits import SPLITS, split_index_range
from bdwf.common.timing import Timer
from bdwf.ml.windows import window_starts
from bdwf.spark.features import CHANNELS
from bdwf.spark.predict import predict_windows
from bdwf.spark.session import get_spark
from bdwf.spark.windows import make_windows

TOLERANCE_ABS = 1e-4          # GPU (Phase 4) so với CPU TorchScript; cùng giá trị với scripts/check_checkpoints.py


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Dự báo phân tán bằng Spark mapInPandas + TorchScript")
    p.add_argument("--features", required=True, help="ví dụ hdfs:///features/vn_3h (có grid/, stats.json, meta.json)")
    p.add_argument("--model", required=True, help="thư mục model.ts + config.json, ví dụ hdfs:///models/A_h8_l96")
    p.add_argument("--out", required=True, help="ví dụ hdfs:///predictions/A_h8_l96_vn_test")
    p.add_argument("--stations", type=int, default=None, help="chỉ N trạm đầu của meta.json; bỏ trống = tất cả")
    p.add_argument("--batch-size", type=int, default=256)
    p.add_argument("--split", choices=["train", "val", "test", "none"], default="test",
                   help="tập đích của cửa sổ; none = mọi cửa sổ đủ lookback")
    p.add_argument("--last-n", type=int, default=None, help="chỉ n cửa sổ cuối của mỗi trạm")
    p.add_argument("--compare-npz", default=None, help="test_preds.npz cục bộ của driver để đối chiếu một mẫu")
    return p.parse_args(argv)


def read_json(spark: SparkSession, path: str) -> dict:
    """Đọc một file JSON nhỏ (HDFS/file) về driver; resolve đường dẫn như Spark."""
    return json.loads(spark.read.text(path, wholetext=True).first()[0])


def meta_time_axis(meta: dict) -> pd.DatetimeIndex:
    """Trục thời gian của tập đặc trưng từ meta.json (start, step_hours, n_steps), UTC naive."""
    ts = pd.date_range(meta["start"], periods=int(meta["n_steps"]), freq=f"{int(meta['step_hours'])}h")
    if ts[-1] != pd.Timestamp(meta["end"]):
        raise ValueError(f"meta.json không nhất quán: start/step/n_steps cho mốc cuối {ts[-1]}, end = {meta['end']}")
    return ts


def pick_sample(ts_axis: pd.DatetimeIndex, starts: np.ndarray, stations: list[str]) -> tuple[list[str], list[int]]:
    """Mẫu đối chiếu: (tối đa 3 trạm: đầu/giữa/cuối, epoch giây của t_start cửa sổ đầu/giữa/cuối). Không collect gì."""
    if len(starts) == 0:
        raise ValueError("không có cửa sổ nào trong split để đối chiếu")
    st_idx = sorted({0, len(stations) // 2, len(stations) - 1})
    w_idx = sorted({0, len(starts) // 2, len(starts) - 1})
    return [stations[i] for i in st_idx], [int(ts_axis[starts[i]].value // 10**9) for i in w_idx]


def compare_sample(rows: list[tuple[str, int, list[float]]], pred: np.ndarray, cfg: dict, ts_axis: pd.DatetimeIndex,
                   split: str) -> dict:
    """So mẫu `rows` = [(trạm, epoch giây của t_start, y phẳng H*K)] với npz `pred` (N, H, S*K).

    t_start -> chỉ số mốc s trên `ts_axis` -> chỉ số cửa sổ i = vị trí của s trong `window_starts(split)`;
    trạm -> st = vị trí trong cfg["stations"]; so y.reshape(H, K) với pred[i, :, st*K:(st+1)*K].
    """
    if not rows:
        raise ValueError("mẫu đối chiếu rỗng: không dòng dự báo nào khớp cửa sổ đã chọn")
    horizon, k, lookback = int(cfg["horizon"]), int(cfg["n_channels"]), int(cfg["lookback"])
    starts = window_starts(len(ts_axis), lookback, horizon, split_index_range(ts_axis, split))
    diffs = []
    for station, epoch, y in rows:
        s = ts_axis.get_loc(pd.Timestamp(epoch, unit="s"))
        i = int(np.searchsorted(starts, s))
        if i >= len(starts) or starts[i] != s:
            raise ValueError(f"t_start {pd.Timestamp(epoch, unit='s')} không phải cửa sổ của split {split!r}")
        st = list(cfg["stations"]).index(station)
        ref = pred[i, :, st * k:(st + 1) * k]
        diffs.append(float(np.abs(np.asarray(y, dtype=np.float64).reshape(horizon, k) - ref).max()))
    worst = max(diffs)
    return {"n_compared": len(rows), "max_abs_diff": worst, "tolerance": TOLERANCE_ABS, "passed": worst <= TOLERANCE_ABS}


def prepare_compare(a: argparse.Namespace, meta: dict, cfg: dict, stations: list[str]) -> dict:
    """Kiểm trước khi chạy (fail sớm, chưa suy luận gì): split/last-n, commit dữ liệu, trạm, hình dạng npz."""
    if a.split == "none" or a.last_n is not None:
        raise ValueError("--compare-npz cần --split train|val|test (khớp bố cục npz) và không dùng cùng --last-n")
    if meta.get("git_commit") != cfg.get("data_meta_commit"):
        raise ValueError(f"commit dữ liệu không khớp: meta.json git_commit = {meta.get('git_commit')!r}, "
                         f"config.json data_meta_commit = {cfg.get('data_meta_commit')!r} (model huấn luyện trên bản dữ liệu khác)")
    cfg_stations = cfg.get("stations")
    if not cfg_stations:
        raise ValueError("config.json không có 'stations' (npz bố cục trạm x kênh chỉ dành cho model A/B)")
    unknown = [s for s in stations if s not in cfg_stations]
    if unknown:
        raise ValueError(f"trạm không có trong config.json['stations']: {unknown}")
    ts_axis = meta_time_axis(meta)
    horizon, k, lookback = int(cfg["horizon"]), int(cfg["n_channels"]), int(cfg["lookback"])
    starts = window_starts(len(ts_axis), lookback, horizon, split_index_range(ts_axis, a.split))
    pred = np.load(a.compare_npz)["pred"]
    want = (len(starts), horizon, len(cfg_stations) * k)
    if pred.shape != want:
        raise ValueError(f"npz 'pred' có hình {pred.shape}, cần {want} = (số cửa sổ {a.split}, horizon, số trạm * kênh)")
    return {"ts_axis": ts_axis, "starts": starts, "pred": pred}


def run_compare(spark: SparkSession, out: str, stations: list[str], cfg: dict, split: str, ctx: dict) -> dict:
    """Lọc một mẫu nhỏ từ Parquet đã ghi (không collect cả bảng), rồi `compare_sample`. t_start so bằng epoch giây."""
    sel_stations, epochs = pick_sample(ctx["ts_axis"], ctx["starts"], stations)
    sample = (spark.read.parquet(out)
              .filter(F.col("station").isin(sel_stations) & F.col("t_start").cast("long").isin(epochs))
              .select("station", F.col("t_start").cast("long").alias("t"), "y").collect())   # <= 9 dòng
    if len(sample) != len(sel_stations) * len(epochs):
        raise ValueError(f"mẫu đối chiếu thiếu cửa sổ: cần {len(sel_stations) * len(epochs)}, có {len(sample)}")
    return compare_sample([(r.station, r.t, list(r.y)) for r in sample], ctx["pred"], cfg, ctx["ts_axis"], split)


def main(argv: list[str] | None = None) -> dict:
    a = parse_args(argv)
    spark = get_spark("p6_predict")
    spark.conf.set("spark.sql.session.timeZone", "UTC")                 # ts/t_start là UTC; windows.py và compare giả định UTC
    feat, model = a.features.rstrip("/"), a.model.rstrip("/")
    meta, stats = read_json(spark, f"{feat}/meta.json"), read_json(spark, f"{feat}/stats.json")
    cfg = read_json(spark, f"{model}/config.json")
    lookback, horizon = int(cfg["lookback"]), int(cfg["horizon"])
    stations = list(meta["stations"])[:a.stations] if a.stations else list(meta["stations"])
    ctx = prepare_compare(a, meta, cfg, stations) if a.compare_npz else None

    target = None if a.split == "none" else SPLITS[a.split]
    spark._jsc.hadoopConfiguration().set("dfs.replication", "1")        # /predictions: nhân bản 1 (kế hoạch tổng)
    grid = spark.read.parquet(f"{feat}/grid").filter(F.col("station").isin(stations))
    preds = predict_windows(make_windows(grid, stats, lookback, horizon, target, a.last_n), a.model, a.batch_size)
    with Timer() as t:                                                   # đúng MỘT action: dựng cửa sổ + dự báo + ghi
        preds.write.mode("overwrite").parquet(a.out)
    n_windows = spark.read.parquet(a.out).count()

    sc = spark.sparkContext
    conf = sc.getConf()
    config = {"features": a.features, "model": a.model, "out": a.out, "stations": len(stations),
              "batch_size": a.batch_size, "split": a.split, "last_n": a.last_n, "compare_npz": a.compare_npz,
              "run_id": model.rsplit("/", 1)[-1], "model_name": cfg["model"], "role": cfg.get("role"),
              "lookback": lookback, "horizon": horizon, "channels": list(CHANNELS),
              "data_meta_commit": cfg.get("data_meta_commit"), "spark_master": sc.master,
              "spark_task_cpus": conf.get("spark.task.cpus", "1"),
              "spark_executor_cores": conf.get("spark.executor.cores", None),
              "spark_executor_instances": conf.get("spark.executor.instances", None),
              "spark_cores_max": conf.get("spark.cores.max", None),
              "default_parallelism": sc.defaultParallelism, "dfs_replication": "1",
              "session_timezone": spark.conf.get("spark.sql.session.timeZone")}
    metrics = {"n_windows": n_windows, "n_stations": len(stations), "seconds": t.seconds,
               "windows_per_s": n_windows / t.seconds, "out_path": a.out}
    if ctx is not None:
        metrics["compare"] = run_compare(spark, a.out, stations, cfg, a.split, ctx)
    path = write_result("predict", config, metrics)
    print(f"đã ghi {path}")
    return metrics


if __name__ == "__main__":
    m = main()
    if "compare" in m and not m["compare"]["passed"]:
        sys.exit(1)
