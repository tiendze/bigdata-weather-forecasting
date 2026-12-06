"""Code nhóm viết (không thuộc thuml).

E5 (FR-SRV-2, G6, FR-EXP-3/4): thang số trạm x số node của dự báo phân tán. Hai phần: CHUẨN BỊ DỮ LIỆU (task 4a: `prepare`,
`fetch`) và RUNNER ĐO (task 4b: `run`, `summary`, `plot`, `attach-monitor`; mục "runner", "tóm tắt", "điểm hòa vốn", "hình" bên dưới).
Chuẩn bị dữ liệu:

- `prepare`: từ tập đặc trưng toàn cầu (`<features>/grid`, `stats.json`, `coverage.json`) dựng cửa sổ của MỘT mức
  trạm ({N trạm đầu | all}) bằng `bdwf.spark.windows.make_windows` (chỉ `last_n` cửa sổ cuối mỗi trạm), chia lại
  thành `n_files` file và ghi Parquet `WINDOW_SCHEMA` ra `<out-root>/<nodes-label>/n<N>_k<last_n>/`
  (dfs.replication=1). Mức lồng nhau: N trạm đầu của danh sách xếp theo độ phủ giảm dần rồi tên tăng dần
  (cùng quy tắc `top_stations_by_coverage`). Lookback/horizon lấy từ `config.json` của model (các model phải khớp nhau).
  Mỗi mức ghi một bản ghi `results/benchmarks/E5/prepare/*.json`. `nodes-label` (n1/n2/n3) là số node đang chạy lúc ghi: với
  nhân bản 1, khối nằm ở node của executor ghi, nên mỗi nhãn là một bản dữ liệu riêng.
- `fetch`: chép thư mục cửa sổ của một mức từ HDFS về `$BDWF_E2_DIR/e5/windows/...` cho baseline một tiến trình
  (`bdwf.experiments.e5_single`); bỏ qua file đã đủ size, từ chối thư mục trên ổ Windows (như E2).

Chạy (trong container tools, sau `bash infra/scripts/package_py.sh`):

    spark-submit --master spark://localhost:7077 --py-files /workspace/dist/bdwf.zip \
        --conf spark.hadoop.dfs.replication=1 /workspace/src/bdwf/experiments/e5_predict.py prepare \
        --features hdfs:///features/global_3h --model hdfs:///models/A_h8_l96 --model hdfs:///models/B_h8_l96 \
        --levels 100,500,all --last-n 112 --nodes-label n1
    python -m bdwf.experiments.e5_predict fetch --level 100 --nodes-label n1 --k 112

Đo (mỗi bản ghi = một (engine, model, số node, số trạm), 1 lần đầu + 3 lần đo bằng `run_repeated`; một phiên Spark / một
tiến trình Python cho cả lần gọi CLI nên chỉ mức ĐẦU của lần gọi là "lạnh": Spark tính addFile + khởi động python worker, single
tính nạp model; các lần đo sau là "ấm" và là thứ dùng cho điểm hòa vốn):

    spark-submit --master spark://localhost:7077 --py-files /workspace/dist/bdwf.zip \
        /workspace/src/bdwf/experiments/e5_predict.py run --engine spark --model A_h8_l96 --levels 100,500,all --k 112 \
        --nodes-label n3 --workers node-1,node-2,node-3 --network-label tailscale-internet --network-json results/cluster/env/network_e5_<nhãn>_<ngày>.json
    # (file đó do infra/scripts/check-network.ps1 -Out ... tạo NGAY TRƯỚC khi đo, như E3; không dùng lại file của E3)
    python -m bdwf.experiments.e5_predict run --engine single --model A_h8_l96 --levels 100,500 --k 112 --nodes-label n1 --threads 8
    python -m bdwf.experiments.e5_predict attach-monitor --monitor-dir logs/monitor/collected
    python -m bdwf.experiments.e5_predict history      # results/benchmarks/E5/history/<app>.json: executor từng app (history server :18080)
    python -m bdwf.experiments.e5_predict summary      # results/benchmarks/E5/summary.csv + break_even.json
    python -m bdwf.experiments.e5_predict plot         # results/figures/e5_throughput_<model>.png (cần matplotlib: máy host)
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import os
import socket
import sys
import textwrap
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Callable

import pandas as pd
import psutil
import pyarrow.parquet as pq
import torch

from bdwf.common.env import git_commit
from bdwf.common.results import result_directory, result_files, write_result
from bdwf.common.timing import Timer
from bdwf.experiments import e3_scaling as e3
from bdwf.experiments.e1_formats import NETWORK_WARNING, cluster_label, spark_node_config
from bdwf.experiments.e2_job import LevelFile, _fetch_one, _present, apply_packing, e2_dir_problem
from bdwf.experiments.e5_single import _parquet_files, export_windows, single_process_predict
from bdwf.experiments.runner import run_repeated
from bdwf.ml.vn_data import rank_stations

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

DEFAULT_N_FILES = 52          # 2 x 26 lõi của cụm 3 node
LEVEL_ALL = "all"
SMALL_LIST = 200              # <= 200 trạm: ghi cả danh sách vào kết quả; hơn thì chỉ đầu/cuối + sha1
DEFAULT_OUT_ROOT = "hdfs:///e5/windows"
DEFAULT_PRED_ROOT = "hdfs:///e5/predictions"
ENGINES = ("single", "spark")


# ---------- mức, trạm, cấu hình (thuần Python) ----------

def parse_level(text: str) -> int | str:
    t = str(text).strip().lower()
    if t == LEVEL_ALL:
        return LEVEL_ALL
    if not t.isdigit() or int(t) < 1:
        raise ValueError(f"mức trạm phải là số nguyên dương hoặc 'all', nhận {text!r}")
    return int(t)


def parse_levels(text: str) -> list[int | str]:
    """"100,500,all" -> [100, 500, "all"]."""
    return [parse_level(t) for t in text.split(",")]


def select_stations(ranked: list[str], level: int | str) -> list[str]:
    """Mức N -> N trạm đầu của `ranked` (lồng nhau, tất định); "all" -> tất cả trạm kept. N > số trạm kept: lỗi."""
    if level == LEVEL_ALL:
        return list(ranked)
    if level > len(ranked):
        raise ValueError(f"mức {level} vượt quá số trạm kept ({len(ranked)} trạm trong coverage.json)")
    return list(ranked[:level])


def common_lookback_horizon(configs: list[dict]) -> tuple[int, int]:
    """(lookback, horizon) chung của các config.json của model; khác nhau thì lỗi (cửa sổ dùng chung cho mọi model)."""
    if not configs:
        raise ValueError("cần ít nhất một model để lấy lookback/horizon")
    out = []
    for key in ("lookback", "horizon"):
        vals = {int(c[key]) for c in configs}
        if len(vals) != 1:
            raise ValueError(f"các model không cùng {key}: {sorted(vals)}")
        out.append(vals.pop())
    return out[0], out[1]


def filter_stats(stats: dict, stations: list[str], channels: list[str]) -> dict:
    """Chỉ các khóa `<trạm>__<kênh>` (`kênh` thuộc `channels`) của `stations` (closure của make_windows chỉ chở phần này đến executor).
    Thiếu trạm/kênh trong stats thì lỗi ngay trên driver thay vì KeyError trên executor."""
    want = {f"{s}__{c}" for s in stations for c in channels}
    missing = sorted(want - set(stats))
    if missing:
        raise ValueError(f"stats.json thiếu {len(missing)} khóa của các trạm đã chọn, vd. {missing[0]}")
    return {k: stats[k] for k in stats if k in want}


def windows_dir(out_root: str, nodes_label: str, level: int | str, last_n: int) -> str:
    """`<out_root>/<nodes_label>/n<N|all>_k<last_n>`."""
    return f"{out_root.rstrip('/')}/{nodes_label}/n{level}_k{last_n}"


def station_record(stations: list[str]) -> dict:
    """Để ghi vào kết quả: cả danh sách nếu <= 200 trạm, hơn thì đầu/cuối; luôn kèm sha1 của các tên nối bằng "\n"."""
    rec = {"n": len(stations), "sha1": hashlib.sha1("\n".join(stations).encode("utf-8")).hexdigest()}
    if len(stations) <= SMALL_LIST:
        rec["stations"] = list(stations)
    else:
        rec["first"], rec["last"] = stations[0], stations[-1]
    return rec


# ---------- prepare (Spark) ----------

def prepare(spark: SparkSession, features: str, model_dirs: list[str], levels: list[int | str], last_n: int,
            out_root: str, n_files: int = DEFAULT_N_FILES, nodes_label: str = "n1",
            results_dir: str | Path = "results") -> list[dict]:
    """Dựng và ghi cửa sổ cho từng mức trong `levels` (xem docstring module). Mọi kiểm tra (mức, cấu hình model, stats)
    chạy TRƯỚC khi ghi mức đầu tiên. Trả về, mỗi mức: {level, out, stations, n_windows, seconds, result_path}."""
    from pyspark.sql import functions as F

    from bdwf.spark.features import CHANNELS
    from bdwf.spark.jobs.predict_job import read_json
    from bdwf.spark.windows import make_windows

    spark.conf.set("spark.sql.session.timeZone", "UTC")                 # make_windows giả định UTC (như predict_job)
    feat = features.rstrip("/")
    cov, stats = read_json(spark, f"{feat}/coverage.json"), read_json(spark, f"{feat}/stats.json")
    cfgs = [read_json(spark, f"{m.rstrip('/')}/config.json") for m in model_dirs]
    lookback, horizon = common_lookback_horizon(cfgs)
    ranked = rank_stations(cov)
    plan = [(level, select_stations(ranked, level)) for level in levels]
    level_stats = {level: filter_stats(stats, st, CHANNELS) for level, st in plan}

    spark._jsc.hadoopConfiguration().set("dfs.replication", "1")        # cửa sổ E5: nhân bản 1
    out: list[dict] = []
    for level, stations in plan:
        path = windows_dir(out_root, nodes_label, level, last_n)
        grid = spark.read.parquet(f"{feat}/grid")
        if len(stations) < len(ranked):                                  # grid chỉ có trạm kept nên "all" không cần lọc
            grid = grid.filter(F.col("station").isin(stations))
        windows = make_windows(grid, level_stats[level], lookback, horizon, None, last_n).repartition(n_files)
        with Timer() as t:                                               # một action: dựng cửa sổ + chia lại + ghi
            export_windows(windows, path)
        n_windows = spark.read.parquet(path).count()                     # đếm từ footer Parquet đã ghi
        node_config = spark_node_config(spark)                           # sau job: executor đã đăng ký
        config = {"features": features, "model_dirs": list(model_dirs), "level": level, "n_stations": len(stations),
                  "station_list": station_record(stations), "last_n": last_n, "lookback": lookback,
                  "horizon": horizon, "n_files": n_files, "out": path, "nodes_label": nodes_label,
                  "spark_master": node_config["spark_master"],
                  "cluster": cluster_label(node_config["spark_master"], node_config["executors"]),
                  "executor_hosts": sorted({e["host"] for e in node_config["executors"]}),
                  "node_config": node_config, "spark_app_id": spark.sparkContext.applicationId}
        metrics = {"n_windows": n_windows, "seconds": t.seconds, "windows_per_s": n_windows / t.seconds,
                   "out_path": path}
        result = write_result("E5_prepare", config, metrics, out_dir=results_dir)
        print(f"mức {level}: {len(stations)} trạm, {n_windows} cửa sổ, {t.seconds:.1f}s -> {path} ({result})")
        out.append({"level": level, "out": path, "stations": stations, "n_windows": n_windows,
                    "seconds": t.seconds, "result_path": str(result)})
    return out


# ---------- fetch (HDFS -> thư mục cục bộ) ----------

def local_windows_dir(e2_dir: str | Path, nodes_label: str, level: int | str, last_n: int) -> Path:
    """`<e2_dir>/e5/windows/<nodes_label>/n<N|all>_k<last_n>` (bố cục giống HDFS)."""
    return Path(e2_dir) / "e5" / "windows" / nodes_label / f"n{level}_k{last_n}"


def _host_mounts() -> list[tuple[str, str]]:
    return [(m.mountpoint, m.fstype) for m in psutil.disk_partitions(all=True)] if os.name == "posix" else []


def fetch_windows(hdfs_dir: str, local_dir: str | Path, hdfs, *, mounts: list[tuple[str, str]] | None = None,
                  log: Callable[[str], None] = print) -> dict:
    """Chép các file `*.parquet` của thư mục cửa sổ HDFS về `local_dir` (chạy lại được: file đủ size thì bỏ qua;
    file local không còn trên HDFS, tức của lần ghi trước, bị xóa để baseline không đọc nhầm). Từ chối `local_dir`
    trên ổ Windows/OneDrive (ValueError, chưa đụng gì) theo `e2_dir_problem`. `hdfs` cần `list_sizes` và `get`
    (`bdwf.ingest.hdfs.HdfsCli`)."""
    posix = os.name == "posix"
    resolved = os.path.realpath(local_dir) if posix else str(local_dir)
    problem = e2_dir_problem(resolved, _host_mounts() if mounts is None else mounts)
    if problem:
        raise ValueError(f"từ chối thư mục cửa sổ cục bộ (phải nằm trên ext4 của WSL): {problem}")
    remote = {n: s for n, s in hdfs.list_sizes(hdfs_dir).items() if n.endswith(".parquet") and not n.startswith((".", "_"))}
    if not remote:
        raise ValueError(f"không có file .parquet nào trong {hdfs_dir}")
    local = Path(local_dir)
    local.mkdir(parents=True, exist_ok=True)
    stale = [p for p in local.iterdir() if p.is_file() and p.name.endswith(".parquet") and p.name not in remote]
    for p in stale:
        p.unlink()
    files = [LevelFile(n, f"{hdfs_dir.rstrip('/')}/{n}", s) for n, s in sorted(remote.items())]
    todo = [f for f in files if not _present(local / f.key, f.size_bytes)]
    failed = []
    for i, f in enumerate(todo, 1):
        err = _fetch_one(f, local / f.key, hdfs)
        if err:
            failed.append(err)
            log(f"LỖI {err}")
        if i % 20 == 0 or i == len(todo):
            log(f"{i}/{len(todo)} file, lỗi {len(failed)}")
    rep = {"n_files": len(files), "bytes": sum(remote.values()), "n_present": len(files) - len(todo),
           "n_fetched": len(todo) - len(failed), "n_failed": len(failed), "failed": failed,
           "n_removed_stale": len(stale)}
    log(f"xong {local}: tải {rep['n_fetched']}, có sẵn {rep['n_present']}, lỗi {rep['n_failed']}, xóa cũ {len(stale)}")
    return rep


# ---------- runner: một bản ghi = một (engine, model, số node, mức trạm) ----------

PACKING = e3.PACKING          # "one-file": mỗi file part là một tác vụ Spark (không để split 128 MB quyết định số tác vụ)
MEASUREMENT = (
    "Mỗi bản ghi = run_repeated: lần 1 ghi riêng (first_run), mean/std trên 3 lần sau. job_seconds = thời gian của MỘT lần chạy "
    "dự báo: Spark = action ghi dự báo ra HDFS (đọc cửa sổ + forward + ghi, MỘT action, không gồm đếm lại); single = một lần gọi "
    "single_process_predict (nạp model nếu chưa cache + đọc + forward + ghi Parquet cục bộ). windows_per_s = n_windows / job_seconds. "
    "summary.seconds do runner đo quanh cả lần chạy (wall, gồm đếm kết quả), KHÔNG phải job_seconds. latency_ms_per_batch = "
    "1000 * tổng thời gian các lần gọi forward / số lần forward (một lần = một lô batch_size hàng, cùng định nghĩa ở hai engine; "
    "Spark cộng bằng accumulator trên mọi tác vụ nên là thời gian CỘNG DỒN của các executor, không phải thời gian tường). "
    "Một phiên Spark / một tiến trình Python cho cả lần gọi CLI: cold_start = true chỉ ở mức đầu của lần gọi (Spark: gồm addFile + "
    "khởi động python worker + nạp model ở mỗi worker; single: gồm nạp model), các mức sau và các lần đo là ấm. peak_rss_gb của "
    "single là RSS lớn nhất của TIẾN TRÌNH (không giảm giữa các lần/mức trong cùng lần gọi). Điểm hòa vốn dùng mean của các lần "
    "đo ấm. Số worker do người dùng dừng/bật spark-worker; code chỉ kiểm host executor thật khớp --workers trước và sau khi đo."
)
E5_CAVEAT = ("Lưu ý: cụm 3 laptop nối qua Tailscale (ping đo ngay trước mỗi phiên: results/cluster/env/network_e5_*.json); dữ liệu nhân "
             "bản 1 nên executor có thể đọc block của node khác qua mạng, model gửi tới worker bằng addFile, kết quả ghi qua mạng: "
             "throughput Spark phản ánh cả mạng và vị trí dữ liệu, không chỉ sức tính. Một tiến trình đọc bản sao cục bộ trên ext4.")
BREAK_EVEN_RULE = ("Với mỗi (model, số node): so mean windows_per_s (các lần đo ấm, bản ghi mới nhất, status = ok) của Spark với "
                   "một tiến trình ở cùng số trạm, chỉ các mức đo bởi CẢ HAI engine. Giao điểm = mức nhỏ nhất Spark >= một tiến "
                   "trình; nếu nằm giữa hai mức đo liền kề thì nội suy tuyến tính theo số trạm (ghi rõ là nội suy, không phải "
                   "điểm đo); không ngoại suy xuống dưới mức đo nhỏ nhất.")
SUMMARY_COLUMNS = ["result_file", "timestamp_utc", "git_commit", "git_dirty", "model", "engine", "n_nodes", "nodes_label",
                   "level", "n_stations", "n_windows", "batch_size", "last_n", "threads", "cold_start", "status",
                   "first_run_windows_per_s", "windows_per_s_mean", "windows_per_s_std", "n_measured",
                   "latency_ms_per_batch_mean", "seconds_mean", "seconds_std", "peak_rss_gb", "network_label",
                   "spark_executor_memory", "used_in_break_even"]
DEFAULT_EXECUTOR_MEMORY = "1g (mặc định)"   # bản ghi Spark không ghi spark.executor.memory (đo 1g trước khi có ghi nhận conf hiệu lực)


def _windows_inventory(files: list[Path]) -> tuple[int, int]:
    """(tổng số cửa sổ, số trạm khác nhau) của các file Parquet cửa sổ; chỉ đọc footer và cột station (rẻ, ngoài đồng hồ đo)."""
    n, stations = 0, set()
    for f in files:
        pf = pq.ParquetFile(f)
        n += pf.metadata.num_rows
        stations.update(pf.read(columns=["station"]).column("station").unique().to_pylist())
    return n, len(stations)


def find_prepare_record(results_dir: str | Path, hdfs_windows: str, nodes_label: str) -> tuple[str, dict] | None:
    """Bản ghi results/benchmarks/E5/prepare/*.json MỚI NHẤT có config.out == `hdfs_windows` và nodes_label khớp (hoặc None)."""
    found = None
    for p in result_files(results_dir, "E5_prepare"):
        try:
            rec = json.loads(p.read_text(encoding="utf-8"))
        except ValueError:
            continue
        c = rec.get("config", {}) if isinstance(rec, dict) else {}
        if rec.get("experiment") == "E5_prepare" and c.get("out") == hdfs_windows and c.get("nodes_label") == nodes_label:
            found = (p.name, rec)
    return found


def _check_args(engine, n_nodes, workers, nodes_label, n_measured) -> int | None:
    """Kiểm tham số trước khi đụng tới dữ liệu/Spark; trả n_nodes (None cho single, len(workers) cho spark)."""
    if engine not in ENGINES:
        raise ValueError(f"engine phải thuộc {ENGINES}, nhận {engine!r}")
    if n_measured < 3:
        raise ValueError("n_measured phải >= 3")
    if engine == "single":
        if n_nodes is not None:
            raise ValueError(f"engine single không có n_nodes (nhận {n_nodes}); truyền None")
        return None
    if not workers:
        raise ValueError("engine spark cần workers (tập node đang chạy, ví dụ ['node-1', 'node-2'])")
    bad = [w for w in workers if w not in e3.NODE_HOSTS]
    if bad or len(set(workers)) != len(workers):
        raise ValueError(f"workers lạ hoặc trùng: {list(workers)} (hợp lệ: {sorted(e3.NODE_HOSTS)})")
    if n_nodes is not None and n_nodes != len(workers):
        raise ValueError(f"n_nodes = {n_nodes} không khớp số workers = {len(workers)} ({list(workers)})")
    if nodes_label != f"n{len(workers)}":
        raise ValueError(f"nodes_label {nodes_label!r} không khớp {len(workers)} worker (cần 'n{len(workers)}'): cửa sổ được "
                         f"ghi theo từng cấu hình node")
    return len(workers)


def _need_e2(e2_dir) -> str | Path:
    if not e2_dir:
        raise ValueError("engine single cần e2_dir (hoặc windows_path và pred_path)")
    return e2_dir


def _verify_workers_default(spark, workers, wait_s, poll_s, stable_s, master_ui, fetch_json) -> dict:
    """Như E3: host executor thật VÀ worker ALIVE của master (GET <UI>/json/) phải khớp `workers` và ổn định `stable_s` giây."""
    fetch = fetch_json or e3._http_json

    def master_check(nc: dict) -> str | None:
        try:
            return e3.master_workers_problem(fetch(e3.master_ui_url(nc["spark_master"], master_ui)), workers)
        except (OSError, ValueError) as e:
            return f"không đọc được master UI: {e!r} (truyền --master-ui)"

    return e3.wait_for_workers(spark, workers, wait_s, poll_s, stable_s, master_check)


def spark_predict_once(spark, windows_path: str, model_dir: str, out_path: str, batch_size: int, n_expected: int) -> dict:
    """MỘT lần đo engine Spark: đọc cửa sổ (packing one-file đã đặt) -> predict_windows -> ghi `out_path` (ghi đè). Đồng hồ chỉ
    quanh action ghi; đếm kết quả (từ footer Parquet đã ghi) ở NGOÀI đồng hồ. Accumulator tạo mới cho mỗi lần chạy."""
    from bdwf.spark.predict import predict_windows

    sc = spark.sparkContext
    forward_s, calls = sc.accumulator(0.0), sc.accumulator(0)
    preds = predict_windows(spark.read.parquet(windows_path), model_dir, batch_size, timing_accumulators=(forward_s, calls))
    with Timer() as t:
        preds.write.mode("overwrite").parquet(out_path)
    n_out = spark.read.parquet(out_path).count()
    if n_out != n_expected:
        raise RuntimeError(f"số dự báo ghi ra ({n_out}) khác số cửa sổ đầu vào ({n_expected}): {out_path}")
    if calls.value < 1:
        raise RuntimeError("accumulator không ghi nhận lần forward nào (model không chạy?)")
    return {"job_seconds": t.seconds, "n_windows": n_out, "windows_per_s": n_out / t.seconds, "n_batches": int(calls.value),
            "forward_seconds": float(forward_s.value),
            "latency_ms_per_batch": 1000 * float(forward_s.value) / int(calls.value)}


def single_predict_once(windows_path, model_dir, batch_size: int, out_path, threads: int | None) -> dict:
    """MỘT lần đo engine một tiến trình (`single_process_predict`); `out_path` bị ghi đè mỗi lần."""
    r = single_process_predict(windows_path, model_dir, batch_size, out_path=Path(out_path), num_threads=threads)
    return {"job_seconds": r["seconds"], "load_seconds": r["load_seconds"], "n_windows": r["n_windows"],
            "windows_per_s": r["windows_per_s"], "n_batches": r["n_batches"],
            "latency_ms_per_batch": r["latency_ms_per_batch"], "peak_rss_gb": r["peak_rss_gb"],
            "torch_num_threads": r["torch_num_threads"]}


def e5_run(n_stations: int | str, engine: str, n_nodes: int | None, model: str, *, k: int, nodes_label: str,
           batch_size: int = 256, workers: list[str] | None = None, threads: int | None = None, spark=None,
           n_measured: int = 3, cold_start: bool = True, max_first_run_s: float | None = None,
           windows_path: str | Path | None = None, pred_path: str | Path | None = None,
           windows_root: str = DEFAULT_OUT_ROOT, pred_root: str = DEFAULT_PRED_ROOT, e2_dir: str | Path | None = None,
           model_dir_local: str | Path | None = None, model_dir_hdfs: str | None = None,
           results_dir: str | Path = "results", network_label: str | None = None, network: dict | None = None,
           master_ui: str | None = None, fetch_json: Callable[[str], dict] | None = None, wait_s: float = 60.0,
           poll_s: float = 2.0, stable_s: float = 5.0, verify_workers: Callable | None = None) -> dict:
    """Đo MỘT mức trạm (`n_stations` = số nguyên hoặc "all") của MỘT (engine, model): 1 lần đầu + `n_measured` lần đo.
    Trả {"config", "metrics"} cho `write_result("E5", ...)`.

    engine "spark": cần `workers` (n_nodes = len(workers) nếu truyền None; nodes_label phải là n<số worker>), `spark` (phiên
    dùng chung, mặc định tạo mới), đọc `windows_root/<nodes_label>/n<N>_k<k>` trên HDFS, model `hdfs:///models/<model>`, ghi dự báo
    vào `pred_root/<nodes_label>/<model>_n<N>`. Ném `WorkerMismatch` (trước khi đo) nếu host executor thật hoặc worker ALIVE
    của master khác `workers` / chưa ổn định `stable_s` giây (`verify_workers(spark, workers)` thay thế kiểm này khi test); sau khi
    đo kiểm lại executor: lệch thì config có workers_match_after_run = False + after_run_problem (CLI ghi vào E5_rejected).
    Có bản ghi E5_prepare của đúng thư mục cửa sổ mà executor_hosts của nó khác `workers`: ValueError (khối nằm ở node khác, R28).
    engine "single": n_nodes phải None; đọc bản sao cục bộ `$e2_dir/e5/windows/<nodes_label>/n<N>_k<k>`, model `model_dir_local`
    (mặc định checkpoints/<model>), ghi dự báo `$e2_dir/e5/predictions/...` (ghi đè mỗi lần), `threads` = số luồng torch (None =
    mặc định của torch; ghi vào config). `windows_path` / `pred_path` ghi đè đường dẫn mặc định (test).
    `cold_start`: người gọi nói mức này có phải mức đầu của lần gọi (phiên/tiến trình mới) hay không; chỉ để ghi nhận.
    `max_first_run_s`: lần 1 chạy lâu hơn (job_seconds) thì bỏ các lần đo, status = "skipped_after_cap"."""
    level = parse_level(str(n_stations))
    n_nodes = _check_args(engine, n_nodes, workers, nodes_label, n_measured)
    local_model = str(model_dir_local) if model_dir_local is not None else f"checkpoints/{model}"
    hdfs_model = model_dir_hdfs or f"hdfs:///models/{model}"
    hdfs_windows = windows_dir(windows_root, nodes_label, level, k)
    prep = find_prepare_record(results_dir, hdfs_windows, nodes_label)
    prep_hosts = ((prep[1].get("config") or {}).get("executor_hosts") or None) if prep else None
    if engine == "spark" and prep_hosts and {e3.short_node(h) for h in prep_hosts} != set(workers):
        raise ValueError(f"cửa sổ {hdfs_windows} được prepare (bản ghi {prep[0]}) khi executor chạy trên "
                         f"{sorted({e3.short_node(h) for h in prep_hosts})}, nhưng workers = {list(workers)}: khối không nằm ở các "
                         f"executor đang đo (nodes_label {nodes_label!r} phải ứng với đúng cấu hình node lúc prepare)")
    if engine == "single":
        wpath = Path(windows_path) if windows_path is not None else local_windows_dir(_need_e2(e2_dir), nodes_label, level, k)
        files = _parquet_files(wpath)
        n_windows, n_st = _windows_inventory(files)
        ppath = Path(pred_path) if pred_path is not None else \
            Path(_need_e2(e2_dir)) / "e5" / "predictions" / nodes_label / f"{model}_n{level}.parquet"
        n_files, n_tasks = len(files), None
    else:
        if spark is None:
            from bdwf.spark.session import get_spark

            spark = get_spark("e5_run")
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark._jsc.hadoopConfiguration().set("dfs.replication", "1")           # /e5/predictions: nhân bản 1
        apply_packing(spark, PACKING)                                          # trước khi đọc: mỗi file part một tác vụ
        wpath = str(windows_path) if windows_path is not None else hdfs_windows
        ppath = str(pred_path) if pred_path is not None else \
            f"{pred_root.rstrip('/')}/{nodes_label}/{model}_n{level}"
        verify = verify_workers or (lambda s, w: _verify_workers_default(s, w, wait_s, poll_s, stable_s, master_ui, fetch_json))
        before = verify(spark, list(workers))                                  # lệch -> WorkerMismatch, chưa đo gì
        df = spark.read.parquet(wpath)
        n_windows, n_st = df.count(), df.select("station").distinct().count()  # ngoài đồng hồ đo
        n_files, n_tasks = len(df.inputFiles()), df.rdd.getNumPartitions()
    prep_cfg = {"prepare_file": None, "prepare_n_windows": None, "prepare_executor_hosts": None,
                "prepare_station_sha1": None, "prepare_matches_workers": None}
    if prep:
        pc, pm = prep[1].get("config", {}), prep[1].get("metrics", {})
        if pm.get("n_windows") is not None and pm["n_windows"] != n_windows:
            raise ValueError(f"số cửa sổ đọc được ({n_windows}) khác bản ghi prepare {prep[0]} ({pm['n_windows']}): "
                             f"dữ liệu {hdfs_windows} đã đổi từ lần prepare?")
        prep_cfg = {"prepare_file": prep[0], "prepare_n_windows": pm.get("n_windows"), "prepare_executor_hosts": prep_hosts,
                    "prepare_station_sha1": (pc.get("station_list") or {}).get("sha1"),
                    "prepare_matches_workers": None if not (prep_hosts and workers) else True}   # False đã bị từ chối ở trên

    if engine == "spark":
        def once() -> dict:
            return spark_predict_once(spark, wpath, hdfs_model, ppath, batch_size, n_windows)
    else:
        def once() -> dict:
            return single_predict_once(wpath, local_model, batch_size, ppath, threads)

    cap = None if not max_first_run_s else (lambda rec: rec["metrics"]["job_seconds"] > max_first_run_s)
    result = run_repeated(once, n_measured, stop_after_first=cap)
    skipped = result.pop("stopped_after_first", False)
    metrics = {**result, "status": "skipped_after_cap" if skipped else "ok", "max_first_run_s": max_first_run_s,
               "cap_compared": "job_seconds của lần chạy đầu (không gồm đếm lại), so với max_first_run_s"}

    config = {"engine": engine, "model": model, "model_dir": hdfs_model if engine == "spark" else local_model,
              "model_dir_local": local_model, "model_dir_hdfs": hdfs_model, "n_nodes": n_nodes,
              "workers": list(workers) if workers else None, "nodes_label": nodes_label, "level": level,
              "n_stations": n_st, "last_n": k, "n_windows": n_windows, "n_files": n_files, "n_tasks": n_tasks,
              "batch_size": batch_size, "threads": threads, "windows_path": str(wpath), "pred_path": str(ppath),
              "hdfs_windows": hdfs_windows, "cold_start": cold_start, "n_measured": n_measured,
              "max_first_run_s": max_first_run_s, "network_label": network_label, "network": network,
              "measurement": MEASUREMENT, **prep_cfg}
    if engine == "single":
        config.update(packing=None, cpu_count=os.cpu_count(), host=socket.gethostname(), torch_version=torch.__version__)
    else:
        after = spark_node_config(spark)
        after_problem = e3.check_workers(after["executors"], list(workers))
        conf = spark.sparkContext.getConf()
        config.update(packing=PACKING, worker_hosts=[e3.NODE_HOSTS[w] for w in workers],
                      cluster=cluster_label(after["spark_master"], after["executors"]), spark_master=after["spark_master"],
                      executor_hosts=sorted({e["host"] for e in after["executors"]}), node_config=after,
                      node_config_before=before, default_parallelism=after["default_parallelism"],
                      spark_task_cpus=conf.get("spark.task.cpus", "1"), spark_executor_cores=conf.get("spark.executor.cores", None),
                      spark_cores_max=conf.get("spark.cores.max", None), workers_match_after_run=after_problem is None,
                      after_run_problem=after_problem, spark_app_id=spark.sparkContext.applicationId,
                      dfs_replication="1")
    return {"config": config, "metrics": metrics}


# ---------- đọc bản ghi, bảng tóm tắt ----------

def load_records(results_dir: str | Path = "results") -> list[tuple[str, dict]]:
    """[(tên file, bản ghi)] của results/benchmarks/E5/*.json có experiment == "E5" (bỏ break_even.json, JSON hỏng, thư mục con như
    monitor/), sắp theo tên (= theo thời gian)."""
    out = []
    for p in result_files(results_dir, "E5"):
        try:
            rec = json.loads(p.read_text(encoding="utf-8"))
        except ValueError:
            continue
        if isinstance(rec, dict) and rec.get("experiment") == "E5":
            out.append((p.name, rec))
    return out


def _executor_memory(config: dict) -> str | None:
    """spark.executor.memory hiệu lực của bản ghi Spark (config.node_config.spark_effective_conf); None cho single."""
    if config.get("engine") != "spark":
        return None
    conf = ((config.get("node_config") or {}).get("spark_effective_conf") or {}).get("spark.executor.memory") or {}
    return conf.get("value") or DEFAULT_EXECUTOR_MEMORY


def summary_rows(records: list[tuple[str, dict]]) -> list[dict]:
    """Một dòng mỗi bản ghi (giữ thứ tự), cột `SUMMARY_COLUMNS`: windows_per_s mean/std của các lần đo ấm, first_run riêng, latency
    mean, seconds = job_seconds (không phải wall của runner). Bản ghi skipped_after_cap chỉ có first_run (mean/std = None).
    peak_rss_gb = lớn nhất qua các lần, chỉ engine single. spark_executor_memory = spark.executor.memory hiệu lực trong
    node_config (None cho single; "1g (mặc định)" nếu bản ghi Spark không ghi). used_in_break_even = True cho dòng status ok
    MỚI NHẤT của mỗi (model, engine, n_nodes, mức), tức đúng dòng `break_even` lấy (Ruling 33); dòng cũ bị thay là lịch sử."""
    rows = []
    for name, rec in records:
        c, m = rec["config"], rec["metrics"]
        s = m.get("summary", {})
        wps, lat, sec = s.get("windows_per_s") or {}, s.get("latency_ms_per_batch") or {}, s.get("job_seconds") or {}
        first = (m.get("first_run") or {}).get("metrics", {}).get("windows_per_s")
        runs = [m["first_run"], *m.get("runs", [])] if m.get("first_run") else []
        rss = [r["metrics"]["peak_rss_gb"] for r in runs if r["metrics"].get("peak_rss_gb") is not None]
        rows.append({"result_file": name, "timestamp_utc": rec.get("timestamp_utc"), "git_commit": rec.get("git_commit"),
                     "git_dirty": rec.get("git_dirty"), "model": c["model"], "engine": c["engine"],
                     "n_nodes": c.get("n_nodes"), "nodes_label": c.get("nodes_label"), "level": c.get("level"),
                     "n_stations": c.get("n_stations"), "n_windows": c.get("n_windows"), "batch_size": c.get("batch_size"),
                     "last_n": c.get("last_n"), "threads": c.get("threads"), "cold_start": c.get("cold_start"), "status": m.get("status", "ok"),
                     "first_run_windows_per_s": first, "windows_per_s_mean": wps.get("mean"),
                     "windows_per_s_std": wps.get("std"), "n_measured": wps.get("n_measured"),
                     "latency_ms_per_batch_mean": lat.get("mean"), "seconds_mean": sec.get("mean"),
                     "seconds_std": sec.get("std"), "peak_rss_gb": max(rss) if rss and c["engine"] == "single" else None,
                     "network_label": c.get("network_label"), "spark_executor_memory": _executor_memory(c),
                     "used_in_break_even": False})
    if rows:
        used = set(_ok_latest(pd.DataFrame(rows))["result_file"])
        for r in rows:
            r["used_in_break_even"] = r["result_file"] in used
    return rows


# ---------- history server: executor của từng app Spark ----------

HISTORY_URL = "http://localhost:18080"


def _http_json(url: str, timeout: float = 20.0):
    from urllib.request import urlopen

    with urlopen(url, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def parse_executors(executors: list[dict]) -> list[dict]:
    """JSON `/applications/<app>/executors` -> một dict mỗi executor (cả driver, id "driver"): id, host, totalCores, totalTasks,
    totalDuration_s (ms -> s), s_per_task (None nếu 0 tác vụ), totalGCTime_s, totalInputBytes, totalShuffleRead, failedTasks."""
    out = []
    for e in executors:
        tasks, dur = int(e.get("totalTasks") or 0), (e.get("totalDuration") or 0) / 1000
        out.append({"id": str(e.get("id")), "host": str(e.get("hostPort", "")).rsplit(":", 1)[0],
                    "totalCores": e.get("totalCores"), "totalTasks": tasks, "totalDuration_s": dur,
                    "s_per_task": dur / tasks if tasks else None, "totalGCTime_s": (e.get("totalGCTime") or 0) / 1000,
                    "totalInputBytes": e.get("totalInputBytes"), "totalShuffleRead": e.get("totalShuffleRead"),
                    "failedTasks": int(e.get("failedTasks") or 0)})
    return out


def spark_apps(records: list[tuple[str, dict]]) -> dict[str, list[str]]:
    """{spark_app_id: [tên file bản ghi E5 của app đó]} cho các bản ghi Spark có ghi app id (theo thứ tự tên file)."""
    apps: dict[str, list[str]] = {}
    for name, rec in records:
        app = rec["config"].get("spark_app_id")
        if rec["config"].get("engine") == "spark" and app:
            apps.setdefault(app, []).append(name)
    return apps


def _by_host(executors: list[dict]) -> list[dict]:
    """Gộp executor (không tính driver) theo host: tác vụ, thời gian, s/tác vụ, GC, tác vụ lỗi."""
    agg: dict[str, dict] = {}
    for e in executors:
        if e["id"] == "driver":
            continue
        h = agg.setdefault(e["host"], {"host": e["host"], "totalCores": 0, "totalTasks": 0, "totalDuration_s": 0.0,
                                       "totalGCTime_s": 0.0, "failedTasks": 0})
        h["totalCores"] += e["totalCores"] or 0
        h["totalTasks"] += e["totalTasks"]
        h["totalDuration_s"] += e["totalDuration_s"]
        h["totalGCTime_s"] += e["totalGCTime_s"]
        h["failedTasks"] += e["failedTasks"]
    return [{**h, "s_per_task": h["totalDuration_s"] / h["totalTasks"] if h["totalTasks"] else None} for h in
            sorted(agg.values(), key=lambda h: h["host"])]


def write_history(results_dir: str | Path, base_url: str = HISTORY_URL, app_ids: list[str] | None = None,
                  fetch: Callable[[str], list] | None = None) -> list[Path]:
    """Với mỗi app (`app_ids`, mặc định mọi spark_app_id của results/benchmarks/E5/*.json): GET `<base_url>/api/v1/applications/<app>/executors`
    (nếu chỉ có driver thì `allexecutors`, vì executor đã dừng) và ghi results/benchmarks/E5/history/<app>.json: executor, tổng theo host, tổng
    tác vụ lỗi, bản ghi E5 nguồn, thời điểm lấy. Chỉ đọc (HTTP GET). App không lấy được thì báo ra stderr và bỏ qua; trả các file đã ghi."""
    fetch = fetch or _http_json
    sources = spark_apps(load_records(results_dir))
    base = base_url.rstrip("/")
    out_dir = result_directory(results_dir, "E5") / "history"
    written = []
    for app in (app_ids if app_ids else sorted(sources)):
        try:
            endpoint = "executors"
            raw = fetch(f"{base}/api/v1/applications/{app}/{endpoint}")
            if not any(e.get("id") != "driver" for e in raw):
                endpoint = "allexecutors"
                raw = fetch(f"{base}/api/v1/applications/{app}/{endpoint}")
        except (OSError, ValueError) as e:
            print(f"không lấy được {app} từ {base}: {e!r}", file=sys.stderr)
            continue
        executors = parse_executors(raw)
        rec = {"app_id": app, "history_url": base, "endpoint": endpoint, "source_records": sources.get(app, []),
               "fetched_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "executors": executors,
               "by_host": _by_host(executors),
               "failed_tasks_total": sum(e["failedTasks"] for e in executors)}
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / f"{app}.json").write_text(json.dumps(rec, ensure_ascii=False, indent=2), encoding="utf-8")
        written.append(out_dir / f"{app}.json")
    return written


# ---------- điểm hòa vốn ----------

def _ok_latest(summary: pd.DataFrame) -> pd.DataFrame:
    """Chỉ dòng status == ok có windows_per_s_mean; mỗi (engine, model, n_nodes, n_stations) giữ bản ghi MỚI NHẤT (theo result_file,
    nếu có cột này). Thêm cột `nodes` (int; 0 cho single, vì n_nodes của single là None/NaN -> cột float)."""
    d = summary[(summary["status"] == "ok") & summary["windows_per_s_mean"].notna()].copy()
    if d.empty:
        return d.assign(nodes=pd.Series(dtype=int))
    if "result_file" in d:
        d = d.sort_values("result_file", kind="stable")
    d["nodes"] = pd.to_numeric(d["n_nodes"], errors="coerce").fillna(0).astype(int)
    d["n_stations"] = d["n_stations"].astype(float)
    d["windows_per_s_mean"] = d["windows_per_s_mean"].astype(float)
    return d.drop_duplicates(["model", "engine", "nodes", "n_stations"], keep="last")


def _crossing(nodes: int, spark: dict[float, float], single: dict[float, float]) -> dict:
    def res(n, method, reason, levels=(), non_mono=False, between=None, wps=None):
        return {"n_stations": n, "method": method, "reason": reason, "non_monotonic": non_mono,
                "levels_compared": [float(x) for x in levels], "between": between, "windows_per_s": wps}

    if not single:
        return res(None, "none", f"không có đo một tiến trình cho model này nên không so được với Spark {nodes} node")
    levels = sorted(set(spark) & set(single))
    if not levels:
        return res(None, "none", f"không có mức đo chung của một tiến trình ({sorted(single)}) và Spark {nodes} node "
                                 f"({sorted(spark)} trạm)")
    diff = [spark[x] - single[x] for x in levels]
    first_ge = next((i for i, d in enumerate(diff) if d >= 0), None)
    if first_ge is None:
        return res(None, "none", f"Spark {nodes} node chưa vượt một tiến trình trong khoảng đã đo "
                                 f"({levels[0]:g}–{levels[-1]:g} trạm)", levels)
    non_mono = any(d < 0 for d in diff[first_ge:])
    x = levels[first_ge]
    if first_ge == 0:
        return res(x, "measured", f"đã hòa vốn ở mức nhỏ nhất đo được ({x:g} trạm); không ngoại suy xuống thấp hơn",
                   levels, non_mono, None, spark[x])
    if diff[first_ge] == 0:
        return res(x, "measured", f"Spark {nodes} node bằng một tiến trình đúng tại mức đo {x:g} trạm", levels, non_mono,
                   None, spark[x])
    a, b = levels[first_ge - 1], x
    t = -diff[first_ge - 1] / (diff[first_ge] - diff[first_ge - 1])
    return res(a + t * (b - a), "interpolated",
               f"nội suy tuyến tính giữa hai mức đo liền kề {a:g} và {b:g} trạm (không phải điểm đo)", levels, non_mono,
               [a, b], single[a] + t * (single[b] - single[a]))


def _distinct(values) -> list:
    """Giá trị khác nhau (NaN/None gộp thành None), sắp theo chuỗi; numpy -> python."""
    out = {None if pd.isna(v) else (v.item() if hasattr(v, "item") else v) for v in values}
    return sorted(out, key=str)


def _mix_problem(nodes: int, sp: pd.DataFrame, si: pd.DataFrame) -> str | None:
    """Bản ghi MỚI NHẤT mỗi mức mà không cùng cấu hình thì không so được (so sánh công bằng): batch_size và last_n phải giống nhau
    trên cả Spark lẫn single; single cùng threads; Spark cùng network_label và spark_executor_memory. Trả mô tả chỗ lẫn, hoặc None.
    Cột thiếu thì bỏ qua."""
    both = pd.concat([sp, si])
    for col, part, what in (("batch_size", both, "Spark và single"), ("last_n", both, "Spark và single"),
                            ("threads", si, "single"), ("network_label", sp, f"Spark {nodes} node"),
                            ("spark_executor_memory", sp, f"Spark {nodes} node")):
        if col in part.columns:
            vals = _distinct(part[col])
            if len(vals) > 1:
                return (f"không so được: {col} khác nhau giữa các bản ghi mới nhất của {what} ({vals}); chạy lại các mức "
                        f"cùng một cấu hình (bản ghi cũ bị bản mới thay theo từng mức)")
    return None


def break_even(summary: pd.DataFrame) -> dict[tuple[str, int], dict]:
    """Điểm hòa vốn Spark so với một tiến trình, theo (model, số node) của các dòng Spark (không bao giờ trộn model A với B).

    `summary` có cột model, engine, n_nodes, n_stations, windows_per_s_mean, status (+ result_file) như `summary_rows`; chỉ dòng
    status == ok, mới nhất mỗi khóa, và chỉ các mức đo bởi cả hai engine. Mỗi khóa -> {"n_stations": float | None, "method":
    "measured" | "interpolated" | "none", "reason": str, "non_monotonic": bool, "levels_compared": [...], "between": [a, b] |
    None, "windows_per_s": throughput tại giao điểm | None}:
    - giao điểm giữa hai mức đo liền kề: nội suy tuyến tính (theo số trạm) của (Spark - single), method "interpolated";
    - Spark = single đúng tại một mức đo: mức đó, "measured"; Spark đã >= single ở mức nhỏ nhất: mức đó, "measured", lý do
      "đã hòa vốn ở mức nhỏ nhất đo được" (không ngoại suy);
    - không bao giờ: None + lý do; không có đo single / mức chung: None + lý do; các bản ghi mới nhất lẫn batch_size / last_n,
      single lẫn threads hoặc Spark lẫn network_label: None + lý do nêu chỗ lẫn (không chọn ngầm một cấu hình);
    - non_monotonic = True nếu sau khi Spark đã >= single, ở mức lớn hơn lại thấp hơn (hiệu đổi dấu quá một lần); lấy giao điểm
      ĐẦU TIÊN."""
    d = _ok_latest(summary)
    out: dict[tuple[str, int], dict] = {}
    if d.empty:
        return out
    for (model, nodes), sp in d[d["engine"] == "spark"].groupby(["model", "nodes"], sort=True):
        si = d[(d["engine"] == "single") & (d["model"] == model)]
        mix = _mix_problem(int(nodes), sp, si) if not si.empty else None
        out[(str(model), int(nodes))] = (
            {"n_stations": None, "method": "none", "reason": mix, "non_monotonic": False, "levels_compared": [],
             "between": None, "windows_per_s": None} if mix else
            _crossing(int(nodes), dict(zip(sp["n_stations"], sp["windows_per_s_mean"])),
                      dict(zip(si["n_stations"], si["windows_per_s_mean"]))))
    return out


def write_break_even_json(results_dir: str | Path, summary: pd.DataFrame) -> Path:
    """results/benchmarks/E5/break_even.json: khóa chuỗi "<model>|n<số node>" (JSON không có khóa tuple) + thời điểm, commit, quy tắc."""
    commit, dirty = git_commit()
    results = {f"{m}|n{n}": {"model": m, "n_nodes": n, **r} for (m, n), r in break_even(summary).items()}
    out = result_directory(results_dir, "E5") / "break_even.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"generated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                               "git_commit": commit, "git_dirty": dirty, "source_summary": "summary.csv",
                               "rule": BREAK_EVEN_RULE, "results": results}, ensure_ascii=False, indent=2), encoding="utf-8")
    return out


def write_summary_csv(results_dir: str | Path = "results") -> Path:
    """Dựng lại results/benchmarks/E5/summary.csv (mọi bản ghi E5) và results/benchmarks/E5/break_even.json từ cùng các bản ghi đó."""
    rows = summary_rows(load_records(results_dir))
    out = result_directory(results_dir, "E5") / "summary.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=SUMMARY_COLUMNS)
        w.writeheader()
        w.writerows(rows)
    write_break_even_json(results_dir, pd.DataFrame(rows, columns=SUMMARY_COLUMNS))
    return out


# ---------- hình ----------

_NODE_COLORS = {1: "tab:blue", 2: "tab:orange", 3: "tab:green"}
_ANNOTATION_OFFSETS = {1: (30, -85), 2: (-190, 50), 3: (30, 60)}      # (x, y) điểm: nhãn các số node không chồng lên nhau/đường


def _workers_suffix(g: pd.DataFrame, workers_of: dict) -> str:
    """" (node-1 + node-3)" nếu mọi bản ghi của đường (cột result_file) có cùng tập worker; rỗng nếu thiếu hoặc khác nhau."""
    sets = {tuple(workers_of.get(f) or ()) for f in g["result_file"]}
    return f" ({' + '.join(next(iter(sets)))})" if len(sets) == 1 and next(iter(sets)) else ""


def plot_e5(results_dir: str | Path, fig_dir: str | Path) -> list[Path]:
    """`e5_throughput_<model>.png` mỗi model: windows/s theo số trạm (trục log), một đường single + một đường Spark mỗi số node
    (mean ± std các lần đo ấm, bản ghi mới nhất), ngôi sao ở điểm hòa vốn (nhãn "nội suy giữa các điểm đo" nếu là nội suy), ghi
    chú khi không hòa vốn, "không đơn điệu" nếu hòa vốn không đơn điệu, chú thích mạng Tailscale / vị trí dữ liệu; nhãn Spark ghi
    tập worker thật của bản ghi (config.workers) nếu mọi bản ghi của đường đó cùng một tập. Dựng lại summary.csv + break_even.json rồi vẽ TỪ HAI FILE ĐÓ.
    Không có bản ghi thì không ghi gì (trả []). Cần matplotlib (máy host)."""
    if not load_records(results_dir):
        return []
    write_summary_csv(results_dir)
    base_dir = result_directory(results_dir, "E5")
    summ = pd.read_csv(base_dir / "summary.csv")
    be = json.loads((base_dir / "break_even.json").read_text(encoding="utf-8"))["results"]
    d = _ok_latest(summ)
    if d.empty:
        return []
    workers_of = {name: (rec["config"].get("workers") or None) for name, rec in load_records(results_dir)}
    from bdwf.experiments.plots import _pyplot, _save

    plt = _pyplot()
    written = []
    for model in sorted(d["model"].unique()):
        dm = d[d["model"] == model]
        fig, ax = plt.subplots(figsize=(7.5, 6))
        dm = dm.assign(cfg=[f"bs={b:g}, k={k:g}, threads={t}, {n}" for b, k, t, n in zip(
            dm["batch_size"], dm["last_n"], dm["threads"].map(lambda v: "-" if pd.isna(v) else f"{v:g}"),
            dm["network_label"].fillna("-"))])
        for (engine, nodes), g0 in sorted(dm.groupby(["engine", "nodes"]), key=lambda kv: (kv[0][0] != "single", kv[0][1])):
            variants = g0["cfg"].nunique()                                # nhiều cấu hình lẫn trong một đường: vẽ riêng, gắn nhãn
            for cfg, g in g0.groupby("cfg", sort=True):
                g = g.sort_values("n_stations")
                label = ("một tiến trình" if engine == "single" else f"Spark {nodes} node{_workers_suffix(g, workers_of)}") + \
                    (f" [{cfg}]" if variants > 1 else "")
                ax.errorbar(g["n_stations"], g["windows_per_s_mean"], yerr=g["windows_per_s_std"].fillna(0.0), capsize=3,
                        marker="s" if engine == "single" else "o", color="black" if engine == "single" else
                        _NODE_COLORS.get(nodes, "tab:red"), label=label)
        no_be, mixed = [], []
        for key, r in sorted(be.items()):
            if r["model"] != model:
                continue
            if r["n_stations"] is None:
                (mixed if r["reason"].startswith("không so được") else no_be).append(f"Spark {r['n_nodes']} node")
                continue
            color = _NODE_COLORS.get(r["n_nodes"], "tab:red")
            ax.plot([r["n_stations"]], [r["windows_per_s"]], marker="*", markersize=15, color=color, markeredgecolor="black",
                    linestyle="none")
            how = "nội suy giữa các điểm đo" if r["method"] == "interpolated" else "điểm đo"
            if r.get("non_monotonic"):
                how += ";\nkhông đơn điệu: Spark lại chậm hơn ở mức lớn hơn"
            ax.annotate(f"hòa vốn Spark {r['n_nodes']} node ≈ {r['n_stations']:.0f} trạm\n({how})",
                        (r["n_stations"], r["windows_per_s"]), xytext=_ANNOTATION_OFFSETS.get(r["n_nodes"], (30, 60)),
                        textcoords="offset points", fontsize=8, color=color, zorder=5,
                        arrowprops={"arrowstyle": "-", "color": color, "lw": 0.8},
                        bbox={"fc": "white", "ec": color, "alpha": 0.95})
        notes = ([f"không hòa vốn trong khoảng đã đo: {', '.join(no_be)}"] if no_be else []) + \
                ([f"không so được (cấu hình đo lẫn nhau): {', '.join(mixed)}"] if mixed else [])
        if notes:
            ax.text(0.02, 0.98, "\n".join(notes), transform=ax.transAxes, fontsize=8, va="top")
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xlabel("Số trạm (log); mean ± std của các lần đo ấm (lần đầu ghi riêng)\n" +
                      "\n".join(textwrap.wrap(E5_CAVEAT, 90)), fontsize=8)
        ax.set_ylabel("Throughput (cửa sổ / giây, log)")
        ax.set_title(f"E5: dự báo phân tán, throughput theo số trạm ({model})")
        ax.legend(fontsize=8, loc="lower right")
        written.append(Path(fig_dir) / f"e5_throughput_{model}.png")
        _save(fig, written[-1])
        plt.close(fig)
    return written


# ---------- CLI ----------

def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="E5: dự báo phân tán theo mức số trạm (chuẩn bị dữ liệu, đo, tóm tắt, hình)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("prepare", help="Spark: dựng cửa sổ cho các mức trạm, ghi HDFS (chạy bằng spark-submit)")
    p.add_argument("--features", required=True, help="ví dụ hdfs:///features/global_3h (grid/, stats.json, coverage.json)")
    p.add_argument("--model", action="append", required=True,
                   help="thư mục model (config.json), lặp lại cho từng model; lookback/horizon phải khớp nhau")
    p.add_argument("--levels", required=True, type=parse_levels, help="ví dụ 100,500,1000,all")
    p.add_argument("--last-n", type=int, required=True, help="số cửa sổ cuối của mỗi trạm")
    p.add_argument("--nodes-label", required=True, help="số node đang chạy lúc ghi: n1 | n2 | n3")
    p.add_argument("--out-root", default=DEFAULT_OUT_ROOT)
    p.add_argument("--n-files", type=int, default=DEFAULT_N_FILES, help="số file Parquet mỗi mức (mặc định 2 x 26 lõi)")
    p.add_argument("--out-dir", type=Path, default=Path("results"), help="ghi bản ghi vào <out-dir>/benchmarks/E5/prepare/")

    f = sub.add_parser("fetch", help="chép cửa sổ của một mức từ HDFS về $BDWF_E2_DIR/e5/windows (chạy lại được)")
    f.add_argument("--level", required=True, type=parse_level, help="N hoặc all")
    f.add_argument("--nodes-label", required=True)
    f.add_argument("--k", type=int, required=True, help="last_n đã dùng khi prepare")
    f.add_argument("--out-root", default=DEFAULT_OUT_ROOT)
    f.add_argument("--e2-dir", default=os.environ.get("BDWF_E2_DIR"))
    f.add_argument("--out-dir", type=Path, default=Path("results"), help="ghi bản ghi vào <out-dir>/benchmarks/E5/fetch/")

    r = sub.add_parser("run", help="đo các mức trạm với một engine (1 lần đầu + n lần đo mỗi mức), ghi results/benchmarks/E5/*.json; "
                                   "engine spark chạy bằng spark-submit, single bằng python -m")
    r.add_argument("--engine", choices=ENGINES, required=True)
    r.add_argument("--model", required=True, help="tên model, ví dụ A_h8_l96 (model.ts + config.json)")
    r.add_argument("--levels", required=True, type=parse_levels, help="ví dụ 100,500,all (đo lần lượt; mức đầu là mức lạnh)")
    r.add_argument("--k", type=int, required=True, help="last_n đã dùng khi prepare")
    r.add_argument("--nodes-label", required=True, help="n1 | n2 | n3; engine spark phải khớp số --workers")
    r.add_argument("--workers", help="engine spark: các worker đang chạy, ví dụ node-1,node-3")
    r.add_argument("--batch-size", type=int, default=256)
    r.add_argument("--threads", type=int, default=None, help="engine single: số luồng torch (mặc định của torch; ghi vào kết quả)")
    r.add_argument("--n-measured", type=int, default=3)
    r.add_argument("--max-first-run-s", type=float, default=None,
                   help="lần chạy đầu quá số giây này (job_seconds) thì bỏ các lần đo, ghi status skipped_after_cap")
    r.add_argument("--network-label", choices=e3.NETWORK_LABELS, help="bắt buộc với engine spark")
    r.add_argument("--network-json", type=Path, help="output của infra/scripts/check-network.ps1 chạy ngay trước khi đo")
    r.add_argument("--master-ui", help="URL UI của master, mặc định http://<host master>:8080 (đọc <URL>/json/)")
    r.add_argument("--wait-s", type=float, default=60.0, help="chờ tối đa bấy nhiêu giây để executor đăng ký")
    r.add_argument("--stable-s", type=float, default=5.0, help="tập executor/worker ALIVE phải giữ đúng liên tục bấy nhiêu giây")
    r.add_argument("--out-root", default=DEFAULT_OUT_ROOT, help="gốc cửa sổ trên HDFS (engine spark)")
    r.add_argument("--pred-root", default=DEFAULT_PRED_ROOT, help="gốc dự báo trên HDFS (engine spark)")
    r.add_argument("--e2-dir", default=os.environ.get("BDWF_E2_DIR"), help="engine single: thư mục ext4 (mặc định $BDWF_E2_DIR)")
    r.add_argument("--model-dir-local", help="engine single: thư mục model cục bộ (mặc định checkpoints/<model>)")
    r.add_argument("--model-dir-hdfs", help="engine spark: thư mục model trên HDFS (mặc định hdfs:///models/<model>)")
    r.add_argument("--out-dir", type=Path, default=Path("results"))

    s = sub.add_parser("summary", help="dựng lại results/benchmarks/E5/summary.csv và break_even.json")
    s.add_argument("--out-dir", type=Path, default=Path("results"))

    m = sub.add_parser("attach-monitor", help="gắn CPU/RAM/mạng từng node vào từng kết quả E5 (results/benchmarks/E5/monitor/; "
                                              "file đã có thì bỏ qua trừ khi --force)")
    m.add_argument("--force", action="store_true", help="ghi đè file monitor đã có")
    m.add_argument("--monitor-dir", type=Path, action="append", default=None,
                   help=f"thư mục chứa e5_<node>.csv hoặc <node>.csv, thứ tự ưu tiên đó; E5 không đọc e3_<node>.csv (lặp được; mặc định "
                        f"{[str(d) for d in e3.DEFAULT_MONITOR_DIRS]})")
    m.add_argument("--out-dir", type=Path, default=Path("results"))

    h = sub.add_parser("history", help="lưu executor của từng app Spark E5 từ history server (REST) vào results/benchmarks/E5/history/<app>.json")
    h.add_argument("--history-url", default=HISTORY_URL, help=f"gốc URL history server (mặc định {HISTORY_URL}; chạy trong bdwf-tools)")
    h.add_argument("--app-id", action="append", default=None,
                   help="app id cần lấy (lặp được); mặc định mọi spark_app_id có trong results/benchmarks/E5/*.json")
    h.add_argument("--out-dir", type=Path, default=Path("results"))

    g = sub.add_parser("plot", help="vẽ results/figures/e5_throughput_<model>.png (cần matplotlib)")
    g.add_argument("--out-dir", type=Path, default=Path("results"))
    g.add_argument("--fig-dir", type=Path, default=Path("results/figures"))

    a = ap.parse_args(argv)
    if a.cmd == "prepare" and (a.last_n < 1 or a.n_files < 1):
        ap.error("--last-n và --n-files phải >= 1")
    if a.cmd == "run":
        if a.k < 1 or a.batch_size < 1:
            ap.error("--k và --batch-size phải >= 1")
        if a.n_measured < 3:
            ap.error("--n-measured phải >= 3")
        if a.threads is not None and a.threads < 1:
            ap.error("--threads phải >= 1")
        if a.max_first_run_s is not None and a.max_first_run_s <= 0:
            ap.error("--max-first-run-s phải > 0")
        if a.engine == "spark":
            if not a.workers:
                ap.error("engine spark cần --workers (ví dụ node-1,node-2)")
            if not a.network_label:
                ap.error("engine spark cần --network-label")
            try:
                a.workers = e3.parse_workers(a.workers)
            except ValueError as e:
                ap.error(str(e))
            if a.nodes_label != f"n{len(a.workers)}":
                ap.error(f"--nodes-label {a.nodes_label!r} không khớp {len(a.workers)} worker (cần 'n{len(a.workers)}')")
        elif a.workers:
            ap.error("engine single không dùng --workers (chạy một tiến trình trên node-1)")
    return a


def _cmd_prepare(a: argparse.Namespace) -> int:
    from bdwf.spark.session import get_spark

    spark = get_spark("e5_prepare")
    prepare(spark, a.features, a.model, a.levels, a.last_n, a.out_root, a.n_files, a.nodes_label, a.out_dir)
    return 0


def _cmd_fetch(a: argparse.Namespace) -> int:
    from bdwf.ingest.hdfs import HdfsCli

    if not a.e2_dir:
        print("thiếu --e2-dir (hoặc biến BDWF_E2_DIR)", file=sys.stderr)
        return 2
    hdfs_dir = windows_dir(a.out_root, a.nodes_label, a.level, a.k)
    local = local_windows_dir(a.e2_dir, a.nodes_label, a.level, a.k)
    config = {"hdfs_dir": hdfs_dir, "local_dir": str(local), "e2_dir": str(a.e2_dir), "level": a.level,
              "last_n": a.k, "nodes_label": a.nodes_label}
    try:
        with Timer() as t:
            rep = fetch_windows(hdfs_dir, local, HdfsCli())
    except ValueError as e:
        print(f"TỪ CHỐI: {e}", file=sys.stderr)
        write_result("E5_fetch", config, {"decision": "refused", "reason": str(e)}, out_dir=a.out_dir)
        return 2
    print(f"đã ghi {write_result('E5_fetch', config, {'decision': 'ok', **rep, 'seconds': t.seconds}, out_dir=a.out_dir)}")
    return 1 if rep["n_failed"] else 0


def _cmd_run(a: argparse.Namespace) -> int:
    if a.engine == "single" and not a.e2_dir:
        print("engine single cần --e2-dir (hoặc biến BDWF_E2_DIR): thư mục ext4 có bản sao cửa sổ (lệnh fetch)", file=sys.stderr)
        return 2
    try:
        network = json.loads(a.network_json.read_text(encoding="utf-8")) if a.network_json else None
    except (OSError, ValueError) as e:
        print(f"không đọc được --network-json: {e!r}", file=sys.stderr)
        return 2
    spark = None
    if a.engine == "spark":
        if network is None:
            print(NETWORK_WARNING)
        from bdwf.spark.session import get_spark

        spark = get_spark("e5_run")                   # MỘT phiên cho mọi mức của lần gọi này
    written = 0

    def finish(code: int) -> int:
        """Thoát sớm sau khi đã ghi ít nhất một mức: dựng lại summary.csv để file khớp các bản ghi đã có."""
        if written:
            print(f"đã dựng {write_summary_csv(a.out_dir)}")
        return code

    for i, level in enumerate(a.levels):
        try:
            out = e5_run(level, a.engine, len(a.workers) if a.engine == "spark" else None, a.model, k=a.k,
                         nodes_label=a.nodes_label, batch_size=a.batch_size, workers=a.workers, threads=a.threads,
                         spark=spark, n_measured=a.n_measured, cold_start=(i == 0), max_first_run_s=a.max_first_run_s,
                         windows_root=a.out_root, pred_root=a.pred_root, e2_dir=a.e2_dir,
                         model_dir_local=a.model_dir_local, model_dir_hdfs=a.model_dir_hdfs, results_dir=a.out_dir,
                         network_label=a.network_label, network=network, master_ui=a.master_ui, wait_s=a.wait_s,
                         stable_s=a.stable_s)
        except e3.WorkerMismatch as e:
            print(f"TỪ CHỐI mức {level}: {e}. Dừng/bật spark-worker cho khớp --workers rồi chạy lại; mức này chưa ghi gì.")
            return finish(2)
        except (ValueError, FileNotFoundError) as e:
            print(f"LỖI mức {level}: {e}", file=sys.stderr)
            return finish(2)
        c, m = out["config"], out["metrics"]
        if c.get("after_run_problem"):
            reason = f"tập executor sau khi đo khác --workers: {c['after_run_problem']}"
            print(f"TỪ CHỐI KẾT QUẢ mức {level}: {reason}. Không ghi vào results/benchmarks/E5; bản ghi để ở E5_rejected.")
            print(f"đã ghi {write_result('E5_rejected', c, {**m, 'rejected_reason': reason}, out_dir=a.out_dir)}")
            return finish(3)
        if c["prepare_file"] is None:
            print(f"CHÚ Ý mức {level}: không thấy bản ghi E5_prepare của {c['hdfs_windows']} trong {a.out_dir}/E5_prepare: "
                  f"chưa đối chiếu được số cửa sổ và node đã ghi cửa sổ với --workers")
        if m["status"] == "skipped_after_cap":
            fr = m["first_run"]["metrics"]
            print(f"mức {level}: lần đầu {fr['job_seconds']:.1f}s > {a.max_first_run_s}s: bỏ các lần đo (skipped_after_cap)")
        else:
            s = m["summary"]["windows_per_s"]
            print(f"mức {level}: {c['n_stations']} trạm, {c['n_windows']} cửa sổ; lần đầu {s['first_run']:.1f} w/s, "
                  f"đo {s['mean']:.1f} ± {s['std']:.1f} w/s")
        print(f"đã ghi {write_result('E5', c, m, out_dir=a.out_dir)}")
        written += 1
    return finish(0)


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    a = parse_args(argv)
    if a.cmd == "prepare":
        return _cmd_prepare(a)
    if a.cmd == "fetch":
        return _cmd_fetch(a)
    if a.cmd == "run":
        return _cmd_run(a)
    if a.cmd == "summary":
        print(f"đã dựng {write_summary_csv(a.out_dir)}")
        return 0
    if a.cmd == "history":
        apps = a.app_id or sorted(spark_apps(load_records(a.out_dir)))
        paths = write_history(a.out_dir, a.history_url, app_ids=a.app_id)
        print(f"{len(paths)}/{len(apps)} app đã ghi vào {result_directory(a.out_dir, 'E5') / 'history'}")
        return 0 if apps and len(paths) == len(apps) else 1
    if a.cmd == "attach-monitor":
        written = e3.attach_monitor(a.out_dir, a.monitor_dir or list(e3.DEFAULT_MONITOR_DIRS), experiment="E5", force=a.force)
        for path in written:
            print(f"đã ghi {path}")
        print(f"{len(written)} kết quả E5 đã gắn monitor (file đã có bị bỏ qua, dùng --force để ghi đè)")
        return 0
    for path in plot_e5(a.out_dir, a.fig_dir):
        print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
