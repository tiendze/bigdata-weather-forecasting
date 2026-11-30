"""Code nhóm viết (không thuộc thuml).

E5 (FR-SRV-2, G6): thang số trạm x số node của dự báo phân tán. Module này hiện có phần CHUẨN BỊ DỮ LIỆU (task 4a);
runner đo, tóm tắt và điểm hòa vốn sẽ thêm ở task 4b. Hai lệnh con:

- `prepare`: từ tập đặc trưng toàn cầu (`<features>/grid`, `stats.json`, `coverage.json`) dựng cửa sổ của MỘT mức
  trạm ({N trạm đầu | all}) bằng `bdwf.spark.windows.make_windows` (chỉ `last_n` cửa sổ cuối mỗi trạm), chia lại
  thành `n_files` file và ghi Parquet `WINDOW_SCHEMA` ra `<out-root>/<nodes-label>/n<N>_k<last_n>/`
  (dfs.replication=1). Mức lồng nhau: N trạm đầu của danh sách xếp theo độ phủ giảm dần rồi tên tăng dần
  (cùng quy tắc `top_stations_by_coverage`). Lookback/horizon lấy từ `config.json` của model (các model phải khớp nhau).
  Mỗi mức ghi một bản ghi `results/E5_prepare/*.json`. `nodes-label` (n1/n2/n3) là số node đang chạy lúc ghi: với
  nhân bản 1, khối nằm ở node của executor ghi, nên mỗi nhãn là một bản dữ liệu riêng.
- `fetch`: chép thư mục cửa sổ của một mức từ HDFS về `$BDWF_E2_DIR/e5/windows/...` cho baseline một tiến trình
  (`bdwf.experiments.e5_single`); bỏ qua file đã đủ size, từ chối thư mục trên ổ Windows (như E2).

Chạy (trong container tools, sau `bash infra/scripts/package_py.sh`):

    spark-submit --master spark://localhost:7077 --py-files /workspace/dist/bdwf.zip \
        --conf spark.hadoop.dfs.replication=1 /workspace/src/bdwf/experiments/e5_predict.py prepare \
        --features hdfs:///features/global_3h --model hdfs:///models/A_h8_l96 --model hdfs:///models/B_h8_l96 \
        --levels 100,500,all --last-n 112 --nodes-label n1
    python -m bdwf.experiments.e5_predict fetch --level 100 --nodes-label n1 --k 112
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Callable

import psutil

from bdwf.common.results import write_result
from bdwf.common.timing import Timer
from bdwf.experiments.e1_formats import cluster_label, spark_node_config
from bdwf.experiments.e2_job import LevelFile, _fetch_one, _present, e2_dir_problem
from bdwf.experiments.e5_single import export_windows
from bdwf.ml.vn_data import rank_stations

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

DEFAULT_N_FILES = 52          # 2 x 26 lõi của cụm 3 node
LEVEL_ALL = "all"
SMALL_LIST = 200              # <= 200 trạm: ghi cả danh sách vào kết quả; hơn thì chỉ đầu/cuối + sha1
DEFAULT_OUT_ROOT = "hdfs:///e5/windows"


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


# ---------- CLI ----------

def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="E5: chuẩn bị cửa sổ dự báo theo mức số trạm")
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
    p.add_argument("--out-dir", type=Path, default=Path("results"), help="ghi bản ghi vào <out-dir>/E5_prepare/")

    f = sub.add_parser("fetch", help="chép cửa sổ của một mức từ HDFS về $BDWF_E2_DIR/e5/windows (chạy lại được)")
    f.add_argument("--level", required=True, type=parse_level, help="N hoặc all")
    f.add_argument("--nodes-label", required=True)
    f.add_argument("--k", type=int, required=True, help="last_n đã dùng khi prepare")
    f.add_argument("--out-root", default=DEFAULT_OUT_ROOT)
    f.add_argument("--e2-dir", default=os.environ.get("BDWF_E2_DIR"))
    f.add_argument("--out-dir", type=Path, default=Path("results"), help="ghi bản ghi vào <out-dir>/E5_fetch/")
    a = ap.parse_args(argv)
    if a.cmd == "prepare" and (a.last_n < 1 or a.n_files < 1):
        ap.error("--last-n và --n-files phải >= 1")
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


def main(argv: list[str] | None = None) -> int:
    a = parse_args(argv)
    return _cmd_prepare(a) if a.cmd == "prepare" else _cmd_fetch(a)


if __name__ == "__main__":
    sys.exit(main())
