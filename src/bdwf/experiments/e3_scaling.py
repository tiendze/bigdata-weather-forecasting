"""Code nhóm viết (không thuộc thuml).

E3: chạy lại job Spark của E2 (`e2_job.spark_job`, packing `one-file`) khi cụm có 1 / 2 / 3 worker, rồi tính speedup,
hiệu suất (efficiency) và speedup theo lõi (E3). DataNode của cả 3 máy luôn chạy (dữ liệu thô nhân bản 1: mỗi file nằm đúng
một node), nên khi chỉ có 1-2 worker phần lớn block phải đọc qua mạng Tailscale: speedup thấp có thể do mạng, không chỉ do
số lõi. Báo cáo phải phân tích điểm này (xem task_locality của E2 và monitor mạng).

Số worker đổi bằng cách người dùng dừng/bật service `spark-worker` trên từng node; code KHÔNG tự đổi. Trước khi đo, code so
tập host executor thật với `--workers`; lệch thì từ chối (exit 2) và không ghi gì, tránh gắn nhãn sai ("không giả cụm"). Kiểm hai lớp: host executor VÀ worker ALIVE của master (GET UI master /json/), cả hai
phải đúng và ổn định `--stable-s` giây. Sau khi đo, executor lệch thì bản ghi vào results/benchmarks/E3/rejected (exit 3), không vào E3.

Các bước (trong container bdwf-tools, thư mục /workspace):
    python -m bdwf.experiments.e3_scaling run --level 1 --workers node-2,node-3 --network-label tailscale-internet \\
        --network-json results/benchmarks/E3/network.json
    python -m bdwf.experiments.e3_scaling attach-monitor --monitor-dir logs/monitor/collected   # CPU/RAM/mạng từng node
    python -m bdwf.experiments.e3_scaling attach-monitor --experiment E2 ...   # như trên cho results/benchmarks/E2 (--force: ghi đè)
    python -m bdwf.experiments.e3_scaling summary              # dựng lại results/benchmarks/E3/summary.csv
    python -m bdwf.experiments.e3_scaling plot                 # results/figures/e3_*.png (cần matplotlib: máy host)

`--cores-per-worker N` đặt spark.executor.cores=N và spark.cores.max=N*số worker khi TẠO phiên Spark (conf khởi động, phiên
đang chạy không đổi được). Không đặt thì Spark dùng mặc định (mỗi worker một executor với mọi lõi của nó).
pyspark, matplotlib import trễ: summary / attach-monitor chạy được không cần Spark.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import sys
import textwrap
import time
from pathlib import Path
from typing import Callable

from bdwf.common.monitor import summarize_interval
from bdwf.common.results import result_directory, result_files, write_result
from bdwf.experiments.e1_formats import NETWORK_WARNING, cluster_label, spark_node_config
from bdwf.experiments.e2_job import RULES_PATH, apply_packing, e2_level, level_files, level_manifests, repeat_level
from bdwf.experiments.e2_job import load_records as e2_load_records

NODE_HOSTS = {"node-1": "laptop-bottb07g", "node-2": "laptop-4s5ik2d8", "node-3": "teddy"}   # nhãn DNS đầu của hostname
NETWORK_LABELS = ("tailscale-internet", "same-wifi")
PACKING = "one-file"
DEFAULT_MONITOR_DIRS = (Path("logs/monitor/collected"), Path("logs/monitor"))
SUMMARY_COLUMNS = ["result_file", "timestamp_utc", "git_commit", "git_dirty", "network_label", "level", "n_nodes",
                   "workers", "cores_per_worker", "total_cores", "first_run", "mean", "std", "n_measured", "speedup",
                   "efficiency", "per_core_speedup", "checksums_agree"]
MONITOR_NOTE = ("Bộ đếm net_*/disk_* là hiệu mẫu cuối - mẫu đầu của khoảng chạy, tính trên MỌI interface của máy "
                "(gồm loopback và Tailscale), nên net_recv_mb không chỉ là lưu lượng HDFS/shuffle giữa các node. "
                "n_samples nhỏ thì net/disk kém tin cậy.")
# chú thích trên hình speedup: đường y = x chỉ là mốc lý tưởng khi dữ liệu không là nút cổ chai
SPEEDUP_CAVEAT = ("Lưu ý: dữ liệu r=1; khi 1–2 node, executor đọc block của node-1 qua Tailscale, nên speedup "
                  "phản ánh vị trí dữ liệu, không phải sức tính.")
MEASUREMENT = (
    "seconds = thời gian job đo bên trong của E2 (read_raw + MỘT action agg trên bảng đã tổng hợp), cùng job "
    "e2_job.spark_job với packing one-file; wall_seconds = thời gian runner. Lần 1 ghi riêng (first_run), mean/std trên "
    "3 lần sau. Số worker do người dùng dừng/bật spark-worker; code chỉ kiểm host executor thật khớp --workers trước và "
    "sau khi đo. total_cores = defaultParallelism của Spark standalone (= tổng lõi executor đã cấp). DataNode của cả 3 "
    "máy vẫn chạy nên khi ít worker, phần lớn block đọc qua mạng."
)


class WorkerMismatch(RuntimeError):
    """Host executor thật không khớp tập worker mong đợi (từ chối đo, không ghi kết quả)."""


# ---------- tên node <-> hostname ----------

def short_node(host: str) -> str:
    """Hostname (FQDN hoặc không) -> tên node ngắn theo `NODE_HOSTS` (so nhãn DNS đầu, không phân biệt hoa thường);
    host lạ giữ nguyên nhãn đầu để thông báo lỗi nói rõ."""
    label = host.split(".")[0].lower()
    return next((n for n, h in NODE_HOSTS.items() if h == label), label)


def parse_workers(text: str) -> list[str]:
    """'node-2,node-3' -> ['node-2', 'node-3']. Tên lạ, trùng hoặc rỗng thì ValueError."""
    names = [w.strip() for w in text.split(",") if w.strip()]
    if not names:
        raise ValueError("--workers rỗng")
    bad = [w for w in names if w not in NODE_HOSTS]
    if bad:
        raise ValueError(f"worker lạ {bad}, chỉ có {sorted(NODE_HOSTS)}")
    if len(set(names)) != len(names):
        raise ValueError(f"worker trùng: {names}")
    return names


def check_workers(executors: list[dict], expected: list[str]) -> str | None:
    """None nếu tập host executor (đã bỏ driver, nhiều executor trên một host tính một) đúng bằng `expected`;
    không thì thông báo nói rõ thiếu/thừa."""
    seen = {short_node(e["host"]) for e in executors}
    want = set(expected)
    if seen == want:
        return None
    if not seen:
        return f"không có executor nào đăng ký (mong đợi {sorted(want)})"
    parts = [f"executor thật chạy trên {sorted(seen)}, mong đợi {sorted(want)}"]
    if want - seen:
        parts.append(f"thiếu {sorted(want - seen)}")
    if seen - want:
        parts.append(f"thừa {sorted(seen - want)}")
    return "; ".join(parts)


def master_ui_url(master: str, override: str | None = None) -> str:
    """URL JSON của master Spark: `http://<host trong spark://host:7077>:8080/json/`, hoặc `<override>/json/`
    (`--master-ui`, ví dụ http://localhost:8080). Master không phải spark:// thì ValueError."""
    if override:
        return override.rstrip("/") + "/json/"
    if not master.startswith("spark://"):
        raise ValueError(f"master {master!r} không phải spark://host:port, hãy truyền --master-ui")
    host = master[len("spark://"):].split(",")[0].rsplit(":", 1)[0]
    return f"http://{host}:8080/json/"


def _http_json(url: str, timeout: float = 5.0) -> dict:
    from urllib.request import urlopen

    with urlopen(url, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def master_workers_problem(master_json: dict, expected: list[str]) -> str | None:
    """None nếu tập host của các worker `state == "ALIVE"` trong JSON của master đúng bằng `expected`; không thì thông
    báo thiếu/thừa. Worker vừa dừng vẫn ALIVE tới khi master hết đợi heartbeat (~60 s mặc định)."""
    alive = {short_node(w["host"]) for w in master_json.get("workers", []) if w.get("state") == "ALIVE"}
    want = set(expected)
    if alive == want:
        return None
    parts = [f"master báo worker ALIVE trên {sorted(alive)}, mong đợi {sorted(want)}"]
    if alive - want:
        parts.append(f"thừa {sorted(alive - want)} (worker vừa dừng vẫn ALIVE tới ~60 s: chờ rồi chạy lại)")
    if want - alive:
        parts.append(f"thiếu {sorted(want - alive)}")
    return "; ".join(parts)


def wait_for_workers(spark, expected: list[str], wait_s: float = 60.0, poll_s: float = 2.0, stable_s: float = 5.0,
                     extra_check: Callable[[dict], str | None] | None = None,
                     sleep: Callable[[float], None] = time.sleep, clock: Callable[[], float] = time.monotonic) -> dict:
    """Thăm dò `spark_node_config` tới khi host executor khớp `expected` (và `extra_check(node_config)` trả None) VÀ
    giữ nguyên như vậy ít nhất `stable_s` giây liên tiếp (executor đăng ký lần lượt: node đúng có thể vào trước, node
    thừa vào sau). Lệch thì đặt lại đồng hồ ổn định; quá `wait_s` giây kể từ lúc bắt đầu mà vẫn lệch thì ném
    WorkerMismatch. Khớp và ổn định thì trả node_config."""
    deadline = clock() + wait_s
    since = None
    while True:
        nc = spark_node_config(spark)
        problem = check_workers(nc["executors"], expected) or (extra_check(nc) if extra_check else None)
        if problem is None:
            since = clock() if since is None else since
            if clock() - since >= stable_s:
                return nc
        else:
            since = None
            if clock() >= deadline:
                raise WorkerMismatch(problem)
        sleep(poll_s)


# ---------- một cấu hình (một lần chạy CLI) ----------

def _open_spark(cores_per_worker: int | None, n_workers: int):
    """Tạo phiên Spark; spark.executor.cores / spark.cores.max là conf khởi động nên phải truyền lúc tạo."""
    from bdwf.spark.session import get_spark

    conf = None
    if cores_per_worker:
        conf = {"spark.executor.cores": str(cores_per_worker), "spark.cores.max": str(cores_per_worker * n_workers)}
    return get_spark("e3_scaling", conf)


def e3_run(level: int, workers: list[str], cores_per_worker: int | None = None, *, network_label: str, spark=None,
           n_measured: int = 3, manifests_dir: str | Path = "results/cluster/manifests", rules_path: str | Path = RULES_PATH,
           wait_s: float = 60.0, poll_s: float = 2.0, stable_s: float = 5.0, network: dict | None = None,
           master_ui: str | None = None, fetch_json: Callable[[str], dict] | None = None) -> dict:
    """Đo job E2 (Spark, one-file) ở `level` với đúng tập `workers` (1 lần đầu + `n_measured` lần). Trả
    {"config", "metrics"} để `write_result("E3", ...)`; speedup tính sau ở `speedup_rows`. Ném WorkerMismatch (trước
    khi đo) nếu executor thật hoặc worker ALIVE của master (GET <master UI>/json/, `master_ui` ghi đè URL) khác
    `workers`, hoặc tập đó chưa ổn định `stable_s` giây. Sau khi đo kiểm lại executor: lệch thì config có
    workers_match_after_run=False + after_run_problem (CLI ghi vào E3_rejected). `spark` mặc định tự tạo với conf
    khởi động của `cores_per_worker`."""
    files = level_files(level, manifests_dir)
    manifests = level_manifests(level, manifests_dir)
    if spark is None:
        spark = _open_spark(cores_per_worker, len(workers))
    apply_packing(spark, PACKING)
    fetch = fetch_json or _http_json

    def master_check(nc: dict) -> str | None:
        try:
            return master_workers_problem(fetch(master_ui_url(nc["spark_master"], master_ui)), workers)
        except (OSError, ValueError) as e:
            return f"không đọc được master UI: {e!r} (truyền --master-ui)"

    before = wait_for_workers(spark, workers, wait_s, poll_s, stable_s, master_check)   # lệch -> WorkerMismatch
    result = repeat_level(lambda: e2_level(level, "spark", spark=spark, manifests_dir=manifests_dir,
                                           rules_path=rules_path), n_measured)
    after = spark_node_config(spark)
    after_problem = check_workers(after["executors"], workers)
    label = cluster_label(after["spark_master"], after["executors"])
    config = {"level": level, "n_files": len(files), "total_bytes": sum(f.size_bytes for f in files),
              "manifests": [str(m) for m in manifests], "rules": str(rules_path), "n_measured": n_measured,
              "workers": list(workers), "worker_hosts": [NODE_HOSTS[w] for w in workers], "n_nodes": len(workers),
              "cores_per_worker": cores_per_worker, "total_cores": after["default_parallelism"],
              "total_cores_before_run": before["default_parallelism"],
              "spark_packing": PACKING, "cluster": label, "spark_master": after["spark_master"],
              "node_config": after, "node_config_before": before,
              "workers_match_after_run": after_problem is None, "after_run_problem": after_problem,
              "spark_app_id": spark.sparkContext.applicationId, "network": network, "network_label": network_label,
              "measurement": MEASUREMENT}
    return {"config": config, "metrics": result}


# ---------- đọc kết quả, speedup ----------

def load_records(results_dir: str | Path = "results") -> list[tuple[str, dict]]:
    """[(tên file, bản ghi)] của results/benchmarks/E3/*.json có experiment == "E3" (bỏ network.json, JSON hỏng, thư mục con), sắp theo tên
    (= theo thời gian)."""
    out = []
    for p in result_files(results_dir, "E3"):
        try:
            rec = json.loads(p.read_text(encoding="utf-8"))
        except ValueError:
            continue
        if isinstance(rec, dict) and rec.get("experiment") == "E3":
            out.append((p.name, rec))
    return out


def speedup_rows(records: list[tuple[str, dict]]) -> list[dict]:
    """Một dòng mỗi bản ghi (giữ thứ tự), cột `SUMMARY_COLUMNS`. Nhóm = (network_label, level, cores_per_worker); baseline
    của nhóm = bản ghi 1 node MỚI NHẤT (cuối danh sách) có mean. speedup = mean(1 node) / mean(N node); efficiency =
    speedup / N; per_core_speedup = speedup / (total_cores_N / total_cores_1). Thiếu baseline (hoặc thiếu mean/lõi) thì
    các cột đó là None, không phải lỗi."""
    def group(c):
        return (c.get("network_label"), c["level"], c.get("cores_per_worker"))

    def mean_of(rec):
        s = rec["metrics"].get("summary", {}).get("seconds")
        return s["mean"] if s else None

    base: dict[tuple, tuple[float, int | None]] = {}
    for _, rec in records:
        c = rec["config"]
        if c["n_nodes"] == 1 and mean_of(rec) is not None:
            base[group(c)] = (mean_of(rec), c.get("total_cores"))
    rows = []
    for name, rec in records:
        c, m = rec["config"], rec["metrics"]
        s = m.get("summary", {}).get("seconds") or {}
        mean = s.get("mean")
        speedup = eff = per_core = None
        b = base.get(group(c))
        if b and mean:
            speedup = b[0] / mean
            eff = speedup / c["n_nodes"]
            if b[1] and c.get("total_cores"):
                per_core = speedup / (c["total_cores"] / b[1])
        rows.append({"result_file": name, "timestamp_utc": rec.get("timestamp_utc"),
                     "git_commit": rec.get("git_commit"), "git_dirty": rec.get("git_dirty"),
                     "network_label": c.get("network_label"), "level": c["level"], "n_nodes": c["n_nodes"],
                     "workers": ",".join(c["workers"]), "cores_per_worker": c.get("cores_per_worker"),
                     "total_cores": c.get("total_cores"), "first_run": s.get("first_run"), "mean": mean,
                     "std": s.get("std"), "n_measured": s.get("n_measured"), "speedup": speedup, "efficiency": eff,
                     "per_core_speedup": per_core, "checksums_agree": m.get("runs_checksums_agree")})
    return rows


def write_summary_csv(results_dir: str | Path = "results") -> Path:
    out = result_directory(results_dir, "E3") / "summary.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=SUMMARY_COLUMNS)
        w.writeheader()
        w.writerows(speedup_rows(load_records(results_dir)))
    return out


# ---------- gắn log monitor ----------

def _nan_to_none(v):
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, dict):
        return {k: _nan_to_none(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_nan_to_none(x) for x in v]
    return v


def _node_csv(node: str, dirs: list[Path], experiment: str = "E3") -> Path | None:
    """File riêng của thí nghiệm ưu tiên hơn `<node>.csv` (service monitor chạy liên tục): E3 và E2 dùng `e3_<node>.csv`
    (hành vi cũ), E5 dùng `e5_<node>.csv`. E5 không bao giờ đọc `e3_*` (phiên đo E3 cũ, không phủ cửa sổ E5)."""
    prefix = "e5_" if experiment == "E5" else "e3_"
    for name in (f"{prefix}{node}.csv", f"{node}.csv"):
        for d in dirs:
            if (Path(d) / name).is_file():
                return Path(d) / name
    return None


def _window(csv_path: Path, run: dict) -> dict:
    try:
        return summarize_interval(csv_path, run["start_utc"], run["end_utc"])
    except ValueError as e:
        return {"error": str(e)}


def attach_monitor(results_dir: str | Path, monitor_dirs: list[Path], *, experiment: str = "E3",
                   force: bool = False) -> list[Path]:
    """Mỗi bản ghi của `experiment` (E3 mặc định, hoặc E2): với từng node (node-1/2/3) có CSV trong `monitor_dirs`, tóm
    tắt CPU/RAM/mạng/đĩa cho từng cửa sổ chạy (lần đầu + các lần đo) bằng `summarize_interval`, ghi
    `<results_dir>/<experiment>/monitor/<tên file>.json`. File monitor đã có thì bỏ qua trừ khi `force`. Node đáng có
    mà không có CSV nằm trong `missing_nodes` (không phải lỗi); node không tham gia thì nằm trong `not_applicable_nodes`
    (E2 Pandas và E5 engine single chạy một máy node-1 nên chỉ node-1 được mong đợi). Cửa sổ không có mẫu thì ghi
    {"error": ...}; `sources` là đường dẫn POSIX. `experiment` = "E5" đọc bản ghi của e5_predict (import trễ vì e5_predict
    import module này). Trả các file đã ghi."""
    if experiment not in ("E2", "E3", "E5"):
        raise ValueError(f"experiment phải là E2, E3 hoặc E5, nhận {experiment!r}")
    if experiment == "E3":
        records = load_records(results_dir)
    elif experiment == "E2":
        records = e2_load_records(results_dir)
    else:
        from bdwf.experiments.e5_predict import load_records as e5_load_records
        records = e5_load_records(results_dir)
    written = []
    for name, rec in records:
        path = result_directory(results_dir, experiment) / "monitor" / name
        legacy = Path(results_dir) / experiment / "monitor" / name
        if not force and (path.exists() or legacy.exists()):
            continue
        m, c = rec["metrics"], rec["config"]
        first, runs = m.get("first_run"), m.get("runs", [])
        pandas_one_host = (experiment == "E2" and c.get("engine") == "pandas") or \
                          (experiment == "E5" and c.get("engine") == "single")
        nodes, sources, missing, not_applicable = {}, {}, [], []
        for node in NODE_HOSTS:
            if pandas_one_host and node != "node-1":
                not_applicable.append(node)
                continue
            src = _node_csv(node, list(monitor_dirs), experiment)
            if src is None:
                missing.append(node)
                continue
            sources[node] = src.as_posix()
            nodes[node] = {"first_run": _window(src, first) if first else None, "runs": [_window(src, r) for r in runs]}
        out = {"result_file": name, "experiment": experiment, "engine": c.get("engine"), "level": c["level"],
               "n_nodes": c.get("n_nodes"), "workers": c.get("workers"),
               "network_label": c.get("network_label"), "cores_per_worker": c.get("cores_per_worker"),
               "sources": sources, "missing_nodes": missing, "not_applicable_nodes": not_applicable,
               "nodes": _nan_to_none(nodes), "note": MONITOR_NOTE}
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
        written.append(path)
    return written


# ---------- hình ----------

def _load_monitor(results_dir: str | Path) -> list[dict]:
    out = []
    folders = (Path(results_dir) / "E3" / "monitor", result_directory(results_dir, "E3") / "monitor")
    paths = {p.name: p for folder in folders for p in folder.glob("*.json")}
    for name in sorted(paths):
        p = paths[name]
        try:
            out.append(json.loads(p.read_text(encoding="utf-8")))
        except ValueError:
            continue
    return out


def cpu_config_data(results_dir: str | Path) -> dict[str, dict]:
    """{nhãn cấu hình: JSON monitor} cho hình CPU; nhãn gồm mạng, mức, số node và (nếu có) lõi/worker nên các biến thể
    không đè nhau; cùng nhãn thì bản ghi sau (theo tên file) thắng."""
    out = {}
    for d in _load_monitor(results_dir):
        cpw = d.get("cores_per_worker")
        out[f"{d['network_label']}\n{d['level']} GB x {d['n_nodes']} node" + (f"\n{cpw} lõi/worker" if cpw else "")] = d
    return out


def plot_e3(results_dir: str | Path, speedup_png: str | Path, cpu_png: str | Path) -> list[Path]:
    """`e3_speedup.png`: x = số node, y = speedup (bản ghi mới nhất mỗi (mạng, mức, cores/worker, số node)), mỗi đường một
    (mức, cores/worker), kiểu điểm theo network_label, đường lý tưởng y = x nét đứt. `e3_cpu.png`: CPU trung bình từng
    node (trung bình `cpu_pct_mean` các lần đo) mỗi cấu hình, từ results/benchmarks/E3/monitor; không có monitor thì bỏ qua hình
    này. Trả danh sách PNG đã ghi."""
    from bdwf.experiments.plots import _pyplot, _save

    plt = _pyplot()
    latest: dict[tuple, dict] = {}
    for r in speedup_rows(load_records(results_dir)):          # sắp theo tên file: bản sau đè bản trước
        if r["speedup"] is not None:
            latest[(r["network_label"], r["level"], r["cores_per_worker"], r["n_nodes"])] = r
    labels = sorted({k[0] or "" for k in latest})
    markers = {lab: mk for lab, mk in zip(labels, "osD^v")}
    fig, ax = plt.subplots(figsize=(6.5, 5))
    max_n = max([k[3] for k in latest], default=3)
    for series in sorted({k[:3] for k in latest}, key=lambda s: (s[0] or "", s[1], s[2] or 0)):
        pts = sorted((k[3], r["speedup"]) for k, r in latest.items() if k[:3] == series)
        name = f"{series[1]} GB" + (f", {series[2]} lõi/worker" if series[2] else "") + \
               (f", {series[0]}" if len(labels) > 1 else "")
        ax.plot([x for x, _ in pts], [y for _, y in pts], marker=markers.get(series[0] or "", "o"), label=name)
    ax.plot([1, max_n], [1, max_n], "k--", lw=1, label="lý tưởng (y = x)")
    ax.set_xticks(range(1, max_n + 1))
    ax.set_xlabel("Số node (worker Spark)\n" + "\n".join(textwrap.wrap(SPEEDUP_CAVEAT, 75)), fontsize=8)
    ax.set_ylabel("Speedup so với 1 node")
    ax.set_title("E3: Spark 1 / 2 / 3 node (cùng dữ liệu, packing one-file)")
    ax.legend(fontsize=8)
    _save(fig, speedup_png)
    written = [Path(speedup_png)]

    mon = cpu_config_data(results_dir)
    if mon:
        fig, ax = plt.subplots(figsize=(1.5 + 1.6 * len(mon), 5))
        width = 0.8 / len(NODE_HOSTS)
        for j, node in enumerate(NODE_HOSTS):
            ys = []
            for d in mon.values():
                runs = d["nodes"].get(node, {}).get("runs", [])
                v = [r["cpu_pct_mean"] for r in runs if r.get("cpu_pct_mean") is not None]
                ys.append(sum(v) / len(v) if v else 0.0)
            ax.bar([i + (j - 1) * width for i in range(len(mon))], ys, width, label=node)
        ax.set_xticks(range(len(mon)), list(mon), fontsize=8)
        ax.set_ylabel("CPU trung bình trong lúc chạy (%)")
        ax.set_title("E3: CPU từng node theo cấu hình (node không có log = cột 0)")
        ax.legend(fontsize=8)
        _save(fig, cpu_png)
        written.append(Path(cpu_png))
    return written


# ---------- CLI ----------

def _cmd_run(a, ap) -> int:
    if a.n_measured < 3:
        ap.error("--n-measured phải >= 3")
    if a.cores_per_worker is not None and a.cores_per_worker < 1:
        ap.error("--cores-per-worker phải >= 1")
    try:
        workers = parse_workers(a.workers)
        network = json.loads(a.network_json.read_text(encoding="utf-8")) if a.network_json else None
        level_files(a.level, a.manifests_dir)
    except (OSError, KeyError, ValueError) as e:
        ap.error(f"không đọc được manifest/network-json/workers: {e!r}")
    if network is None:
        print(NETWORK_WARNING)
    try:
        out = e3_run(a.level, workers, a.cores_per_worker, network_label=a.network_label, n_measured=a.n_measured,
                     manifests_dir=a.manifests_dir, rules_path=a.rules, wait_s=a.wait_s, stable_s=a.stable_s,
                     network=network, master_ui=a.master_ui)
    except WorkerMismatch as e:
        print(f"TỪ CHỐI: {e}. Dừng/bật spark-worker cho khớp --workers rồi chạy lại; chưa ghi gì vào kết quả.")
        return 2
    c, result = out["config"], out["metrics"]
    print(f"cụm: {c['cluster']} ({c['n_nodes']} worker {c['workers']}, {c['total_cores']} lõi)")
    if c["after_run_problem"]:
        reason = f"tập executor sau khi đo khác --workers: {c['after_run_problem']}"
        print(f"TỪ CHỐI KẾT QUẢ: {reason}. Không ghi vào results/benchmarks/E3; bản ghi để ở E3_rejected, không dùng làm số đo.")
        print(f"đã ghi {write_result('E3_rejected', c, {**result, 'rejected_reason': reason}, out_dir=a.out_dir)}")
        return 3
    if c["total_cores"] != c["total_cores_before_run"]:
        print(f"CẢNH BÁO: tổng lõi trước khi đo {c['total_cores_before_run']} khác sau khi đo {c['total_cores']}")
    if result["runs_checksums_agree"] is False:
        print("CẢNH BÁO: checksum giữa các lần chạy khác nhau")
    print(f"status: {result['status']}")
    print(f"đã ghi {write_result('E3', c, result, out_dir=a.out_dir)}")
    print(f"đã dựng {write_summary_csv(a.out_dir)}")
    return 0


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description="E3: Spark trên 1 / 2 / 3 node (speedup, efficiency)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    r = sub.add_parser("run", help="đo một mức với tập worker hiện có (1 lần đầu + n lần đo), ghi results/benchmarks/E3/*.json")
    r.add_argument("--level", type=int, required=True)
    r.add_argument("--workers", required=True, help="các worker đang chạy, ví dụ node-2,node-3")
    r.add_argument("--cores-per-worker", type=int, default=None,
                   help="spark.executor.cores (và spark.cores.max = n * số worker); mặc định để Spark tự chia")
    r.add_argument("--n-measured", type=int, default=3)
    r.add_argument("--network-label", choices=NETWORK_LABELS, required=True)
    r.add_argument("--network-json", type=Path, help="output của infra/scripts/check-network.ps1 chạy ngay trước khi đo")
    r.add_argument("--wait-s", type=float, default=60.0, help="chờ tối đa bấy nhiêu giây để executor đăng ký")
    r.add_argument("--stable-s", type=float, default=5.0,
                   help="tập executor (và worker ALIVE của master) phải giữ đúng liên tục bấy nhiêu giây trước khi đo")
    r.add_argument("--master-ui", help="URL UI của master, mặc định http://<host master>:8080 (đọc <URL>/json/)")
    r.add_argument("--manifests-dir", type=Path, default=Path("results/cluster/manifests"))
    r.add_argument("--rules", type=Path, default=RULES_PATH)
    r.add_argument("--out-dir", type=Path, default=Path("results"))

    s = sub.add_parser("summary", help="dựng lại results/benchmarks/E3/summary.csv")
    s.add_argument("--out-dir", type=Path, default=Path("results"))

    m = sub.add_parser("attach-monitor", help="gắn CPU/RAM/mạng từng node vào từng kết quả E3 hoặc E2 "
                                              "(results/<E3|E2>/monitor/; file đã có thì bỏ qua trừ khi --force)")
    m.add_argument("--experiment", choices=("E3", "E2"), default="E3", help="kết quả cần gắn monitor (mặc định E3)")
    m.add_argument("--force", action="store_true", help="ghi đè file monitor đã có")
    m.add_argument("--monitor-dir", type=Path, action="append", default=None,
                   help=f"thư mục chứa e3_<node>.csv hoặc <node>.csv, thứ tự ưu tiên đó (E3/E2; E5 dùng e5_<node>.csv rồi <node>.csv, "
                        f"không đọc e3_*) (lặp được; mặc định {[str(d) for d in DEFAULT_MONITOR_DIRS]})")
    m.add_argument("--out-dir", type=Path, default=Path("results"))

    p = sub.add_parser("plot", help="vẽ results/figures/e3_speedup.png và e3_cpu.png (cần matplotlib)")
    p.add_argument("--out-dir", type=Path, default=Path("results"))
    p.add_argument("--fig-dir", type=Path, default=Path("results/figures"))

    a = ap.parse_args(argv)
    if a.cmd == "run":
        return _cmd_run(a, r)
    if a.cmd == "summary":
        print(f"đã dựng {write_summary_csv(a.out_dir)}")
        return 0
    if a.cmd == "attach-monitor":
        written = attach_monitor(a.out_dir, a.monitor_dir or list(DEFAULT_MONITOR_DIRS), experiment=a.experiment,
                                 force=a.force)
        for path in written:
            print(f"đã ghi {path}")
        print(f"{len(written)} kết quả {a.experiment} đã gắn monitor (file đã có bị bỏ qua, dùng --force để ghi đè)")
        return 0
    for path in plot_e3(a.out_dir, a.fig_dir / "e3_speedup.png", a.fig_dir / "e3_cpu.png"):
        print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
