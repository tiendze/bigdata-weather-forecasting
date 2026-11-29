"""Code nhóm viết (không thuộc thuml).

E2: cùng một job "làm sạch + tổng hợp" cài bằng Pandas (một máy, node-1) và bằng Spark (cụm 3 node) trên các mức dữ liệu
1/5/20/80 GB (E2). Job: đọc PSV -> giữ dòng có temperature_Quality_Code đạt theo config/ghcnh_rules.yaml -> ép temperature
sang số -> theo (STATION, Year, Month) đếm bản ghi hợp lệ `n_valid` và trung bình `mean_temperature`.

Các bước (trong container bdwf-tools, thư mục /workspace):
    python -m bdwf.experiments.e2_job fetch --level 1          # bản sao cục bộ cho Pandas: $BDWF_E2_DIR/psv/
    python -m bdwf.experiments.e2_job run --engine pandas --level 1
    python -m bdwf.experiments.e2_job run --engine spark --level 1 --spark-packing default --network-json ...
    python -m bdwf.experiments.e2_job summary                  # dựng lại results/E2/summary.csv
    python -m bdwf.experiments.e2_job plot                     # results/figures/e2.png (cần matplotlib: máy host)

Danh sách file của mức = hợp các manifest results/manifests/ladder_<mức>_node-*.csv (bỏ trùng key), không glob thư mục.
Pandas chạy trong tiến trình con: tiến trình cha đo RSS + swap của nó và kill khi chạm giới hạn (xem OOM_DEFINITION).
pandas, pyspark, matplotlib import trễ: tiến trình cha của Pandas không nạp pandas, summary không cần Spark.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import posixpath
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Callable, NamedTuple

import psutil

from bdwf.common.monitor import now_utc_iso
from bdwf.common.results import write_result
from bdwf.common.stats import summarize_runs
from bdwf.common.timing import Timer
from bdwf.experiments.e1_formats import NETWORK_WARNING, cluster_label, spark_node_config

COLS = ["STATION", "Year", "Month", "temperature", "temperature_Quality_Code"]
KEYS = ["STATION", "Year", "Month"]
OUT_COLUMNS = [*KEYS, "n_valid", "mean_temperature"]
RULES_PATH = Path("config/ghcnh_rules.yaml")
CHILD_MEMORY_ERROR_RC = 3            # tiến trình con bắt được MemoryError
SUM_REL_TOL = 1e-9
PACKINGS = ("default", "one-file")
PANDAS_CLUSTER = "single-host node-1 pandas"
OOM_DEFINITION = (
    "Pandas chạy trong tiến trình con; mỗi poll_s giây tiến trình cha đọc footprint = RSS (psutil) + swap riêng của "
    "tiến trình (VmSwap trong /proc/<pid>/status, Linux; nơi không đọc được thì coi swap = 0, swap_measured=false), "
    "cộng trên cả cây tiến trình con, giữ đỉnh footprint và đỉnh RSS riêng, và kill cả cây khi footprint >= mem_cap_gb "
    "(GB = 1e9 byte). status 'oom' = chạm giới hạn đó, hoặc tiến trình con gặp MemoryError, hoặc bị SIGKILL (OOM "
    "killer của kernel). Không dùng RLIMIT_AS. Ghi thêm swap dùng của cả máy (lúc đầu và đỉnh). Lỗi khác (vd. header "
    "lệch) là lỗi thật, không ghi là oom."
)
WINDOWS_FS_TYPES = ("9p", "v9fs", "drvfs")     # ổ Windows thấy trong WSL/container (cùng với fuse.*)
MEASUREMENT = (
    "seconds = thời gian job đo bên trong: Pandas (trong tiến trình con, sau khi import pandas) gồm kiểm header, "
    "read_csv mọi file (usecols 5 cột, dtype=str) + pd.concat thành một DataFrame, lọc QC, to_numeric, groupby và "
    "checksum; Spark gồm read_raw (liệt kê file, header) và MỘT action agg(count, sum(n_valid), sum(mean_temperature)) "
    "trên bảng đã tổng hợp. wall_seconds = thời gian runner gọi một lần đo (Pandas cộng thêm khởi động tiến trình con). "
    "Lần 1 ghi riêng (first_run), mean/std trên 3 lần sau. Spark: peak_rss_gb = null (executor ở máy khác; RAM node "
    "xem logs/monitor)."
)
SUMMARY_COLUMNS = ["result_file", "timestamp_utc", "git_commit", "git_dirty", "engine", "level", "total_gb",
                   "spark_packing", "status", "engines_agree", "metric", "first_run", "mean", "std", "n_measured"]


# ---------- job ----------

def qc_rule(rules: dict) -> tuple[list[str], bool]:
    """(mã QC được nhận, ô QC trống có được nhận không) từ dict của `load_rules`."""
    return [str(c) for c in rules["qc_pass"]["default"]], bool(rules["qc_empty_is_pass"])


def _header(path: Path) -> bytes:
    with open(path, "rb") as fh:
        return fh.readline().rstrip(b"\r\n")


def check_headers(paths: list[Path]) -> None:
    """Spark CSV đọc cột theo vị trí của file đầu: header mọi file phải giống hệt file đầu, lệch thì báo file đầu tiên lệch."""
    first = _header(paths[0])
    for p in paths[1:]:
        if _header(p) != first:
            raise ValueError(f"header của {p} khác header của {paths[0]}")


def pandas_job(local_paths: list[Path], rules: dict):
    """Baseline E2 một máy: đọc MỌI file của mức (chỉ 5 cột cần, mọi giá trị là chuỗi, chỉ ô trống là NaN như Spark),
    `pd.concat` thành một DataFrame rồi lọc + groupby. Không đọc theo chunk. Trả DataFrame cột `OUT_COLUMNS`."""
    import pandas as pd

    if not local_paths:
        raise ValueError("danh sách file rỗng")
    check_headers(local_paths)
    codes, empty_ok = qc_rule(rules)
    df = pd.concat([pd.read_csv(p, sep="|", usecols=COLS, dtype=str, keep_default_na=False, na_values=[""])
                    for p in local_paths], ignore_index=True)
    qc = df["temperature_Quality_Code"]
    keep = (qc.isin(codes) | qc.isna()) if empty_ok else qc.isin(codes)
    df = df[keep]
    df = df.assign(t=pd.to_numeric(df["temperature"], errors="coerce")).dropna(subset=["t"])
    out = (df.groupby(KEYS, dropna=False, sort=True)["t"]           # dropna=False: Spark giữ nhóm có khóa null
           .agg(n_valid="count", mean_temperature="mean").reset_index())
    out["n_valid"] = out["n_valid"].astype("int64")
    return out[OUT_COLUMNS]


def spark_job(spark, hdfs_paths: list[str], rules: dict):
    """Cùng logic với `pandas_job` bằng DataFrame API (lười, chưa chạy). Ép kiểu non-ANSI: chuỗi không phải số -> null;
    NaN cũng bị bỏ như `to_numeric` + `dropna` của Pandas."""
    from pyspark.sql import functions as F

    from bdwf.spark.schema import read_raw

    codes, empty_ok = qc_rule(rules)
    qc = F.col("temperature_Quality_Code")
    keep = qc.isin(codes)
    if empty_ok:
        keep = keep | qc.isNull() | (qc == "")
    t = F.col("temperature").cast("double")
    return (read_raw(spark, hdfs_paths, "psv").where(keep).select(*KEYS, t.alias("t"))
            .where(F.col("t").isNotNull() & ~F.isnan("t"))
            .groupBy(*KEYS).agg(F.count("t").alias("n_valid"), F.avg("t").alias("mean_temperature")))


def pandas_checksum(df) -> dict:
    return {"n_groups": int(len(df)), "sum_n_valid": int(df["n_valid"].sum()),
            "sum_mean_temperature": float(df["mean_temperature"].sum())}


def spark_checksum(agg) -> dict:
    """MỘT action trên bảng đã tổng hợp, trả một dòng (ép Spark tính hết job, không collect dữ liệu thô)."""
    from pyspark.sql import functions as F

    r = agg.agg(F.count(F.lit(1)).alias("n"), F.sum("n_valid").alias("s"),
                F.sum("mean_temperature").alias("m")).first()
    return {"n_groups": int(r["n"]), "sum_n_valid": int(r["s"] or 0), "sum_mean_temperature": float(r["m"] or 0.0)}


def checksum_disagreements(a: dict, b: dict) -> list[str]:
    """Chỗ hai checksum khác nhau (rỗng = khớp): số đếm bằng tuyệt đối, tổng trung bình lệch tương đối <= 1e-9."""
    out = [f"{k}: {a[k]} != {b[k]}" for k in ("n_groups", "sum_n_valid") if a[k] != b[k]]
    x, y = a["sum_mean_temperature"], b["sum_mean_temperature"]
    if abs(x - y) > SUM_REL_TOL * max(abs(x), abs(y)):
        out.append(f"sum_mean_temperature: {x} != {y}")
    return out


def apply_packing(spark, packing: str) -> None:
    """`one-file`: openCostInBytes = maxPartitionBytes nên mỗi file là một partition riêng (file lớn hơn
    maxPartitionBytes vẫn bị chia). `default`: để nguyên cấu hình Spark. Đặt trước khi đọc (runtime SQL conf)."""
    if packing == "one-file":
        spark.conf.set("spark.sql.files.openCostInBytes", spark.conf.get("spark.sql.files.maxPartitionBytes"))
    elif packing != "default":
        raise ValueError(f"packing phải thuộc {PACKINGS}, nhận {packing!r}")


# ---------- Pandas trong tiến trình con ----------

def _tree(proc: psutil.Process) -> list[psutil.Process]:
    """`proc` và mọi tiến trình con (python của venv trên Windows là launcher sinh ra python thật)."""
    try:
        return [proc, *proc.children(recursive=True)]
    except psutil.Error:                # tiến trình vừa thoát giữa chừng
        return [proc]


def _proc_swap(pid: int) -> int | None:
    """Swap riêng của tiến trình (byte) từ VmSwap trong /proc/<pid>/status; None nếu không đọc được (vd. Windows).
    Rẻ hơn `memory_full_info()` (đọc smaps) nên gọi được mỗi 0.2 s với tiến trình nhiều GB."""
    try:
        with open(f"/proc/{pid}/status", encoding="ascii") as fh:
            for line in fh:
                if line.startswith("VmSwap:"):
                    return int(line.split()[1]) * 1024          # kB
    except (OSError, ValueError):
        pass
    return None


def _tree_mem(proc: psutil.Process) -> tuple[int, int, bool]:
    """(tổng RSS, tổng swap riêng, đọc được swap của mọi tiến trình hay không) trên cả cây tiến trình."""
    rss, swap, measured = 0, 0, True
    for p in _tree(proc):
        try:
            rss += p.memory_info().rss
        except psutil.Error:            # tiến trình vừa thoát
            continue
        s = _proc_swap(p.pid)
        if s is None:
            measured = False
        else:
            swap += s
    return rss, swap, measured


def _kill_tree(proc: psutil.Process) -> None:
    for p in reversed(_tree(proc)):
        try:
            p.kill()
        except psutil.Error:
            pass


def run_child(cmd: list[str], mem_cap_gb: float, poll_s: float = 0.2, env: dict | None = None) -> dict:
    """Chạy `cmd`, mỗi `poll_s` giây đọc footprint = RSS + swap riêng của cả cây; footprint >= `mem_cap_gb` thì kill
    cả cây (OOM_DEFINITION). Trả returncode, killed_at_cap, peak_footprint_gb, peak_rss_gb, peak_child_swap_gb,
    swap_measured, swap dùng (cả máy) lúc đầu và đỉnh, 4000 ký tự cuối của stderr."""
    cap = mem_cap_gb * 1e9
    swap0 = psutil.swap_memory().used
    peak_fp, peak_rss, peak_cswap, peak_swap, killed, measured = 0, 0, 0, swap0, False, True
    with tempfile.TemporaryFile() as err:
        proc = subprocess.Popen(cmd, stderr=err, env=env)
        ps = psutil.Process(proc.pid)
        while proc.poll() is None:
            rss, cswap, ok = _tree_mem(ps)
            measured = measured and ok
            fp = rss + cswap
            peak_fp, peak_rss, peak_cswap = max(peak_fp, fp), max(peak_rss, rss), max(peak_cswap, cswap)
            peak_swap = max(peak_swap, psutil.swap_memory().used)
            if fp >= cap:
                killed = True
                _kill_tree(ps)
                break
            time.sleep(poll_s)
        rc = proc.wait()
        err.seek(0)
        tail = err.read()[-4000:].decode("utf-8", "replace")
    return {"returncode": rc, "killed_at_cap": killed, "peak_footprint_gb": peak_fp / 1e9,
            "peak_rss_gb": peak_rss / 1e9, "peak_child_swap_gb": peak_cswap / 1e9, "swap_measured": measured,
            "swap_used_start_gb": swap0 / 1e9, "peak_swap_used_gb": peak_swap / 1e9, "stderr_tail": tail}


def child_status(r: dict) -> str:
    """'ok' | 'oom' theo OOM_DEFINITION; lỗi khác của tiến trình con thì ném RuntimeError (không ghi là oom)."""
    rc = r["returncode"]
    if r["killed_at_cap"] or rc == CHILD_MEMORY_ERROR_RC or (rc != 0 and "MemoryError" in r["stderr_tail"]):
        return "oom"
    if hasattr(signal, "SIGKILL") and rc == -signal.SIGKILL:
        return "oom"
    if rc == 0:
        return "ok"
    raise RuntimeError(f"tiến trình Pandas lỗi rc={rc}:\n{r['stderr_tail']}")


def _child_env() -> dict:
    src = str(Path(__file__).resolve().parents[2])           # .../src, để `python -m bdwf...` chạy được ở mọi nơi
    old = os.environ.get("PYTHONPATH")
    return {**os.environ, "PYTHONPATH": src + (os.pathsep + old if old else "")}


def e2_pandas_once(local_paths: list[Path], rules_path: str | Path, mem_cap_gb: float = 7.0,
                   poll_s: float = 0.2) -> dict:
    """Một lần đo Pandas trong tiến trình con. Danh sách file truyền qua file tạm (mức 80 GB có ~15k đường dẫn)."""
    with tempfile.TemporaryDirectory(prefix="bdwf-e2-") as d:
        files, out = Path(d) / "files.txt", Path(d) / "out.json"
        files.write_text("\n".join(str(p) for p in local_paths), encoding="utf-8")
        cmd = [sys.executable, "-m", "bdwf.experiments.e2_job", "child-pandas", "--files", str(files),
               "--rules", str(rules_path), "--out", str(out)]
        r = run_child(cmd, mem_cap_gb, poll_s, env=_child_env())
        status = child_status(r)
        res = json.loads(out.read_text(encoding="utf-8")) if status == "ok" else {}
    return {"seconds": res.get("seconds"), "peak_rss_gb": r["peak_rss_gb"], "status": status,
            "n_rows_out": res.get("n_rows_out"), "checksum": res.get("checksum"),
            "peak_footprint_gb": r["peak_footprint_gb"], "peak_child_swap_gb": r["peak_child_swap_gb"],
            "swap_measured": r["swap_measured"], "killed_at_cap": r["killed_at_cap"], "returncode": r["returncode"],
            "swap_used_start_gb": r["swap_used_start_gb"], "peak_swap_used_gb": r["peak_swap_used_gb"]}


def _child_main(files: Path, rules_path: Path, out: Path) -> int:
    from bdwf.spark.rules import load_rules           # chỉ cần yaml, không kéo pyspark

    paths = [Path(p) for p in files.read_text(encoding="utf-8").splitlines() if p]
    rules = load_rules(rules_path)
    try:
        with Timer() as t:
            cs = pandas_checksum(pandas_job(paths, rules))
    except MemoryError:
        return CHILD_MEMORY_ERROR_RC
    out.write_text(json.dumps({"seconds": t.seconds, "n_rows_out": cs["n_groups"], "checksum": cs}), encoding="utf-8")
    return 0


def e2_spark_once(spark, hdfs_paths: list[str], rules: dict) -> dict:
    with Timer() as t:
        cs = spark_checksum(spark_job(spark, hdfs_paths, rules))
    return {"seconds": t.seconds, "peak_rss_gb": None, "status": "ok", "n_rows_out": cs["n_groups"], "checksum": cs}


# ---------- file của mức, bản sao cục bộ ----------

class LevelFile(NamedTuple):
    key: str
    hdfs_path: str
    size_bytes: int


class InsufficientSpace(RuntimeError):
    """Ổ không đủ chỗ cho phần còn phải tải cộng phần chừa lại (--reserve-gb). `plan`: số liệu kiểm chỗ trống."""

    def __init__(self, msg: str, plan: dict):
        super().__init__(msg)
        self.plan = plan


def e2_dir_problem(path: str | Path, mounts: list[tuple[str, str]]) -> str | None:
    """Lý do từ chối thư mục E2 (None = dùng được). `mounts` = [(mount point, fstype)] (vd. từ
    psutil.disk_partitions(all=True)); mount chứa `path` là mount point dài nhất là tiền tố của nó. Từ chối khi
    mount đó là ổ Windows (9p, v9fs, drvfs, fuse.*) hoặc `path` nằm dưới /workspace hay /mnt/ (repo trong OneDrive).
    Trong container BDWF_E2_DIR luôn là /e2, nên kiểu mount mới cho biết thư mục host thật nằm ở đâu."""
    p = posixpath.normpath(str(path).replace(os.sep, "/"))
    if p == "/workspace" or p.startswith(("/workspace/", "/mnt/")):
        return f"{p} nằm dưới /workspace hoặc /mnt/ (ổ Windows/OneDrive)"
    inside = [(mp, fs) for mp, fs in mounts if p == mp or p.startswith(mp.rstrip("/") + "/")]
    if inside:
        mp, fs = max(inside, key=lambda m: len(m[0]))
        if fs in WINDOWS_FS_TYPES or fs.startswith("fuse"):
            return f"{p} nằm trên mount {mp} kiểu {fs} (ổ Windows qua WSL)"
    return None


def level_manifests(level: int, manifests_dir: str | Path = "results/manifests") -> list[Path]:
    found = sorted(Path(manifests_dir).glob(f"ladder_{int(level)}_node-*.csv"))
    if not found:
        raise FileNotFoundError(f"không có {manifests_dir}/ladder_{level}_node-*.csv")
    return found


def level_files(level: int, manifests_dir: str | Path = "results/manifests") -> list[LevelFile]:
    """Hợp các dòng của ladder_<mức>_node-*.csv, bỏ trùng key (giữ thứ tự). Không lọc theo status (dòng là 'planned')."""
    out, seen = [], set()
    for m in level_manifests(level, manifests_dir):
        with open(m, encoding="utf-8", newline="") as fh:
            for r in csv.DictReader(fh):
                if r["key"] not in seen:
                    seen.add(r["key"])
                    out.append(LevelFile(r["key"], r["hdfs_path"], int(r["size_bytes"])))
    return out


def local_path(e2_dir: str | Path, f: LevelFile) -> Path:
    return Path(e2_dir) / "psv" / posixpath.basename(f.hdfs_path)


def _present(path: Path, size: int) -> bool:
    return path.is_file() and path.stat().st_size == size


def missing_local(files: list[LevelFile], e2_dir: str | Path) -> list[LevelFile]:
    return [f for f in files if not _present(local_path(e2_dir, f), f.size_bytes)]


def _fetch_one(f: LevelFile, local: Path, hdfs) -> str | None:
    """Tải về `<local>.part`, kiểm size rồi đổi tên. Trả None nếu được, chuỗi lỗi nếu không (không để lại .part)."""
    part = Path(str(local) + ".part")
    stale = [part, Path(str(part) + "._COPYING_")]        # lần trước bị ngắt: `hdfs dfs -get` từ chối đích đã có
    try:
        for p in stale:
            p.unlink(missing_ok=True)
        hdfs.get(f.hdfs_path, part)
        got = part.stat().st_size
        if got != f.size_bytes:
            raise RuntimeError(f"size {got} != manifest {f.size_bytes}")
        os.replace(part, local)
        return None
    except Exception as e:  # noqa: BLE001 - ghi lỗi từng file, chạy tiếp các file khác
        for p in stale:
            p.unlink(missing_ok=True)
        return f"{f.hdfs_path}: {e}"


def fetch_level(files: list[LevelFile], e2_dir: str | Path, hdfs, reserve_gb: float = 20.0,
                check_dirs: list[Path] = (), workers: int = 1,
                disk_free: Callable[[Path], int] = lambda p: shutil.disk_usage(p).free,
                log: Callable[[str], None] = print) -> dict:
    """Chép các file của mức từ HDFS về `<e2_dir>/psv/` (chạy lại được: file đúng size thì bỏ qua). Trước khi tải, so
    chỗ trống nhỏ nhất của `<e2_dir>/psv` và `check_dirs` với phần còn phải tải; thiếu hơn `reserve_gb` thì ném
    InsufficientSpace. Trong WSL, `df` của ext4 báo dung lượng ảo (~1 TB) của ext4.vhdx, nên phải kiểm thêm một
    thư mục trên ổ Windows thật (vd. /workspace)."""
    psv = Path(e2_dir) / "psv"
    psv.mkdir(parents=True, exist_ok=True)
    todo = missing_local(files, e2_dir)
    to_fetch = sum(f.size_bytes for f in todo)
    free = {str(d): disk_free(d) for d in [psv, *check_dirs]}
    for d, b in free.items():
        log(f"chỗ trống {d}: {b / 1e9:.2f} GB")
    log(f"mức có {len(files)} file; đã có {len(files) - len(todo)}; còn phải tải {len(todo)} file = "
        f"{to_fetch / 1e9:.2f} GB")
    min_dir = min(free, key=free.get)
    room = free[min_dir] - to_fetch
    plan = {"n_to_fetch": len(todo), "to_fetch_bytes": to_fetch, "free_bytes": free, "min_free_dir": min_dir,
            "room_after_bytes": room, "reserve_gb": reserve_gb}
    if room < reserve_gb * 1e9:
        raise InsufficientSpace(f"sau khi tải chỉ còn {room / 1e9:.2f} GB < reserve {reserve_gb} GB (--reserve-gb); "
                                "dừng ở mức nhỏ hơn hoặc dọn ổ", plan)
    failed: list[str] = []
    with ThreadPoolExecutor(max(1, workers), thread_name_prefix="e2-fetch") as pool:
        for i, err in enumerate(pool.map(lambda f: _fetch_one(f, local_path(e2_dir, f), hdfs), todo), 1):
            if err:
                failed.append(err)
                log(f"LỖI {err}")
            if i % 100 == 0 or i == len(todo):
                log(f"{i}/{len(todo)} file, lỗi {len(failed)}")
    rep = {**plan, "n_files": len(files), "n_present": len(files) - len(todo), "n_fetched": len(todo) - len(failed),
           "n_failed": len(failed), "failed": failed}
    log(f"xong: tải {rep['n_fetched']}, có sẵn {rep['n_present']}, lỗi {rep['n_failed']}")
    return rep


# ---------- một lần đo, lặp 1 + n lần ----------

def e2_level(level: int, engine: str, *, spark=None, manifests_dir: str | Path = "results/manifests",
             e2_dir: str | Path | None = None, rules_path: str | Path = RULES_PATH, mem_cap_gb: float = 7.0,
             poll_s: float = 0.2) -> dict:
    """Một lần đo job E2 ở `level` bằng `engine` ('pandas': bản sao cục bộ trong `e2_dir`; 'spark': `hdfs://` +
    hdfs_path, cần `spark`). Trả seconds, peak_rss_gb, status ('ok' | 'oom'), n_rows_out, checksum (+ số đo phụ)."""
    files = level_files(level, manifests_dir)
    if engine == "pandas":
        return e2_pandas_once([local_path(e2_dir, f) for f in files], rules_path, mem_cap_gb, poll_s)
    if engine == "spark":
        from bdwf.spark.rules import load_rules

        return e2_spark_once(spark, ["hdfs://" + f.hdfs_path for f in files], load_rules(rules_path))
    raise ValueError(f"engine phải là 'pandas' hoặc 'spark', nhận {engine!r}")


def _is_number(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def repeat_level(fn: Callable[[], dict], n_measured: int = 3) -> dict:
    """Như `run_repeated` (1 lần đầu ghi riêng + n lần đo, mỗi lần có start/end UTC) nhưng: thời gian runner ghi là
    `wall_seconds` (không ghi đè metric `seconds` của job), và lần đầu không 'ok' thì dừng luôn (không đo thêm).
    Lần sau bị oom vẫn ghi lại; status của mức = 'oom' nếu có bất kỳ lần nào oom. summary chỉ gồm metric là số ở
    MỌI lần (cần đủ 1 + n lần)."""
    if n_measured < 3:
        raise ValueError("n_measured phải >= 3 (1 lần đầu + >= 3 lần đo)")
    records = []
    for i in range(n_measured + 1):
        start = now_utc_iso()
        with Timer() as t:
            m = fn()
        records.append({"start_utc": start, "end_utc": now_utc_iso(), "wall_seconds": t.seconds, "metrics": m})
        if i == 0 and m["status"] != "ok":
            break
    summary = {}
    if len(records) == n_measured + 1:
        for name in records[0]["metrics"]:
            vals = [r["metrics"].get(name) for r in records]
            if all(_is_number(v) for v in vals):
                summary[name] = summarize_runs([float(v) for v in vals])
        summary["wall_seconds"] = summarize_runs([r["wall_seconds"] for r in records])
    oks = [r["metrics"]["checksum"] for r in records if r["metrics"]["status"] == "ok"]
    return {"status": "ok" if all(r["metrics"]["status"] == "ok" for r in records) else "oom",
            "first_run": records[0], "runs": records[1:], "summary": summary,
            "checksum": oks[0] if oks else None,
            "runs_checksums_agree": all(not checksum_disagreements(oks[0], c) for c in oks[1:]) if oks else None}


# ---------- kết quả, tóm tắt, hình ----------

def load_records(results_dir: str | Path = "results") -> list[tuple[str, dict]]:
    """[(tên file, bản ghi)] của results/E2/*.json có experiment == "E2" (bỏ network.json, JSON hỏng...), sắp theo tên."""
    out = []
    for p in sorted((Path(results_dir) / "E2").glob("*.json")):
        try:
            rec = json.loads(p.read_text(encoding="utf-8"))
        except ValueError:
            continue
        if isinstance(rec, dict) and rec.get("experiment") == "E2":
            out.append((p.name, rec))
    return out


def oom_result_below(results_dir: str | Path, engine: str, level: int) -> str | None:
    """Tên file kết quả đầu tiên của cùng engine ở mức NHỎ HƠN `level` có status 'oom', không có thì None."""
    for name, rec in load_records(results_dir):
        c = rec.get("config", {})
        if c.get("engine") == engine and int(c.get("level", 10**9)) < int(level) \
                and rec.get("metrics", {}).get("status") == "oom":
            return name
    return None


def level_agreement(records: list[tuple[str, dict]]) -> tuple[dict[int, bool | None], list[str]]:
    """Mỗi mức: True nếu MỌI cặp (bản ghi Pandas ok, bản ghi Spark ok) có checksum khớp, False nếu có cặp lệch,
    None nếu thiếu một engine. Kèm danh sách chỗ lệch để in cảnh báo."""
    by: dict[int, dict[str, list]] = {}
    for name, rec in records:
        m, c = rec["metrics"], rec["config"]
        if m.get("status") == "ok" and m.get("checksum"):
            by.setdefault(int(c["level"]), {}).setdefault(c["engine"], []).append((name, m["checksum"]))
    agree, problems = {}, []
    for level in sorted({int(r["config"]["level"]) for _, r in records}):
        e = by.get(level, {})
        if not e.get("pandas") or not e.get("spark"):
            agree[level] = None
            continue
        bad = [f"mức {level}: {pn} vs {sn}: {d}" for pn, pc in e["pandas"] for sn, sc in e["spark"]
               for d in checksum_disagreements(pc, sc)]
        agree[level], problems = not bad, problems + bad
    return agree, problems


def summary_rows(records: list[tuple[str, dict]]) -> list[dict]:
    """Một dòng mỗi (file, metric) của `summary`. Bản ghi không có summary (oom ở lần đầu): một dòng mỗi metric số của
    lần đầu (chỉ first_run); skipped_after_oom: một dòng với metric rỗng. Không bỏ bản ghi oom nào."""
    agree, _ = level_agreement(records)
    rows = []
    for name, rec in records:
        c, m = rec["config"], rec["metrics"]
        base = {"result_file": name, "timestamp_utc": rec.get("timestamp_utc"), "git_commit": rec.get("git_commit"),
                "git_dirty": rec.get("git_dirty"), "engine": c["engine"], "level": c["level"],
                "total_gb": c["total_bytes"] / 1e9, "spark_packing": c.get("spark_packing"), "status": m["status"],
                "engines_agree": agree.get(int(c["level"])), "metric": "", "first_run": None, "mean": None,
                "std": None, "n_measured": None}
        if m.get("summary"):
            rows += [{**base, "metric": k, **s} for k, s in m["summary"].items()]
        elif m.get("first_run"):
            fr = m["first_run"]
            vals = {k: v for k, v in fr["metrics"].items() if _is_number(v)} | {"wall_seconds": fr["wall_seconds"]}
            rows += [{**base, "metric": k, "first_run": v} for k, v in vals.items()]
        else:
            rows.append(base)
    return rows


def write_summary_csv(results_dir: str | Path = "results", log: Callable[[str], None] = print) -> Path:
    records = load_records(results_dir)
    for p in level_agreement(records)[1]:
        log(f"CẢNH BÁO: hai engine cho kết quả khác nhau, {p}")
    out = Path(results_dir) / "E2" / "summary.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=SUMMARY_COLUMNS)
        w.writeheader()
        w.writerows(summary_rows(records))
    return out


def plot_e2(results_dir: str | Path, png_path: str | Path) -> None:
    """Thời gian job theo dung lượng mức (log-log), mỗi đường một (engine, packing), lấy bản ghi mới nhất mỗi mức.
    Điểm ok: mean ± std của `seconds`. oom: dấu X đỏ tại thời gian đến lúc bị dừng (wall_seconds của lần oom đầu),
    ghi RAM đỉnh. skipped_after_oom: vạch đứng chấm chấm, ghi chú "bỏ qua sau OOM"."""
    from bdwf.experiments.plots import _pyplot, _save

    plt = _pyplot()
    latest: dict[tuple, dict] = {}
    for _, rec in load_records(results_dir):                  # sắp theo tên file = theo thời gian: bản sau đè bản trước
        c = rec["config"]
        latest[(c["engine"], c.get("spark_packing"), int(c["level"]))] = rec
    fig, ax = plt.subplots(figsize=(7.5, 5))
    series = sorted({(e, p) for e, p, _ in latest}, key=lambda s: (s[0], s[1] or ""))
    for engine, packing in series:
        label = engine if engine == "pandas" else f"spark ({packing})"
        pts = sorted((lv, r) for (e, p, lv), r in latest.items() if (e, p) == (engine, packing))
        ok = [(r["config"]["total_bytes"] / 1e9, r["metrics"]["summary"]["seconds"]) for _, r in pts
              if r["metrics"]["status"] == "ok" and "seconds" in r["metrics"].get("summary", {})]
        if ok:
            ax.errorbar([x for x, _ in ok], [s["mean"] for _, s in ok], yerr=[s["std"] for _, s in ok],
                        marker="o", capsize=3, label=label)
        for _, r in pts:
            x, m = r["config"]["total_bytes"] / 1e9, r["metrics"]
            if m["status"] == "oom":
                bad = next(run for run in [m["first_run"], *m["runs"]] if run["metrics"]["status"] == "oom")
                # oom = RSS+swap chạm giới hạn mem_cap_gb của bản ghi (OOM_DEFINITION), không phải "hết RAM" máy
                cap = r["config"].get("mem_cap_gb")
                cap_txt = f"chạm giới hạn RAM {cap:g} GB (oom)" if cap is not None else "chạm giới hạn RAM (oom)"
                ax.scatter([x], [bad["wall_seconds"]], marker="X", s=120, color="red", zorder=5,
                           label=f"{label}: {cap_txt}")
                peak = bad["metrics"].get("peak_footprint_gb", bad["metrics"]["peak_rss_gb"])
                ax.annotate(f"{cap_txt}: RSS+swap đỉnh {peak:.1f} GB", (x, bad["wall_seconds"]),
                            textcoords="offset points", xytext=(6, 6), fontsize=8, color="red")
            elif m["status"] == "skipped_after_oom":
                ax.axvline(x, color="grey", ls=":", lw=1)
                ax.annotate(f"{label}: bỏ qua sau OOM", (x, 0.02), xycoords=("data", "axes fraction"),
                            rotation=90, fontsize=8, color="grey", ha="right")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("Dung lượng mức (GB, tổng size_bytes của manifest)")
    ax.set_ylabel("Thời gian job (s)")
    ax.set_title("E2: Pandas một máy vs Spark cụm 3 node")
    handles, labels = ax.get_legend_handles_labels()
    uniq = dict(zip(labels, handles))
    if uniq:
        ax.legend(uniq.values(), uniq.keys(), fontsize=8)
    _save(fig, png_path)


# ---------- CLI ----------

def _host_memory() -> dict:
    vm, sw = psutil.virtual_memory(), psutil.swap_memory()
    return {"ram_total_gb": vm.total / 1e9, "ram_available_gb": vm.available / 1e9,
            "swap_total_gb": sw.total / 1e9, "swap_used_gb": sw.used / 1e9}


def _cmd_run(a, ap) -> int:
    if a.n_measured < 3:
        ap.error("--n-measured phải >= 3")
    try:
        files = level_files(a.level, a.manifests_dir)
        manifests = level_manifests(a.level, a.manifests_dir)
        network = json.loads(a.network_json.read_text(encoding="utf-8")) if a.network_json else None
    except (OSError, KeyError, ValueError) as e:
        ap.error(f"không đọc được manifest/network-json: {e!r}")
    config = {"engine": a.engine, "level": a.level, "n_files": len(files),
              "total_bytes": sum(f.size_bytes for f in files), "manifests": [str(m) for m in manifests],
              "rules": str(a.rules), "n_measured": a.n_measured, "measurement": MEASUREMENT, "network": network,
              "spark_packing": a.spark_packing if a.engine == "spark" else None}
    if a.engine == "pandas":
        if not a.e2_dir:
            ap.error("thiếu --e2-dir (hoặc biến BDWF_E2_DIR)")
        config |= {"cluster": PANDAS_CLUSTER, "data_location": str(Path(a.e2_dir) / "psv"),
                   "mem_cap_gb": a.mem_cap_gb, "poll_s": a.poll_s, "oom_definition": OOM_DEFINITION,
                   "host_memory_at_start": _host_memory()}
        skipped_by = oom_result_below(a.out_dir, "pandas", a.level)
        if skipped_by:
            print(f"Pandas đã hết RAM ở mức nhỏ hơn ({skipped_by}): ghi skipped_after_oom, không chạy")
            metrics = {"status": "skipped_after_oom", "after_oom_result": skipped_by, "first_run": None, "runs": [],
                       "summary": {}, "checksum": None}
            print(f"đã ghi {write_result('E2', config, metrics, out_dir=a.out_dir)}")
            print(f"đã dựng {write_summary_csv(a.out_dir)}")
            return 0
        missing = missing_local(files, a.e2_dir)
        if missing:
            ap.error(f"bản sao cục bộ thiếu/sai size {len(missing)}/{len(files)} file (vd. "
                     f"{local_path(a.e2_dir, missing[0])}); chạy `fetch --level {a.level}` trước")
        result = repeat_level(lambda: e2_level(a.level, "pandas", manifests_dir=a.manifests_dir, e2_dir=a.e2_dir,
                                               rules_path=a.rules, mem_cap_gb=a.mem_cap_gb, poll_s=a.poll_s),
                              a.n_measured)
    else:
        if a.network_json is None:
            print(NETWORK_WARNING)
        from bdwf.spark.session import get_spark

        spark = get_spark("e2_job")
        apply_packing(spark, a.spark_packing)
        result = repeat_level(lambda: e2_level(a.level, "spark", spark=spark, manifests_dir=a.manifests_dir,
                                               rules_path=a.rules), a.n_measured)
        node_config = spark_node_config(spark)                 # sau khi chạy job: executor đã đăng ký
        label = cluster_label(node_config["spark_master"], node_config["executors"])
        print(f"cụm: {label} ({len({e['host'] for e in node_config['executors']})} host executor)")
        config |= {"cluster": label, "data_location": "hdfs", "spark_master": node_config["spark_master"],
                   "node_config": node_config, "spark_app_id": spark.sparkContext.applicationId}
    if result["runs_checksums_agree"] is False:
        print("CẢNH BÁO: checksum giữa các lần chạy khác nhau")
    print(f"status: {result['status']}")
    print(f"đã ghi {write_result('E2', config, result, out_dir=a.out_dir)}")
    print(f"đã dựng {write_summary_csv(a.out_dir)}")
    return 0


def _cmd_fetch(a, ap) -> int:
    """Mỗi lần gọi ghi một bản ghi `<out-dir>/E2_fetch/*.json` (kể cả khi từ chối): số liệu kiểm chỗ trống, quyết
    định, số file tải/có sẵn/lỗi và thời gian. Thư mục riêng nên bảng tóm tắt E2 không đọc nhầm."""
    if not a.e2_dir:
        ap.error("thiếu --e2-dir (hoặc biến BDWF_E2_DIR)")
    from bdwf.ingest.hdfs import HdfsCli

    try:
        files, manifests = level_files(a.level, a.manifests_dir), level_manifests(a.level, a.manifests_dir)
    except (OSError, KeyError, ValueError) as e:
        ap.error(f"không đọc được manifest: {e!r}")
    posix = os.name == "posix"
    resolved = os.path.realpath(a.e2_dir) if posix else str(a.e2_dir)
    mounts = [(m.mountpoint, m.fstype) for m in psutil.disk_partitions(all=True)] if posix else []
    config = {"level": a.level, "n_files": len(files), "total_bytes": sum(f.size_bytes for f in files),
              "manifests": [str(m) for m in manifests], "e2_dir": str(a.e2_dir), "e2_dir_resolved": resolved,
              "reserve_gb": a.reserve_gb, "check_dirs": [str(d) for d in a.host_fs], "workers": a.workers}

    def record(metrics: dict) -> None:
        print(f"đã ghi {write_result('E2_fetch', config, metrics, out_dir=a.out_dir)}")

    problem = e2_dir_problem(resolved, mounts)
    if problem:
        print(f"TỪ CHỐI: thư mục E2 phải nằm trên ext4 của WSL (vd. /home/<user>/bdwf-e2): {problem}")
        record({"decision": "refused_path", "reason": problem})
        return 2
    with Timer() as t:
        try:
            rep = fetch_level(files, a.e2_dir, HdfsCli(), a.reserve_gb, check_dirs=a.host_fs, workers=a.workers)
        except InsufficientSpace as e:
            print(f"TỪ CHỐI: {e}")
            record({"decision": "refused_space", "reason": str(e), **e.plan})
            return 2
    record({"decision": "ok", **rep, "seconds": t.seconds})
    return 1 if rep["n_failed"] else 0


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description="E2: Pandas một máy vs Spark cụm khi dữ liệu tăng")
    sub = ap.add_subparsers(dest="cmd", required=True)
    e2_default = os.environ.get("BDWF_E2_DIR")

    f = sub.add_parser("fetch", help="chép file của mức từ HDFS về $BDWF_E2_DIR/psv (chạy lại được)")
    f.add_argument("--level", type=int, required=True)
    f.add_argument("--e2-dir", default=e2_default)
    f.add_argument("--manifests-dir", type=Path, default=Path("results/manifests"))
    f.add_argument("--reserve-gb", type=float, default=20.0)
    f.add_argument("--host-fs", type=Path, action="append", default=None,
                   help="thư mục trên ổ Windows thật để kiểm chỗ trống (mặc định: thư mục hiện tại, /workspace = C:)")
    f.add_argument("--workers", type=int, default=1, help="số lệnh `hdfs dfs -get` chạy song song")
    f.add_argument("--out-dir", type=Path, default=Path("results"), help="ghi bản ghi vào <out-dir>/E2_fetch/")

    r = sub.add_parser("run", help="đo một mức bằng một engine (1 lần đầu + n lần đo), ghi results/E2/*.json")
    r.add_argument("--engine", choices=["pandas", "spark"], required=True)
    r.add_argument("--level", type=int, required=True)
    r.add_argument("--n-measured", type=int, default=3)
    r.add_argument("--mem-cap-gb", type=float, default=7.0)
    r.add_argument("--poll-s", type=float, default=0.2)
    r.add_argument("--spark-packing", choices=PACKINGS, default="default")
    r.add_argument("--network-json", type=Path)
    r.add_argument("--e2-dir", default=e2_default)
    r.add_argument("--manifests-dir", type=Path, default=Path("results/manifests"))
    r.add_argument("--rules", type=Path, default=RULES_PATH)
    r.add_argument("--out-dir", type=Path, default=Path("results"))

    s = sub.add_parser("summary", help="dựng lại results/E2/summary.csv")
    s.add_argument("--out-dir", type=Path, default=Path("results"))
    p = sub.add_parser("plot", help="vẽ results/figures/e2.png (cần matplotlib)")
    p.add_argument("--out-dir", type=Path, default=Path("results"))
    p.add_argument("--png", type=Path, default=Path("results/figures/e2.png"))

    c = sub.add_parser("child-pandas", help="nội bộ: tiến trình con chạy pandas_job (do `run` gọi)")
    c.add_argument("--files", type=Path, required=True)
    c.add_argument("--rules", type=Path, required=True)
    c.add_argument("--out", type=Path, required=True)

    a = ap.parse_args(argv)
    if a.cmd == "child-pandas":
        return _child_main(a.files, a.rules, a.out)
    if a.cmd == "fetch":
        a.host_fs = a.host_fs or [Path.cwd()]
        return _cmd_fetch(a, f)
    if a.cmd == "run":
        return _cmd_run(a, r)
    if a.cmd == "summary":
        print(f"đã dựng {write_summary_csv(a.out_dir)}")
        return 0
    plot_e2(a.out_dir, a.png)
    print(a.png)
    return 0


if __name__ == "__main__":
    sys.exit(main())
