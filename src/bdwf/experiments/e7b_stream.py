"""Code nhóm viết (không thuộc thuml).

E7b: chạy và đo dự báo streaming toàn mạng (`bdwf.streaming.network_stream_job`, Main Proposed P-V5) trên node-1.
Không import pyspark: điều phối spark-submit và producer bằng subprocess, dùng lại các hàm đo của E7a (`e7_stream`).

Chạy trong bdwf-tools (cwd /workspace), Kafka đang chạy và có topic observations:

    python -m bdwf.experiments.e7b_stream smoke                     # ~3 phút: 12 mốc, đối chiếu batch
    python -m bdwf.experiments.e7b_stream faults                    # trùng, sai thứ tự, thiếu, trễ
    python -m bdwf.experiments.e7b_stream recovery                  # kill -9 giữa chừng rồi chạy tiếp
    python -m bdwf.experiments.e7b_stream bench                     # 2 mức tải x (1 lần đầu + 3 lần đo)
    python -m bdwf.experiments.e7b_stream summary                   # results/benchmarks/E7b/{summary,checks}.csv

Đơn vị: một cửa sổ mạng = một dự báo [8, 176] cho cả 22 trạm = 22 bản tin Kafka. Bảng luôn ghi riêng hai đơn vị.
Warm-up: WARMUP_STEPS mốc gửi dồn rồi nghỉ WARMUP_PAUSE giây (mô hình nạp xong trong lúc này); cửa sổ warm-up và dòng thật
lẫn trong micro-batch warm-up bị loại khỏi mọi số đo (`latency_stats`, R18).
Đối chiếu: `batch_forecasts` dựng lại từng cửa sổ từ data/vn_3h (không qua Kafka/Spark/state) rồi chạy cùng checkpoint.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import signal
import socket
import statistics
import subprocess
import sys
import time
from functools import lru_cache
from pathlib import Path

import numpy as np
import pandas as pd

from bdwf.common.channels import CHANNELS
from bdwf.common.results import result_directory, write_result
from bdwf.common.splits import LOOKBACK
from bdwf.experiments.e7_stream import (DFS_REPL_CONF, KEPT_UP_RULE, NOTE, START, STEP_S, _stamp, _stop, _trigger_s,
                                        _wait_started, idle_stop_for, latency_stats, producer_cmd, steps_end,
                                        written_path)
from bdwf.streaming.faults import SCENARIOS
from bdwf.streaming.network_state import COUNTERS, MAX_GAP

JOB = "/workspace/src/bdwf/streaming/network_stream_job.py"
DATA, MODEL = "/workspace/data/vn_3h", "/workspace/checkpoints/P-V5_h8_l96"
ROOT = "/e2/e7b"                                     # ext4 của host, còn lại khi container bị tạo lại
HDFS_ROOT = "hdfs:///predictions/e7b"
LEVELS = {3600: 56, 36000: 560, 360000: 5600}        # hệ số phát lại -> số mốc thật, ~168 s mỗi lần như E7a
DEFAULT_LEVELS = (3600, 360000)
WARMUP_STEPS = LOOKBACK + MAX_GAP                    # dư 2 mốc: khoảng thiếu ngắn ở mép trái cửa sổ có đủ điểm neo
WARMUP_PAUSE = 40.0                                  # smoke 16/12/2026: micro-batch warm-up mất 19,8 giây
STEP_TIMEOUT = 15.0
TASK_CPUS, BATCH_SIZE = 2, 16                        # như E5b
TOLERANCE = 1e-4                                     # z-score, như E5b
CHECK_SPEED = 3600
LATENCY_SCOPE = ("latency = processed_at - sent_at của bản tin tới cuối của mốc (gắn sau forward, như E7a); "
                 "commit_latency = micro-batch ghi xong cả hai sink - sent_at")
REFERENCE = "dựng cửa sổ từ data/vn_3h bằng numpy, bỏ ô nội suy cần quan trắc sau mốc cuối, forward TorchScript một tiến trình"


# ---------- hàm thuần ----------

def read_station_files(folder: str, stations: list[str]) -> tuple[pd.DataFrame, np.ndarray]:
    """Bản sao cục bộ (một dòng mỗi trạm) -> (một dòng mỗi cửa sổ mạng, sắp theo ts_last; y (N, S, H*8) với trục trạm
    theo đúng thứ tự `stations` của checkpoint)."""
    n_stations = len(stations)
    files = sorted(Path(folder).glob("part-*.parquet"))
    if not files:
        raise ValueError(f"chưa có dự báo nào trong {folder}")
    rows = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    rows["idx"] = rows["station"].map({s: i for i, s in enumerate(stations)})
    rows = rows.sort_values(["ts_last", "idx"]).reset_index(drop=True)
    sizes = rows.groupby("ts_last").agg(n=("station", "size"), unique=("idx", "nunique"))
    if not ((sizes["n"] == n_stations) & (sizes["unique"] == n_stations)).all():
        raise ValueError(f"có cửa sổ mạng không đúng {n_stations} trạm (thiếu trạm hoặc dự báo trùng)")
    y = np.stack(rows["y"].to_numpy()).reshape(len(sizes), n_stations, -1)
    return rows.iloc[::n_stations].drop(columns=["station", "idx", "y"]).reset_index(drop=True), y


def backlog_stats(sent: np.ndarray, processed: np.ndarray) -> dict:
    """Tồn đọng tính theo cửa sổ mạng: đã gửi đủ bản tin nhưng chưa có dự báo. `max` xét ngay trước mỗi lần hoàn thành;
    `at_end` là lúc producer gửi xong."""
    sent, processed = np.sort(sent), np.sort(processed)
    before = np.searchsorted(sent, processed, side="right") - np.searchsorted(processed, processed, side="left")
    return {"backlog_max_windows": int(before.max()),
            "backlog_at_end_windows": int(len(sent) - np.searchsorted(processed, sent[-1], side="right"))}


def network_metrics(pred: pd.DataFrame, progress: list[dict], trigger_s: float, n_stations: int) -> dict:
    """Số đo trên các cửa sổ thật ngoài warm-up. Tốc độ theo bản tin = theo cửa sổ mạng x số trạm (luồng không lỗi)."""
    s = latency_stats(pred, progress, trigger_s)
    warm_batches = set(pred.loc[pred["warmup"], "batch_id"])
    live = pred[~pred["batch_id"].isin(warm_batches)]
    done = {p["batchId"]: pd.Timestamp(p["timestamp"]).timestamp() + p["durationMs"]["triggerExecution"] / 1000
            for p in progress}
    commit = (live["batch_id"].map(done) - live["sent_at"]).dropna()
    busy = [p for p in progress if p["batchId"] in set(live["batch_id"])]
    busy_s = sum(p["durationMs"]["triggerExecution"] for p in busy) / 1000
    s.pop("send_rate_msg_s")                              # E7a lấy N / (N - 1 khoảng); ở đây chia đúng số khoảng
    span = live["sent_at"].max() - live["sent_at"].min()
    rate = (len(live) - 1) / span if span > 0 else None
    windows_per_s = s.pop("throughput_msg_s")
    return {"input_network_windows_per_s": rate, "input_msg_per_s": rate and rate * n_stations,
            "throughput_network_windows_per_s": windows_per_s, "throughput_msg_per_s": windows_per_s * n_stations,
            "busy_msg_per_s": sum(p["numInputRows"] for p in busy) / busy_s if busy_s else None, **s,
            "commit_latency_p50_s": float(commit.quantile(.5)) if len(commit) else None,
            "commit_latency_p95_s": float(commit.quantile(.95)) if len(commit) else None,
            **backlog_stats(live["sent_at"].to_numpy(), live["processed_at"].to_numpy())}


def refill(values: np.ndarray, mask: np.ndarray, max_gap: int = MAX_GAP) -> np.ndarray:
    """Nội suy lại khoảng thiếu <= max_gap từ các ô mask = 1 (dùng khi có bản tin bị mất); còn lại = 0."""
    out = np.where(mask > 0, values, 0.0).astype(np.float64)
    for c in range(values.shape[1]):
        idx = np.flatnonzero(mask[:, c] > 0)
        for a, b in zip(idx[:-1], idx[1:]):
            if 1 < b - a <= max_gap + 1:
                out[a:b, c] = values[a, c] + (float(values[b, c]) - values[a, c]) * np.arange(b - a) / (b - a)
    return out.astype(np.float32)


def known_window(values: np.ndarray, mask: np.ndarray) -> np.ndarray:
    """Bỏ các ô nội suy ở cuối mỗi token: điểm neo bên phải nằm sau mốc phát nên lúc đó chưa biết
    (cùng quy tắc với demo/weather_inference.py)."""
    trailing = ~np.logical_or.accumulate(mask[::-1] > 0, axis=0)[::-1]
    return np.where(trailing, 0.0, values).astype(np.float32)


def batch_windows(arr, ends: np.ndarray, lost: tuple = ()) -> np.ndarray:
    """(N, 96, S*8) cho các chỉ số mốc cuối `ends`; `lost` = ((trạm, epoch giây), ...) bản tin mất."""
    lo = int(ends.min()) - WARMUP_STEPS
    values, mask = arr.values[lo:int(ends.max()) + 1], arr.mask[lo:int(ends.max()) + 1]
    if lost:
        mask = mask.copy()
        epochs = arr.ts[lo:].as_unit("s").asi8[:len(mask)]
        for station, ts in lost:
            s = arr.stations.index(station)
            mask[np.searchsorted(epochs, ts), s * len(CHANNELS):(s + 1) * len(CHANNELS)] = 0
        values = refill(values, mask)
    return np.stack([known_window(values[e - lo - LOOKBACK + 1:e - lo + 1], mask[e - lo - LOOKBACK + 1:e - lo + 1])
                     for e in ends])


@lru_cache(maxsize=1)
def _reference_inputs():
    import torch

    from bdwf.ml.vn_data import load_vn_arrays
    from bdwf.spark.predict import load_model

    torch.set_num_threads(os.cpu_count() or 1)
    return load_vn_arrays(DATA), *load_model(MODEL)


@lru_cache(maxsize=4)                                # các lần lặp của một mức dùng chung tham chiếu
def batch_forecasts(ts_last: tuple[int, ...], lost: tuple = ()) -> np.ndarray:
    """Dự báo batch (N, 8, 176) cho các mốc cuối `ts_last` (epoch giây)."""
    from bdwf.spark.predict import forward_array

    arr, model, cfg = _reference_inputs()
    ends = np.searchsorted(arr.ts.as_unit("s").asi8, np.array(ts_last))
    width = len(cfg["columns"])
    parts = [forward_array(model, batch_windows(arr, ends[i:i + 256], lost).reshape(-1, LOOKBACK * width), LOOKBACK,
                           width, BATCH_SIZE) for i in range(0, len(ends), 256)]
    return np.concatenate(parts).reshape(len(ends), -1, width)


def compare(station_y: np.ndarray, reference: np.ndarray) -> dict:
    """station_y (N, S, H*8) so với tham chiếu (N, H, S*8), mọi giá trị, thang z-score."""
    n, s, _ = station_y.shape
    y = station_y.reshape(n, s, -1, len(CHANNELS)).transpose(0, 2, 1, 3).reshape(reference.shape)
    diff = np.abs(y.astype(np.float64) - reference)
    worst = float(diff.max())
    return {"n_windows": n, "n_values": int(diff.size), "max_abs_diff": worst, "mean_abs_diff": float(diff.mean()),
            "tolerance": TOLERANCE, "passed": bool(worst <= TOLERANCE)}


# ---------- một lần chạy ----------

def job_cmd(name: str, log_dir: str, speedup: int, a: argparse.Namespace) -> list[str]:
    return ["spark-submit", "--master", a.master, "--driver-memory", a.driver_memory, "--conf", DFS_REPL_CONF,
            "--conf", f"spark.task.cpus={TASK_CPUS}", JOB, "--features", f"file://{DATA}", "--model", f"file://{MODEL}",
            "--out", f"{HDFS_ROOT}/{name}", "--checkpoint", f"file://{ROOT}/{name}/checkpoint",
            "--local-copy", f"{ROOT}/{name}/predictions", "--log-dir", log_dir, "--trigger", a.trigger,
            "--step-timeout", f"{STEP_TIMEOUT:g}", "--batch-size", str(BATCH_SIZE),
            "--idle-stop", f"{max(idle_stop_for(speedup), WARMUP_PAUSE) + STEP_TIMEOUT + 5:g}"]


def feed_cmd(speedup: int, steps: int, summary: str, scenario: str) -> list[str]:
    return [*producer_cmd(speedup, steps, summary), "--warmup-steps", str(WARMUP_STEPS), "--warmup-pause",
            f"{WARMUP_PAUSE:g}", "--scenario", scenario]


def _spawn(cmd: list[str], log: Path) -> subprocess.Popen:
    """Nhóm tiến trình riêng để `recovery` giết được cả JVM lẫn Python driver."""
    with open(log, "w", encoding="utf-8") as fh:
        return subprocess.Popen(cmd, stdout=fh, stderr=subprocess.STDOUT, start_new_session=True,
                                env={**os.environ, "PYTHONIOENCODING": "utf-8"})


def _wait_live_files(folder: Path, n_files: int, job, timeout: float) -> int:
    """Chờ sink cục bộ có `n_files` micro-batch; trả số file lúc đó."""
    deadline = time.monotonic() + timeout
    while (n := len(list(folder.glob("part-*.parquet")))) < n_files:
        if job.poll() is not None or time.monotonic() > deadline:
            raise RuntimeError(f"job dừng hoặc quá {timeout:g} s khi mới có {n}/{n_files} micro-batch dự báo")
        time.sleep(0.5)
    return n


def run_once(speedup: int, steps: int, a: argparse.Namespace, *, scenario: str = "clean",
             kill_after_batches: int | None = None) -> dict:
    """Job -> producer -> chờ job tự dừng -> kiểm đủ mốc, không trùng, bộ đếm đúng, khớp batch. status = "ok" hoặc danh
    sách lỗi. `kill_after_batches`: kill -9 job sau chừng ấy micro-batch dự báo rồi chạy lại trên cùng checkpoint."""
    name = f"e7b_s{speedup}_{scenario if kill_after_batches is None else 'recovery'}_{_stamp()}"
    root = Path(ROOT) / name
    root.mkdir(parents=True)
    out = {"run_name": name, "run_dir": str(root)}
    print(f"  {name}: log ở {root}", flush=True)
    log_dir = root
    job = _spawn(job_cmd(name, str(log_dir), speedup, a), root / "job.log")
    producer = None
    try:
        _wait_started(root / "started.json", job, 300, 1, root / "job.log")
        producer = _spawn(feed_cmd(speedup, steps, str(root / "producer.json"), scenario), root / "producer.log")
        if kill_after_batches is not None:
            out["batches_before_kill"] = _wait_live_files(root / "predictions", kill_after_batches, job, 300)
            os.killpg(job.pid, signal.SIGKILL)
            job.wait()
            killed = time.time()
            log_dir = root / "resumed"
            job = _spawn(job_cmd(name, str(log_dir), speedup, a), root / "job_resumed.log")
            _wait_live_files(root / "predictions", out["batches_before_kill"] + 1, job, 300)
            out["recovery_seconds"] = time.time() - killed          # gồm khởi động lại Spark
        expected_s = steps * STEP_S / speedup + WARMUP_PAUSE
        if producer.wait(timeout=expected_s + 300) != 0:
            raise RuntimeError(f"producer lỗi, xem {root / 'producer.log'}")
        job.wait(timeout=idle_stop_for(speedup) + 600)
    except subprocess.TimeoutExpired:
        return {**out, "status": "timeout"}
    except (RuntimeError, TimeoutError) as e:
        return {**out, "status": f"error: {e}"}
    finally:
        for proc in (producer, job):
            if proc is not None and proc.poll() is None:
                _stop(proc)
    if job.returncode != 0:
        return {**out, "status": f"job_failed ({job.returncode}), xem {root}"}
    return {**out, **evaluate(root, log_dir, steps, _trigger_s(a.trigger))}


def evaluate(root: Path, log_dir: Path, steps: int, trigger_s: float) -> dict:
    """Đọc kết quả của một lần chạy và kiểm tra; ném ValueError nếu sink có cửa sổ trùng hoặc thiếu trạm."""
    prod = json.loads((root / "producer.json").read_text(encoding="utf-8"))
    stations = _reference_inputs()[2]["stations"]
    n_stations = len(stations)
    pred, y = read_station_files(str(root / "predictions"), stations)
    pred["warmup"] = pred["warmup"].astype(bool)
    with open(log_dir / "progress.jsonl", encoding="utf-8") as f:
        progress = [json.loads(line) for line in f if line.strip()]
    live = (~pred["warmup"]).to_numpy()
    faults = prod.get("faults") or {"lost": [], "n_dup": 0, "n_late": 0}
    lost = tuple((s, t) for s, t in faults["lost"])
    epochs = pd.DatetimeIndex(pred["ts_last"]).as_unit("s").asi8
    last = pred.iloc[-1]
    counters = {c: int(last[c]) for c in COUNTERS}
    expected = {"n_dup": faults["n_dup"], "n_late": faults["n_late"], "n_incomplete": len({t for _, t in lost}),
                "n_invalid": 0}
    wanted = prod["first_ts"] + np.arange(steps) * STEP_S
    complete = np.array_equal(epochs[live], wanted)
    job_log = "job.log" if log_dir == root else "job_resumed.log"
    run_file = written_path((root / job_log).read_text(encoding="utf-8", errors="replace"))
    hdfs = json.loads(Path(run_file).read_text(encoding="utf-8"))["metrics"]
    parity = compare(y[live], batch_forecasts(tuple(epochs[live].tolist()), lost)) if complete else None
    problems = [text for bad, text in (
        (not complete, f"thiếu/thừa mốc: {int(live.sum())}/{steps} cửa sổ thật"),
        (counters != expected, f"bộ đếm {counters}, cần {expected}"),
        (hdfs["stop_reason"] != "idle", f"job dừng vì {hdfs['stop_reason']}"),
        (hdfs["n_predictions"] != len(pred) or hdfs["n_duplicate_predictions"] > 0,
         f"sink HDFS có {hdfs['n_predictions']} dòng ({hdfs['n_duplicate_predictions']} trùng), bản cục bộ {len(pred)}"),
        (parity is not None and not parity["passed"], "lệch batch quá dung sai")) if bad]
    measured = network_metrics(pred.dropna(subset=["sent_at"]), progress, trigger_s, n_stations)
    if log_dir != root:                   # recovery: progress.jsonl chỉ có phần sau khôi phục, không ghép với cả lần chạy
        measured = {k: v for k, v in measured.items() if not k.startswith(("commit_", "busy_", "batch_", "n_batches", "n_live_b"))}
    return {"status": "ok" if not problems else "; ".join(problems), "n_stations": n_stations,
            "stream_run_file": run_file, "n_forecasts_expected": steps, "n_forecasts_completed": int(live.sum()),
            "n_warmup_forecasts": int((~live).sum()), "messages_sent": prod["messages"],
            "warmup_messages": prod["warmup_messages"], "producer_max_lag_s": prod["max_lag_s"], **counters,
            "n_windows_with_missing_station": int((pred["n_missing_stations"] > 0).sum()), "parity": parity,
            **measured}


# ---------- lệnh ----------

def run_config(kind: str, speedup: int, steps: int, a: argparse.Namespace, session: str) -> dict:
    return {"kind": kind, "session": session, "speedup": speedup, "steps": steps, "start": START,
            "end": steps_end(START, steps), "warmup_steps": WARMUP_STEPS, "warmup_pause_s": WARMUP_PAUSE,
            "step_timeout_s": STEP_TIMEOUT, "trigger": a.trigger, "master": a.master, "driver_memory": a.driver_memory,
            "spark_task_cpus": TASK_CPUS, "batch_size": BATCH_SIZE, "model": MODEL, "data": DATA,
            "sink": f"{HDFS_ROOT}/<run_name>", "checkpoint": f"{ROOT}/<run_name>/checkpoint",
            "kept_up_rule": KEPT_UP_RULE, "latency_definition": LATENCY_SCOPE, "reference": REFERENCE, "note": NOTE}


def _report(m: dict) -> None:
    print(f"  kết quả: {m['status']}")
    if m.get("parity"):
        p = m["parity"]
        print(f"  đối chiếu batch: {p['n_windows']} cửa sổ, max |diff| {p['max_abs_diff']:.3g}, mean {p['mean_abs_diff']:.3g}")
    if "latency_p50_s" in m:
        print(f"  {m['n_forecasts_completed']}/{m['n_forecasts_expected']} dự báo mạng; vào {m['input_msg_per_s']:.2f} "
              f"bản tin/s; xong {m['throughput_network_windows_per_s']:.2f} cửa sổ mạng/s; latency p50 "
              f"{m['latency_p50_s']:.2f} s, p95 {m['latency_p95_s']:.2f} s; backlog max {m['backlog_max_windows']} cửa sổ")


def execute(experiment: str, config: dict, run_index: int | None, out_dir: Path, **kw) -> dict:
    try:
        m = run_once(**kw)
    except Exception as e:                                  # noqa: BLE001 - lần chạy lỗi vẫn phải được ghi lại
        m = {"status": f"error: {type(e).__name__}: {e}"}
    _report(m)
    print(f"  đã ghi {write_result(experiment, config, m, run_index=run_index, out_dir=out_dir)}", flush=True)
    return m


def result_rows(results_dir: Path) -> tuple[list[dict], list[dict]]:
    """(bảng benchmark, bảng kiểm tra): phiên mới nhất của mỗi mức / mỗi loại kiểm tra."""
    def latest(folder: Path, key: str) -> dict:
        groups = {}
        for path in sorted(folder.glob("*.json")):
            rec = json.loads(path.read_text(encoding="utf-8"))
            groups.setdefault(rec["config"][key], []).append(rec)
        return {k: [r for r in v if r["config"]["session"] == max(x["config"]["session"] for x in v)]
                for k, v in sorted(groups.items())}

    base = result_directory(results_dir, "E7b")
    bench = []
    for speedup, recs in latest(base, "speedup").items():
        runs = [r["metrics"] for r in recs if r["run_index"]]
        ok = [m for m in runs if m["status"] == "ok"]
        row = {"speedup": speedup, "steps": recs[0]["config"]["steps"], "session": recs[0]["config"]["session"],
               "n_measured": len(runs), "n_ok": len(ok)}
        for name in ("input_msg_per_s", "input_network_windows_per_s", "throughput_msg_per_s",
                     "throughput_network_windows_per_s", "latency_p50_s", "latency_p95_s", "commit_latency_p50_s",
                     "commit_latency_p95_s", "backlog_max_windows", "backlog_at_end_windows", "n_forecasts_completed"):
            vals = [m[name] for m in ok if m.get(name) is not None]
            row[f"{name}_mean"] = statistics.mean(vals) if vals else None
            row[f"{name}_std"] = statistics.stdev(vals) if len(vals) > 1 else None
        row["kept_up_all"] = all(m["kept_up"] for m in ok) if ok and len(ok) == len(runs) else False
        for key in ("max_abs_diff", "mean_abs_diff"):
            row[key] = max((m["parity"][key] for m in ok), default=None)
        bench.append(row)
    checks = []
    for kind, recs in latest(result_directory(results_dir, "E7b_check"), "kind").items():
        m = recs[-1]["metrics"]
        checks.append({"check": kind, "session": recs[-1]["config"]["session"], "status": m["status"],
                       **{k: m.get(k) for k in ("n_forecasts_expected", "n_forecasts_completed", *COUNTERS,
                                                "n_windows_with_missing_station", "recovery_seconds")},
                       **{k: (m.get("parity") or {}).get(k) for k in ("max_abs_diff", "mean_abs_diff")}})
    return bench, checks


def write_summaries(results_dir: Path) -> list[Path]:
    written = []
    for name, rows in zip(("summary.csv", "checks.csv"), result_rows(results_dir)):
        if rows:
            path = result_directory(results_dir, "E7b") / name
            with open(path, "w", encoding="utf-8", newline="") as fh:
                writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
            written.append(path)
    return written


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="E7b: streaming toàn mạng trạm với Main Proposed, trên node-1")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("smoke", "faults", "recovery", "bench", "summary"):
        p = sub.add_parser(name)
        p.add_argument("--out-dir", type=Path, default=Path("results"))
        if name == "summary":
            continue
        p.add_argument("--master", default="local[4]")
        p.add_argument("--driver-memory", default="2g")
        p.add_argument("--trigger", default="5s")
        if name == "faults":
            p.add_argument("--scenarios", nargs="+", choices=SCENARIOS[1:], default=list(SCENARIOS[1:]))
        if name == "bench":
            p.add_argument("--speeds", type=int, nargs="+", choices=sorted(LEVELS), default=list(DEFAULT_LEVELS))
            p.add_argument("--measured", type=int, default=3, help="số lần đo sau lần đầu (>= 3)")
    a = ap.parse_args(argv)
    if a.cmd == "bench" and a.measured < 3:
        ap.error("--measured phải >= 3")
    return a


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    a = parse_args(argv)
    metrics = []
    if a.cmd != "summary":
        try:
            socket.create_connection(("localhost", 9092), timeout=3).close()
        except OSError:
            sys.exit("Kafka chưa chạy ở localhost:9092 (xem docs/e7b-stateful-multi-station-streaming.md)")
        session = _stamp()
        if a.cmd == "bench":
            plan = [("bench", "E7b", sp, LEVELS[sp], i, {}) for sp in sorted(a.speeds) for i in range(a.measured + 1)]
        elif a.cmd == "faults":
            plan = [(s, "E7b_check", CHECK_SPEED, 40, None, {"scenario": s}) for s in a.scenarios]
        elif a.cmd == "recovery":
            plan = [("recovery", "E7b_check", CHECK_SPEED, 40, None, {"kill_after_batches": 5})]
        else:
            plan = [("smoke", "E7b_check", CHECK_SPEED, 12, None, {})]
        for kind, experiment, speedup, steps, index, kw in plan:
            print(f"# {kind} {speedup}x, {steps} mốc" + (f", lần {index}" if index is not None else ""), flush=True)
            metrics.append(execute(experiment, run_config(kind, speedup, steps, a, session), index, a.out_dir,
                                   speedup=speedup, steps=steps, a=a, **kw))
    for path in write_summaries(a.out_dir):
        print(f"đã dựng {path}")
    return int(any(m["status"] != "ok" for m in metrics))


if __name__ == "__main__":
    sys.exit(main())
