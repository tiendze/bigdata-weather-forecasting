"""Code nhóm viết (không thuộc thuml).

E7 (X1): latency đầu-cuối và throughput của dự báo streaming (Kafka -> Structured Streaming -> TorchScript) theo tốc độ
phát lại, so với dự báo batch (Phase 6, predict_job) trên cùng số cửa sổ. Không import pyspark: điều phối spark-submit
và producer bằng subprocess; hàm thuần (latency_stats, dựng lệnh, summary) test được trên host.

- Stream (R13, R14, R16, R17): mỗi lần chạy một tên mới e7_s<speedup>_r<i>_<UTC>; job stream_job (master local, trigger
  5s) ghi checkpoint + bản sao cục bộ trên ext4 /tmp/bdwf-e7/<tên> của container, sink chính
  hdfs:///predictions/e7/<tên>; producer chỉ chạy SAU khi job ghi started.json. Latency = processed_at - sent_at (cùng
  đồng hồ node-1) của mọi dự báo thật (warmup = false), đọc từ bản sao cục bộ; số dòng bản sao phải bằng n_predictions
  (đếm từ HDFS) của stream_run, lệch thì status = count_mismatch. kept_up = hệ số góc latency theo thời điểm gửi < 0.1.
- Batch (R15): predict_job --split test --last-n K (22 x K cửa sổ), cùng model, cùng máy, cùng master; "latency" =
  seconds của predict_job (dựng cửa sổ + dự báo + ghi cả lô).
- Mỗi mức: 1 lần đầu + n lần đo (run_repeated); MỖI lần ghi ngay một results/benchmarks/E7/*.json (run_index); lần lỗi ghi status
  lỗi rồi chạy tiếp. Một mức stream không theo kịp ở mọi lần đo (kept_up = False hoặc timeout, timeout không có số)
  thì vẫn đo đủ mức đó nhưng bỏ các mức nhanh hơn.
- R18: dòng thật cùng micro-batch với warm-up (mốc thật đầu, xử lý chung loạt warm-up) bị bỏ khỏi mọi thống kê.

Chạy trong container bdwf-tools trên node-1 (cwd /workspace, sau bash infra/scripts/package_py.sh, Kafka đang chạy):

    python -m bdwf.experiments.e7_stream stream [--speeds 360 3600 ...] [--dry-run]
    python -m bdwf.experiments.e7_stream batch [--k 6 56 ...] [--dry-run]
    python -m bdwf.experiments.e7_stream summary      # results/benchmarks/E7/summary.csv (chạy được cả trong container lẫn host)

Vẽ hình chạy trên HOST (.venv; matplotlib không có trong image bdwf-tools), sau khi results/benchmarks/E7 đã có trên máy:

    python -m bdwf.experiments.e7_stream plot         # results/figures/e7_latency.png, e7_batch_vs_stream.png
"""
from __future__ import annotations

import argparse
import csv
import itertools
import json
import os
import re
import shlex
import statistics
import subprocess
import sys
import textwrap
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from bdwf.common.results import result_directory, result_files, write_result
from bdwf.experiments.runner import run_repeated

STEP_S = 10800                       # một mốc 3 giờ
N_STATIONS = 22                      # số trạm của tập VN (mỗi mốc 22 message)
START = "2024-01-01 00:00"           # đầu tập test (R1)
SPEED_STEPS = {360: 6, 3600: 56, 36000: 560, 360000: 5600, 3600000: 5848}      # R14: ≈168 s phát thật mỗi lần
SPEED_TO_K = {360: 6, 3600: 56, 36000: 560, 360000: 5600, 3600000: 5841}       # R15: 5841 = số cửa sổ test mỗi trạm
KEPT_UP_SLOPE = 0.1                  # R16
DFS_REPL_CONF = "spark.hadoop.dfs.replication=1"   # R19: đặt trong code job là chưa đủ (sink E7 đã ghi nhân bản 2)
BATCH_TIMEOUT_S = 1800               # predict_job treo thì không chặn cả lượt quét
FEATURES, MODEL = "hdfs:///features/vn_3h", "hdfs:///models/A_h8_l96"
GRID, BOOTSTRAP, TOPIC = "data/vn_3h_grid", "localhost:9092", "observations"
PY_FILES = "/workspace/dist/bdwf.zip"
STREAM_SCRIPT = "/workspace/src/bdwf/streaming/stream_job.py"
PREDICT_SCRIPT = "/workspace/src/bdwf/spark/jobs/predict_job.py"
LOCAL_ROOT = "/tmp/bdwf-e7"          # ext4 trong container (R13)
HDFS_ROOT = "hdfs:///predictions/e7"
LOG_ROOT = "logs/e7"
NOTE = "chạy local trên node-1, không phải cụm (R2); latency = processed_at − sent_at cùng đồng hồ node-1"
CHECKPOINT_NOTE = ("checkpoint và bản sao cục bộ trên ext4 /tmp của container node-1 (R13): lần chạy Task 3 ghi checkpoint "
                   "HDFS mất 12–55 s mỗi batch do mạng Tailscale, làm nhiễu số đo; sink chính vẫn HDFS (nhân bản 1)")
KEPT_UP_RULE = (f"hồi quy tuyến tính latency theo (sent_at − sent_at đầu) trên các dự báo thật; kept_up = hệ số góc "
                f"< {KEPT_UP_SLOPE}")
WARMUP_BATCH_RULE = "bỏ dòng thật cùng micro-batch với warm-up (R18)"
BATCH_LATENCY = "seconds của predict_job: một action dựng cửa sổ + dự báo + ghi xong toàn bộ lô 22 x K cửa sổ"
STREAM_LATENCY_SCOPE = ("latency stream = processed_at − sent_at, gắn ngay sau forward của mô hình, KHÔNG gồm thời gian ghi sink "
                       "(HDFS + bản sao cục bộ), còn seconds của batch gồm cả ghi")
SESSION_FOOTNOTE = "các mức đo ở phiên khác nhau: xem summary.csv cột session"
_WROTE = re.compile(r"đã ghi (\S+\.json)")


# ---------- hàm thuần ----------

def latency_stats(pred_df: pd.DataFrame, progress: list[dict] | None = None, trigger_s: float | None = None) -> dict:
    """Thống kê trên các dự báo thật (warmup == False) của sink: latency = processed_at − sent_at (giây), phân vị
    np.percentile (nội suy tuyến tính); send_rate = n_live / (sent_at cuối − đầu); throughput = n_live / (processed_at
    cuối − sent_at đầu); backlog_slope / kept_up theo R16. Có `progress` (StreamingQueryProgress đã ghi log): chỉ các
    batch có batch_id của các dòng thật được dùng -> trung vị / lớn nhất của durationMs.triggerExecution; có thêm
    `trigger_s` thì đếm batch dài hơn chu kỳ trigger.
    R18: bỏ khỏi MỌI thống kê các dòng thật cùng micro-batch (batch_id) với dòng warm-up (mốc thật đầu được xử lý cùng
    loạt 2112 message warm-up, không đại diện trạng thái ổn định); n_live = số dòng thật thực sự dùng,
    n_excluded_warmup_batch = số dòng bị bỏ. Không còn dòng thật nào -> ValueError."""
    warm = pred_df["warmup"].astype(bool)
    real = pred_df[~warm]
    same_batch = real["batch_id"].isin(set(pred_df.loc[warm, "batch_id"]))
    live = real[~same_batch]
    if live.empty:
        raise ValueError("không có dòng dự báo thật (warmup = false, khác micro-batch warm-up) nào")
    sent = live["sent_at"].to_numpy(dtype=float)
    processed = live["processed_at"].to_numpy(dtype=float)
    lat = processed - sent
    n = len(live)
    x = sent - sent.min()
    span = float(x.max())
    slope = float(np.polyfit(x, lat, 1)[0]) if span > 0 else None
    p50, p95, p99 = np.percentile(lat, [50, 95, 99])
    out = {"n_live": n, "n_excluded_warmup_batch": int(same_batch.sum()), "latency_p50_s": float(p50), "latency_p95_s": float(p95), "latency_p99_s": float(p99),
           "latency_max_s": float(lat.max()), "latency_mean_s": float(lat.mean()),
           "send_rate_msg_s": n / span if span > 0 else None,
           "throughput_msg_s": n / float(processed.max() - sent.min()),
           "backlog_slope": slope, "kept_up": None if slope is None else slope < KEPT_UP_SLOPE}
    if progress is not None:
        ids = set(live["batch_id"].astype(int))
        dur = [float(p["durationMs"]["triggerExecution"]) for p in progress if p["batchId"] in ids]
        out.update(n_live_batches=len(dur), batch_duration_p50_ms=float(np.median(dur)) if dur else None,
                   batch_duration_max_ms=max(dur) if dur else None)
        if trigger_s is not None:
            out["n_batches_over_trigger"] = sum(d > trigger_s * 1000 for d in dur)
    return out


def session_date(session) -> str:
    """"20261203T081157Z" -> "2026-12-03"; chuỗi không đúng dạng thì giữ nguyên."""
    m = re.match(r"(\d{4})(\d{2})(\d{2})T", str(session))
    return f"{m[1]}-{m[2]}-{m[3]}" if m else str(session)


def session_labels(df: pd.DataFrame) -> dict:
    """{speedup: "phiên YYYY-MM-DD"} cho các hàng stream của summary khi các mức thuộc phiên (session) khác nhau; cùng một
    phiên thì {} (không cần ghi chú). Chỉ đọc cột session của summary, không suy đoán trạng thái cụm."""
    if df["session"].nunique() <= 1:
        return {}
    return {int(sp): f"phiên {session_date(s)}" for sp, s in zip(df["speedup"], df["session"])}


def wrap_caption(*parts: str, width: int = 95) -> str:
    """Mỗi phần một đoạn, tự xuống dòng ở `width` ký tự để chú thích không bị cắt ở mép hình."""
    return "\n".join(textwrap.fill(p, width=width) for p in parts)


def _is_behind(kept_up_all) -> bool:
    """True khi mức không theo kịp (kept_up_all == False); NaN / True / None -> False."""
    return str(kept_up_all) == "False"


def steps_end(start: str, steps: int) -> str:
    """Mốc cuối (gồm hai đầu) của `steps` mốc 3 giờ bắt đầu từ `start` ("YYYY-MM-DD HH:MM")."""
    t = datetime.strptime(start, "%Y-%m-%d %H:%M") + timedelta(seconds=STEP_S * (steps - 1))
    return t.strftime("%Y-%m-%d %H:%M")


def idle_stop_for(speedup: float) -> float:
    """R14: max(30, 2 x chu kỳ một mốc + 10) giây, để job không dừng giữa hai mốc ở tốc độ chậm."""
    return max(30.0, 2 * STEP_S / speedup + 10)


def offered_rate(speedup: float) -> float:
    """Message/giây producer phải gửi theo lịch: 22 trạm mỗi mốc, một mốc mỗi 10800/speedup giây."""
    return N_STATIONS * speedup / STEP_S


def run_name(speedup: int, idx: int, stamp: str) -> str:
    return f"e7_s{int(speedup)}_r{idx}_{stamp}"


def stream_paths(name: str) -> dict:
    """Đường dẫn của một lần chạy stream (R13): sink HDFS, checkpoint + bản sao cục bộ /tmp, thư mục log."""
    local = f"{LOCAL_ROOT}/{name}"
    return {"out": f"{HDFS_ROOT}/{name}", "checkpoint": f"file://{local}/checkpoint",
            "local_copy": f"file://{local}/predictions", "local_dir": f"{local}/predictions",
            "log_dir": f"{LOG_ROOT}/{name}"}


def _spark(master: str, driver_memory: str, script: str) -> list[str]:
    return ["spark-submit", "--master", master, "--driver-memory", driver_memory, "--conf", DFS_REPL_CONF,
            "--py-files", PY_FILES, script]


def stream_cmd(name: str, speedup: int, *, trigger: str = "5s", master: str = "local[4]",
               driver_memory: str = "2g") -> list[str]:
    p = stream_paths(name)
    return [*_spark(master, driver_memory, STREAM_SCRIPT), "run", "--bootstrap", BOOTSTRAP, "--topic", TOPIC,
            "--features", FEATURES, "--model", MODEL, "--out", p["out"], "--trigger", trigger,
            "--checkpoint", p["checkpoint"], "--local-copy", p["local_copy"], "--log-dir", p["log_dir"],
            "--idle-stop", f"{idle_stop_for(speedup):g}"]


def producer_cmd(speedup: int, steps: int, summary: str) -> list[str]:
    return [sys.executable, "-m", "bdwf.streaming.producer", "--grid", GRID, "--bootstrap", BOOTSTRAP, "--topic", TOPIC,
            "--start", START, "--end", steps_end(START, steps), "--speedup", str(speedup), "--summary", summary]


def predict_cmd(k: int, idx: int, *, master: str = "local[4]", driver_memory: str = "2g") -> list[str]:
    return [*_spark(master, driver_memory, PREDICT_SCRIPT), "--features", FEATURES, "--model", MODEL,
            "--out", f"{HDFS_ROOT}/batch_k{k}_r{idx}", "--split", "test", "--last-n", str(k)]


def written_path(log_text: str) -> str | None:
    """Đường dẫn bản ghi kết quả của dòng "đã ghi <...>.json" CUỐI trong log job (lẫn với log Spark)."""
    found = _WROTE.findall(log_text)
    return found[-1] if found else None


def _trigger_s(value: str) -> float:
    m = re.fullmatch(r"(\d+(?:\.\d+)?)s", value.strip())
    if not m:
        raise argparse.ArgumentTypeError(f"--trigger dạng <số>s, ví dụ 5s; nhận {value!r}")
    return float(m.group(1))


# ---------- điều phối (subprocess; chạy trong bdwf-tools) ----------

def _stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _env() -> dict:
    return {**os.environ, "PYTHONIOENCODING": "utf-8"}          # log job/producer có tiếng Việt


def _stop(proc) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def _wait_started(path: Path, job, timeout: float, poll_s: float, job_log: Path) -> None:
    deadline = time.monotonic() + timeout
    while not path.exists():
        if job.poll() is not None:
            raise RuntimeError(f"job streaming thoát (mã {job.returncode}) trước khi ghi {path}; xem {job_log}")
        if time.monotonic() > deadline:
            raise TimeoutError(f"quá {timeout:g} s chưa thấy {path} (started.json); xem {job_log}")
        time.sleep(poll_s)


def stream_once(speedup: int, steps: int, idx: int, *, trigger: str = "5s", master: str = "local[4]",
                driver_memory: str = "2g", started_timeout: float = 300.0, poll_s: float = 1.0) -> dict:
    """Một lần đo stream: job (Popen, log logs/e7/<tên>_job.log) -> chờ started.json -> producer (chờ xong, log
    logs/e7/<tên>_producer.log) -> chờ job tự dừng (idle) tối đa thời gian phát + idle_stop + 600 s, quá thì dừng job,
    status "timeout" -> đọc stream_run, bản sao cục bộ, progress.jsonl -> latency_stats. Status khác "ok":
    "count_mismatch" (R17), "stop_<lý do>" (job dừng không phải vì idle), "incomplete" (thiếu dự báo thật),
    "job_failed", "timeout", "error" (job thoát sớm, started.json không tới kịp, producer lỗi, ...: kèm thông báo lỗi).
    Mọi kết quả đều có run_name, job_log, producer_log; job luôn được dừng nếu còn chạy."""
    name = run_name(speedup, idx, _stamp())
    Path(LOG_ROOT).mkdir(parents=True, exist_ok=True)
    job_log, prod_log = Path(LOG_ROOT) / f"{name}_job.log", Path(LOG_ROOT) / f"{name}_producer.log"
    base = {"run_name": name, "job_log": str(job_log), "producer_log": str(prod_log)}
    try:
        return _stream_run(name, speedup, steps, base, job_log, prod_log, trigger, master, driver_memory,
                           started_timeout, poll_s)
    except Exception as e:                                  # noqa: BLE001 - lỗi của một lần chạy được ghi lại
        return {"status": "error", "error": f"{type(e).__name__}: {e}", **base}


def _stream_run(name, speedup, steps, base, job_log, prod_log, trigger, master, driver_memory, started_timeout,
                poll_s) -> dict:
    p = stream_paths(name)
    log_dir = Path(p["log_dir"])
    with open(job_log, "w", encoding="utf-8") as fh:
        job = subprocess.Popen(stream_cmd(name, speedup, trigger=trigger, master=master, driver_memory=driver_memory),
                               stdout=fh, stderr=subprocess.STDOUT, env=_env())
        try:
            _wait_started(log_dir / "started.json", job, started_timeout, poll_s, job_log)
            summary = log_dir / "producer.json"
            with open(prod_log, "w", encoding="utf-8") as ph:
                subprocess.run(producer_cmd(speedup, steps, str(summary)), stdout=ph, stderr=subprocess.STDOUT,
                               env=_env(), check=True)
            prod = json.loads(summary.read_text(encoding="utf-8"))
            base.update(producer_seconds=prod["seconds"], producer_max_lag_s=prod["max_lag_s"],
                        n_expected_live=prod["messages"] - prod["warmup_messages"])
            try:
                job.wait(timeout=prod["seconds"] + idle_stop_for(speedup) + 600)
            except subprocess.TimeoutExpired:
                return {"status": "timeout", **base}
        finally:
            if job.poll() is None:
                _stop(job)
    if job.returncode != 0:
        return {"status": "job_failed", "exit_code": job.returncode, **base}
    rec_path = written_path(job_log.read_text(encoding="utf-8", errors="replace"))
    if rec_path is None:
        raise RuntimeError(f"không thấy dòng 'đã ghi results/benchmarks/E7/stream_runs/...' trong {job_log}")
    run = json.loads(Path(rec_path).read_text(encoding="utf-8"))["metrics"]
    df = pd.read_parquet(p["local_dir"], columns=["warmup", "sent_at", "processed_at", "batch_id"])
    with open(log_dir / "progress.jsonl", encoding="utf-8") as f:
        progress = [json.loads(line) for line in f if line.strip()]
    n_real = int((~df["warmup"].astype(bool)).sum())                 # dự báo thật, trước khi R18 bỏ dòng nào
    status = ("count_mismatch" if len(df) != run["n_predictions"] else
              f"stop_{run['stop_reason']}" if run["stop_reason"] != "idle" else
              "incomplete" if n_real != base["n_expected_live"] else "ok")
    try:
        stats = latency_stats(df, progress, _trigger_s(trigger))
    except ValueError:                      # không còn dòng thật dùng được (vd. job dừng giữa backlog): giữ status lỗi
        if status == "ok":
            raise
        stats = {}
    return {"status": status, **base, "stream_run_file": rec_path, "n_predictions": run["n_predictions"],
            "n_local_rows": len(df), "n_real": n_real, "n_batches": run["n_batches"], "stop_reason": run["stop_reason"],
            "job_seconds": run["seconds"], **stats}


def batch_once(k: int, idx: int, *, master: str = "local[4]", driver_memory: str = "2g") -> dict:
    """Một lần predict_job (chờ tối đa BATCH_TIMEOUT_S, quá thì status "timeout"; log logs/e7/batch_k<K>_r<i>_<UTC>.log)
    -> seconds, n_windows, windows_per_s từ bản ghi results/pipeline/predict của dòng "đã ghi". Job lỗi: ném lỗi."""
    Path(LOG_ROOT).mkdir(parents=True, exist_ok=True)
    job_log = Path(LOG_ROOT) / f"batch_k{k}_r{idx}_{_stamp()}.log"
    with open(job_log, "w", encoding="utf-8") as fh:
        try:
            subprocess.run(predict_cmd(k, idx, master=master, driver_memory=driver_memory), stdout=fh,
                           stderr=subprocess.STDOUT, env=_env(), check=True, timeout=BATCH_TIMEOUT_S)
        except subprocess.TimeoutExpired:                   # subprocess.run đã kill job
            return {"status": "timeout", "timeout_s": BATCH_TIMEOUT_S, "job_log": str(job_log)}
    rec_path = written_path(job_log.read_text(encoding="utf-8", errors="replace"))
    if rec_path is None:
        raise RuntimeError(f"không thấy dòng 'đã ghi results/pipeline/predict/...' trong {job_log}")
    m = json.loads(Path(rec_path).read_text(encoding="utf-8"))["metrics"]
    return {"status": "ok", "n_windows": m["n_windows"], "seconds": m["seconds"], "windows_per_s": m["windows_per_s"],
            "predict_file": rec_path, "job_log": str(job_log)}


def _guarded(fn) -> dict:
    """Lần chạy lỗi -> metrics status "error" (không bịa số), để chạy tiếp các lần / mức khác (stream_once tự bắt lỗi của
    nó để kèm đường dẫn log; đây là lưới cho batch_once)."""
    try:
        return fn()
    except Exception as e:                                  # noqa: BLE001 - mọi lỗi của một lần chạy đều ghi lại
        return {"status": "error", "error": f"{type(e).__name__}: {e}"}


def _repeat(config: dict, n_measured: int, once, out_dir) -> list[dict]:
    """run_repeated(1 lần đầu + n lần đo); MỖI lần ghi ngay results/benchmarks/E7/*.json (run_index); trả metrics của các lần đo."""
    counter = itertools.count()

    def run_and_write() -> dict:
        i = next(counter)
        m = _guarded(lambda: once(i))
        print(f"  lần {i}: {m['status']}" + (f", p50 {m['latency_p50_s']:.2f} s" if "latency_p50_s" in m else "")
              + (f", {m['seconds']:.1f} s" if "seconds" in m else "") + (f" ({m['error']})" if "error" in m else ""))
        print(f"  đã ghi {write_result('E7', config, m, out_dir=out_dir, run_index=i)}")
        return m

    return [r["metrics"] for r in run_repeated(run_and_write, n_measured)["runs"]]


def _kept_flags(measured: list[dict]) -> list:
    """kept_up của các lần đo status ok / timeout; timeout = không theo kịp (không có số). Dùng chung cho quy tắc dừng
    sớm và summary."""
    return [False if m.get("status") == "timeout" else m.get("kept_up") for m in measured
            if m.get("status") in ("ok", "timeout")]


_DFS_CONFIG = {"dfs_replication": "1", "dfs_replication_via": f"spark-submit --conf {DFS_REPL_CONF} (R19)"}


def stream_config(speedup: int, a: argparse.Namespace, session: str) -> dict:
    steps = SPEED_STEPS[speedup]
    return {"engine": "stream", "session": session, "speedup": speedup, "steps": steps, "start": START,
            "end": steps_end(START, steps), "n_stations": N_STATIONS, "offered_rate": offered_rate(speedup),
            "offered_rate_unit": "message/giây", "trigger": a.trigger, "master": a.master,
            "driver_memory": a.driver_memory, "model": MODEL, "features": FEATURES, "topic": TOPIC,
            "bootstrap": BOOTSTRAP, "checkpoint": f"file://{LOCAL_ROOT}/<run_name>/checkpoint",
            "checkpoint_note": CHECKPOINT_NOTE, "local_copy": f"file://{LOCAL_ROOT}/<run_name>/predictions",
            "sink": f"{HDFS_ROOT}/<run_name>", "idle_stop": idle_stop_for(speedup), "kept_up_rule": KEPT_UP_RULE,
            "n_measured": a.measured, **_DFS_CONFIG, "note": NOTE + "; " + WARMUP_BATCH_RULE}


def batch_config(k: int, a: argparse.Namespace, session: str) -> dict:
    return {"engine": "batch", "session": session, "k": k, "n_stations": N_STATIONS, "split": "test", "last_n": k,
            "paired_speedup": next(s for s, kk in SPEED_TO_K.items() if kk == k), "master": a.master,
            "driver_memory": a.driver_memory, "model": MODEL, "features": FEATURES,
            "out": f"{HDFS_ROOT}/batch_k{k}_r<run_index>", "latency_definition": BATCH_LATENCY,
            "n_measured": a.measured, **_DFS_CONFIG, "note": "chạy local trên node-1, không phải cụm (R2)"}


# ---------- tóm tắt ----------

SUM_METRICS = ["latency_p50_s", "latency_p95_s", "latency_p99_s", "latency_max_s", "throughput_msg_s",
               "batch_duration_p50_ms", "seconds", "windows_per_s"]
SUMMARY_COLUMNS = (["engine", "speedup", "k", "steps", "n_windows", "offered_rate", "session", "n_runs", "n_failed",
                    "n_measured_ok", "first_run_status"] + [f"first_run_{m}" for m in SUM_METRICS]
                   + [c for m in SUM_METRICS for c in (f"{m}_mean", f"{m}_std")]
                   + ["kept_up_all", "n_kept_up", "n_timeout", "backlog_slope_mean", "producer_max_lag_s_max",
                      "n_live_mean", "n_excluded_warmup_batch_mean"])


def load_records(results_dir) -> list[dict]:
    out = []
    for p in result_files(results_dir, "E7"):
        rec = json.loads(p.read_text(encoding="utf-8"))
        if isinstance(rec, dict) and rec.get("experiment") == "E7":
            out.append(rec)
    return out


def _mean_std(vals: list) -> tuple:
    vals = [v for v in vals if v is not None]
    return (statistics.mean(vals) if vals else None, statistics.stdev(vals) if len(vals) > 1 else None)


def summary_rows(records: list[dict]) -> list[dict]:
    """Một dòng mỗi (engine, speedup | k), chỉ phiên (session) MỚI NHẤT của khóa đó: lần đầu (run_index 0) ghi riêng,
    mean ± std trên các lần đo (run_index >= 1) status ok; n_failed đếm mọi lần status khác ok của phiên. Stream:
    kept_up_all / n_kept_up theo _kept_flags (lần đo timeout = không theo kịp, như quy tắc dừng sớm), n_timeout = số lần
    đo timeout."""
    groups: dict[tuple, list[dict]] = {}
    for r in records:
        c = r["config"]
        groups.setdefault((c["engine"], c.get("speedup") if c["engine"] == "stream" else c.get("k")), []).append(r)
    rows = []
    for (engine, level), recs in sorted(groups.items()):
        session = max(r["config"]["session"] for r in recs)
        recs = [r for r in recs if r["config"]["session"] == session]
        c = recs[-1]["config"]
        first = next((r["metrics"] for r in recs if r["run_index"] == 0), {})
        runs = [r["metrics"] for r in recs if r["run_index"]]
        measured = [m for m in runs if m.get("status") == "ok"]
        ok_all = [r["metrics"] for r in recs if r["metrics"].get("status") == "ok"]
        row = {"engine": engine, "speedup": c.get("speedup"), "k": c.get("k"), "steps": c.get("steps"),
               "n_windows": (c["n_stations"] * c["steps"] if engine == "stream"
                             else (ok_all[-1].get("n_windows") if ok_all else None)),
               "offered_rate": c.get("offered_rate"), "session": session, "n_runs": len(recs),
               "n_failed": sum(r["metrics"].get("status") != "ok" for r in recs), "n_measured_ok": len(measured),
               "first_run_status": first.get("status")}
        for m in SUM_METRICS:
            row[f"first_run_{m}"] = first.get(m) if first.get("status") == "ok" else None
            row[f"{m}_mean"], row[f"{m}_std"] = _mean_std([x.get(m) for x in measured])
        if engine == "stream":
            kept = _kept_flags(runs)
            row.update(kept_up_all=all(kept) if kept else None, n_kept_up=sum(bool(v) for v in kept),
                       n_timeout=sum(m.get("status") == "timeout" for m in runs),
                       backlog_slope_mean=_mean_std([x.get("backlog_slope") for x in measured])[0],
                       producer_max_lag_s_max=max((x["producer_max_lag_s"] for x in measured
                                                   if x.get("producer_max_lag_s") is not None), default=None),
                       n_live_mean=_mean_std([x.get("n_live") for x in measured])[0],
                       n_excluded_warmup_batch_mean=_mean_std([x.get("n_excluded_warmup_batch") for x in measured])[0])
        rows.append(row)
    return rows


def write_summary_csv(results_dir="results") -> Path:
    out = result_directory(results_dir, "E7") / "summary.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=SUMMARY_COLUMNS)
        w.writeheader()
        w.writerows(summary_rows(load_records(results_dir)))
    return out


# ---------- hình ----------

def plot_e7(results_dir, fig_dir) -> list[Path]:
    """Dựng lại summary.csv rồi vẽ TỪ file đó: e7_latency.png (p50/p95/p99 theo tốc độ phát lại, trục log, mean ± std
    các lần đo, dấu x đen ở mức không theo kịp; mức có lần đo timeout thì thêm đường dọc nét đứt, vì timeout không có
    số latency) và e7_batch_vs_stream.png (mỗi cặp speedup | K của SPEED_TO_K: thời gian
    batch so với latency p50/p99 của stream, trục y log). Hình nào không có dữ liệu thì không ghi."""
    from bdwf.experiments.plots import _pyplot, _save

    s = pd.read_csv(write_summary_csv(results_dir))
    st = s[(s["engine"] == "stream") & s["latency_p50_s_mean"].notna()].sort_values("speedup")
    bt = s[(s["engine"] == "batch") & s["seconds_mean"].notna()]
    plt = _pyplot()
    written = []
    if not st.empty:
        fig, ax = plt.subplots(figsize=(7.5, 5))
        for q, color in (("p50", "tab:blue"), ("p95", "tab:orange"), ("p99", "tab:red")):
            ax.errorbar(st["speedup"], st[f"latency_{q}_s_mean"], yerr=st[f"latency_{q}_s_std"].fillna(0.0), capsize=3,
                        marker="o", color=color, label=f"latency {q}")
        behind = st[st["kept_up_all"].map(_is_behind)]
        if not behind.empty:
            ax.scatter(behind["speedup"], behind["latency_p99_s_mean"], marker="x", s=150, color="black", zorder=5,
                       label="không theo kịp (backlog tăng, R16)")
        timeouts = s[(s["engine"] == "stream") & (s["n_timeout"].fillna(0) > 0)]
        for j, sp in enumerate(timeouts["speedup"]):
            ax.axvline(sp, linestyle="--", color="gray",
                       label="có lần đo timeout: không theo kịp, không có số" if j == 0 else None)
        labels = session_labels(st)
        for i, (sp, y) in enumerate(zip(st["speedup"], st["latency_p99_s_mean"])):
            if int(sp) in labels:                      # mức đầu tiên canh trái để chữ không đè trục y
                ax.annotate(labels[int(sp)], (sp, y), textcoords="offset points", xytext=(-6 if i == 0 else 0, 9),
                            ha="left" if i == 0 else "center", fontsize=6.5, color="dimgray")
        parts = ["Tốc độ phát lại (×, log); mean ± std các lần đo (lần đầu ghi riêng)", NOTE, STREAM_LATENCY_SCOPE]
        if labels:
            parts.append(SESSION_FOOTNOTE)
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xlabel(wrap_caption(*parts, width=100), fontsize=7.5)
        ax.set_ylabel("Latency đầu-cuối tới forward (giây, log; chưa gồm ghi sink)")
        ax.set_title("E7: latency streaming theo tốc độ phát lại (A_h8_l96, local[4])")
        ax.legend(fontsize=8)
        written.append(Path(fig_dir) / "e7_latency.png")
        _save(fig, written[-1])
    pairs = [(sp, k, st[st["speedup"] == sp].iloc[0], bt[bt["k"] == k].iloc[0]) for sp, k in SPEED_TO_K.items()
             if (st["speedup"] == sp).any() and (bt["k"] == k).any()]
    if pairs:
        fig, ax = plt.subplots(figsize=(8, 5))
        xs = list(range(len(pairs)))
        series = (("batch: thời gian cả lô", "seconds", "tab:green", "s"),
                  ("stream: latency p50", "latency_p50_s", "tab:blue", "o"),
                  ("stream: latency p99", "latency_p99_s", "tab:red", "o"))
        for label, m, color, marker in series:
            rows = [b if m == "seconds" else r for _, _, r, b in pairs]
            ax.errorbar(xs, [r[f"{m}_mean"] for r in rows], yerr=[0.0 if pd.isna(r[f"{m}_std"]) else r[f"{m}_std"]
                                                                   for r in rows],
                        capsize=3, marker=marker, color=color, label=label)
        labels = session_labels(st)
        behind_x = [x for x, (_, _, r, _) in zip(xs, pairs) if _is_behind(r["kept_up_all"])]
        if behind_x:
            ax.scatter(behind_x, [pairs[x][2]["latency_p99_s_mean"] for x in behind_x], marker="x", s=150, color="black",
                       zorder=5, label="stream không theo kịp (backlog tăng, R16)")
        ax.set_xticks(xs, [f"{sp:,}× | K={k}\n{int(r['n_windows']):,} / {int(b['n_windows']):,} cửa sổ"
                           + (f"\n{labels[sp]}" if sp in labels else "") for sp, k, r, b in pairs], fontsize=7)
        ax.set_yscale("log")
        ax.set_ylabel("Giây (log)")
        parts = ["Cặp tốc độ stream | K cửa sổ/trạm của batch (số cửa sổ stream / batch)",
                 "batch = " + BATCH_LATENCY + "; " + STREAM_LATENCY_SCOPE, NOTE]
        if labels:
            parts.append(SESSION_FOOTNOTE + " (dưới nhãn trục x là phiên của stream)")
        ax.set_xlabel(wrap_caption(*parts, width=105), fontsize=7)
        ax.set_title("E7: batch so với streaming trên cùng số cửa sổ (local[4] node-1)")
        ax.legend(fontsize=8)
        written.append(Path(fig_dir) / "e7_batch_vs_stream.png")
        _save(fig, written[-1])
    return written


# ---------- CLI ----------

def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="E7: latency/throughput streaming theo tốc độ phát lại, so với batch")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name, flag, choices in (("stream", "--speeds", SPEED_STEPS), ("batch", "--k", SPEED_TO_K.values())):
        p = sub.add_parser(name)
        p.add_argument(flag, dest="levels", type=int, nargs="+", choices=sorted(choices), default=sorted(choices))
        p.add_argument("--measured", type=int, default=3, help="số lần đo sau lần đầu (>= 3)")
        p.add_argument("--master", default="local[4]")
        p.add_argument("--driver-memory", default="2g")
        p.add_argument("--dry-run", action="store_true", help="chỉ in các lệnh sẽ chạy")
        p.add_argument("--out-dir", type=Path, default=Path("results"))
        if name == "stream":
            p.add_argument("--trigger", default="5s", help="chu kỳ micro-batch, dạng <số>s")
    for name, help_ in (("summary", "dựng lại results/benchmarks/E7/summary.csv"),
                        ("plot", "vẽ results/figures/e7_*.png; chạy trên host (.venv), image bdwf-tools không có matplotlib")):
        p = sub.add_parser(name, help=help_)
        p.add_argument("--out-dir", type=Path, default=Path("results"))
        if name == "plot":
            p.add_argument("--fig-dir", type=Path, default=Path("results/figures"))
    a = ap.parse_args(argv)
    if a.cmd in ("stream", "batch") and a.measured < 3:
        ap.error("--measured phải >= 3")
    if a.cmd == "stream":
        try:
            _trigger_s(a.trigger)
        except argparse.ArgumentTypeError as e:
            ap.error(str(e))
    return a


def _cmd_stream(a: argparse.Namespace) -> int:
    session = _stamp()
    for sp in sorted(a.levels):
        steps = SPEED_STEPS[sp]
        print(f"# {sp}×: {steps} mốc ({START} → {steps_end(START, steps)}), {offered_rate(sp):.3g} msg/s, "
              f"idle-stop {idle_stop_for(sp):g} s; 1 lần đầu + {a.measured} lần đo, mỗi lần một tên mới")
        if a.dry_run:
            name = run_name(sp, 0, session)
            print("$ " + shlex.join(stream_cmd(name, sp, trigger=a.trigger, master=a.master,
                                               driver_memory=a.driver_memory)))
            print(f"  (chờ {stream_paths(name)['log_dir']}/started.json rồi mới chạy producer)")
            print("$ " + shlex.join(producer_cmd(sp, steps, f"{stream_paths(name)['log_dir']}/producer.json")))
            continue
        measured = _repeat(stream_config(sp, a, session), a.measured,
                           lambda i, sp=sp, steps=steps: stream_once(sp, steps, i, trigger=a.trigger, master=a.master,
                                                                     driver_memory=a.driver_memory), a.out_dir)
        kept = _kept_flags(measured)
        if kept and not any(kept):
            print(f"DỪNG: {sp}× không theo kịp ở mọi lần đo (backlog_slope >= {KEPT_UP_SLOPE} hoặc timeout); bỏ các mức nhanh hơn")
            break
    if not a.dry_run:
        print(f"đã dựng {write_summary_csv(a.out_dir)}")
    return 0


def _cmd_batch(a: argparse.Namespace) -> int:
    session = _stamp()
    for k in sorted(a.levels):
        print(f"# K={k}: {N_STATIONS * k} cửa sổ test; 1 lần đầu + {a.measured} lần đo")
        if a.dry_run:
            print("$ " + shlex.join(predict_cmd(k, 0, master=a.master, driver_memory=a.driver_memory)))
            continue
        _repeat(batch_config(k, a, session), a.measured,
                lambda i, k=k: batch_once(k, i, master=a.master, driver_memory=a.driver_memory), a.out_dir)
    if not a.dry_run:
        print(f"đã dựng {write_summary_csv(a.out_dir)}")
    return 0


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    a = parse_args(argv)
    if a.cmd == "stream":
        return _cmd_stream(a)
    if a.cmd == "batch":
        return _cmd_batch(a)
    if a.cmd == "summary":
        print(f"đã dựng {write_summary_csv(a.out_dir)}")
        return 0
    for path in plot_e7(a.out_dir, a.fig_dir):
        print(f"đã vẽ {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
