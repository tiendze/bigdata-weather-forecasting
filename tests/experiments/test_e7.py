"""Code nhóm viết (không thuộc thuml).

Test E7 (batch so với streaming, X1) trong `bdwf.experiments.e7_stream` không cần Spark/Kafka/HDFS: latency_stats trên
dữ liệu giả có phân phối biết trước, lệnh dựng ra (R13-R15), stream_once/batch_once với subprocess giả (R17), CLI
(ghi từng lần, dừng mức nhanh hơn khi không theo kịp), summary và hình.
"""
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from bdwf.experiments import e7_stream as E

PNG_MAGIC = b"\x89PNG"


def pred_frame(latency, sent=None, warm_rows=0, batch_ids=None):
    """Dòng thật: sent_at = 1000 + i (hoặc `sent`), processed_at = sent_at + latency; thêm `warm_rows` dòng warm-up
    latency 10 000 s (phải bị bỏ)."""
    lat = np.asarray(latency, dtype=float)
    sent = 1000.0 + np.arange(len(lat)) if sent is None else np.asarray(sent, dtype=float)
    live = pd.DataFrame({"sent_at": sent, "processed_at": sent + lat, "warmup": False,
                         "batch_id": batch_ids if batch_ids is not None else np.ones(len(lat), dtype=np.int64)})
    warm = pd.DataFrame({"sent_at": np.full(warm_rows, 900.0), "processed_at": np.full(warm_rows, 10900.0),
                         "warmup": True, "batch_id": np.zeros(warm_rows, dtype=np.int64)})
    return pd.concat([warm, live], ignore_index=True)


# ---------- latency_stats ----------

def test_latency_percentiles_known_distribution_and_warmup_dropped():
    s = E.latency_stats(pred_frame(np.arange(101), warm_rows=5))
    assert s["n_live"] == 101
    assert s["latency_p50_s"] == pytest.approx(50) and s["latency_p95_s"] == pytest.approx(95)
    assert s["latency_p99_s"] == pytest.approx(99) and s["latency_max_s"] == pytest.approx(100)
    assert s["latency_mean_s"] == pytest.approx(50)
    assert s["send_rate_msg_s"] == pytest.approx(101 / 100)          # sent_at 1000..1100
    assert s["throughput_msg_s"] == pytest.approx(101 / 200)         # processed_at cuối 1200 - sent_at đầu 1000
    assert s["backlog_slope"] == pytest.approx(1.0) and s["kept_up"] is False


def test_backlog_slope_constant_and_growing_latency():
    flat = E.latency_stats(pred_frame(np.full(50, 3.0)))
    assert flat["backlog_slope"] == pytest.approx(0.0, abs=1e-9) and flat["kept_up"] is True
    t = np.arange(50, dtype=float)
    grow = E.latency_stats(pred_frame(2.0 + 0.5 * t))
    assert grow["backlog_slope"] == pytest.approx(0.5) and grow["kept_up"] is False
    just_under = E.latency_stats(pred_frame(2.0 + 0.09 * t))
    assert just_under["kept_up"] is True


def test_latency_stats_progress_only_live_batches():
    df = pred_frame([1.0, 2.0, 3.0, 4.0], batch_ids=np.array([2, 2, 3, 3]), warm_rows=3)     # warm-up ở batch 0
    progress = [{"batchId": b, "numInputRows": n, "durationMs": {"triggerExecution": d}}
                for b, n, d in [(0, 2112, 9000), (1, 0, 50), (2, 22, 4000), (3, 22, 7000), (4, 0, 30)]]
    s = E.latency_stats(df, progress, trigger_s=5.0)
    assert s["n_live_batches"] == 2
    assert s["batch_duration_p50_ms"] == pytest.approx(5500) and s["batch_duration_max_ms"] == 7000
    assert s["n_batches_over_trigger"] == 1
    assert "batch_duration_p50_ms" not in E.latency_stats(df)


def test_latency_stats_drops_live_rows_in_warmup_batch():
    df = pred_frame([500.0, 500.0, 1.0, 2.0, 3.0], warm_rows=3, batch_ids=np.array([0, 0, 1, 1, 2]))   # warm-up ở batch 0
    progress = [{"batchId": b, "durationMs": {"triggerExecution": d}} for b, d in [(0, 60000), (1, 1000), (2, 3000)]]
    s = E.latency_stats(df, progress)
    assert s["n_live"] == 3 and s["n_excluded_warmup_batch"] == 2
    assert s["latency_max_s"] == pytest.approx(3.0) and s["latency_p50_s"] == pytest.approx(2.0)
    assert s["n_live_batches"] == 2 and s["batch_duration_max_ms"] == 3000
    with pytest.raises(ValueError, match="không có dòng"):
        E.latency_stats(pred_frame([1.0, 2.0], warm_rows=2, batch_ids=np.array([0, 0])))


def test_latency_stats_no_live_rows_raises():
    with pytest.raises(ValueError, match="không có dòng"):
        E.latency_stats(pred_frame([], warm_rows=4))


# ---------- tham số và lệnh ----------

def test_steps_end_idle_stop_run_name_offered_rate():
    assert E.steps_end("2024-01-01 00:00", 6) == "2024-01-01 15:00"
    assert E.steps_end("2024-01-01 00:00", 5848) == "2025-12-31 21:00"
    assert E.steps_end("2024-01-01 00:00", 1) == "2024-01-01 00:00"
    assert E.idle_stop_for(360) == 70 and E.idle_stop_for(3600) == 30 and E.idle_stop_for(3600000) == 30
    assert E.run_name(3600, 2, "20261202T010203Z") == "e7_s3600_r2_20261202T010203Z"
    assert E.offered_rate(3600) == pytest.approx(22 * 3600 / 10800)
    assert E.SPEED_STEPS == {360: 6, 3600: 56, 36000: 560, 360000: 5600, 3600000: 5848}
    assert E.SPEED_TO_K == {360: 6, 3600: 56, 36000: 560, 360000: 5600, 3600000: 5841}


def _arg(cmd, flag):
    return cmd[cmd.index(flag) + 1]


def test_stream_cmd_local_checkpoint_hdfs_sink():
    name = "e7_s360_r0_X"
    cmd = E.stream_cmd(name, 360)
    assert cmd[:2] == ["spark-submit", "--master"] and _arg(cmd, "--master") == "local[4]"
    assert _arg(cmd, "--driver-memory") == "2g" and _arg(cmd, "--py-files") == "/workspace/dist/bdwf.zip"
    assert "/workspace/src/bdwf/streaming/stream_job.py" in cmd and cmd[cmd.index("/workspace/src/bdwf/streaming/stream_job.py") + 1] == "run"
    assert _arg(cmd, "--checkpoint") == f"file:///tmp/bdwf-e7/{name}/checkpoint"
    assert _arg(cmd, "--local-copy") == f"file:///tmp/bdwf-e7/{name}/predictions"
    assert _arg(cmd, "--out") == f"hdfs:///predictions/e7/{name}"
    assert _arg(cmd, "--log-dir") == f"logs/e7/{name}"
    assert float(_arg(cmd, "--idle-stop")) == 70 and _arg(cmd, "--trigger") == "5s"
    assert _arg(cmd, "--model") == "hdfs:///models/A_h8_l96" and _arg(cmd, "--features") == "hdfs:///features/vn_3h"
    assert _arg(cmd, "--bootstrap") == "localhost:9092" and _arg(cmd, "--topic") == "observations"
    fast = E.stream_cmd(name, 36000, trigger="2s", master="local[2]", driver_memory="4g")
    assert float(_arg(fast, "--idle-stop")) == 30 and _arg(fast, "--trigger") == "2s"
    assert _arg(fast, "--master") == "local[2]" and _arg(fast, "--driver-memory") == "4g"


def test_producer_cmd_end_from_steps():
    cmd = E.producer_cmd(3600, 56, "logs/e7/x/producer.json")
    assert cmd[1:3] == ["-m", "bdwf.streaming.producer"]
    assert _arg(cmd, "--start") == "2024-01-01 00:00" and _arg(cmd, "--end") == "2024-01-07 21:00"
    assert float(_arg(cmd, "--speedup")) == 3600 and _arg(cmd, "--summary") == "logs/e7/x/producer.json"
    assert _arg(cmd, "--grid") == "data/vn_3h_grid" and _arg(cmd, "--topic") == "observations"


def test_dfs_replication_conf_in_both_spark_submits():          # R19
    for cmd in (E.stream_cmd("e7_s360_r0_X", 360), E.predict_cmd(6, 0)):
        i = cmd.index("--conf")
        assert cmd[i + 1] == "spark.hadoop.dfs.replication=1" and i < cmd.index("--py-files")


def test_predict_cmd_same_model_master_last_n():
    cmd = E.predict_cmd(5841, 2)
    assert _arg(cmd, "--master") == "local[4]" and _arg(cmd, "--driver-memory") == "2g"
    assert "/workspace/src/bdwf/spark/jobs/predict_job.py" in cmd
    assert _arg(cmd, "--out") == "hdfs:///predictions/e7/batch_k5841_r2"
    assert _arg(cmd, "--split") == "test" and _arg(cmd, "--last-n") == "5841"
    assert _arg(cmd, "--model") == "hdfs:///models/A_h8_l96" and _arg(cmd, "--features") == "hdfs:///features/vn_3h"


def test_written_path_takes_last_match_among_spark_logs():
    log = ("26/12/02 13:33:29 WARN NativeCodeLoader: x\nđã ghi results/benchmarks/E7/stream_runs/a.json\n"
           "26/12/02 INFO y\nđã ghi results/benchmarks/E7/stream_runs/b.json\n26/12/02 INFO ShutdownHookManager\n")
    assert E.written_path(log) == "results/benchmarks/E7/stream_runs/b.json"
    assert E.written_path("không có gì") is None


# ---------- stream_once / batch_once với subprocess giả ----------

STEPS = 3


class FakeJob:
    """spark-submit giả của stream_job: ghi started.json khi khởi động (nếu `start`), lúc wait() thì ghi sink cục bộ
    (22 dòng warm-up + 22 x STEPS dòng thật), progress.jsonl, bản ghi stream_run và dòng "đã ghi" vào log."""

    def __init__(self, cmd, stdout=None, stderr=None, env=None, *, start=True, n_predictions=None, exit_code=0,
                 stop_reason="idle", live_steps=STEPS):
        self.cmd, self.stdout, self.returncode, self.stop_reason = cmd, stdout, None, stop_reason
        self.live_steps = live_steps                     # < STEPS: job dừng khi còn thiếu dự báo thật
        self.name = _arg(cmd, "--out").rsplit("/", 1)[-1]
        self.paths = E.stream_paths(self.name)
        self.n_predictions, self.exit_code, self.terminated = n_predictions, exit_code, False
        if start:
            Path(self.paths["log_dir"]).mkdir(parents=True)
            Path(self.paths["log_dir"], "started.json").write_text("{}", encoding="utf-8")

    def poll(self):
        return self.returncode

    def wait(self, timeout=None):
        if self.returncode is None:
            n_live, steps = 22 * self.live_steps, self.live_steps
            df = pred_frame(np.full(n_live, 2.0), sent=2000.0 + np.repeat(np.arange(steps), 22) * 3.0, warm_rows=22,
                            batch_ids=np.repeat(np.arange(steps), 22))       # mốc thật đầu chung batch 0 với warm-up
            Path(self.paths["local_dir"]).mkdir(parents=True)
            df.to_parquet(Path(self.paths["local_dir"]) / "part-00000.parquet")
            with open(Path(self.paths["log_dir"], "progress.jsonl"), "w", encoding="utf-8") as f:
                for b in range(STEPS + 1):
                    f.write(json.dumps({"batchId": b, "numInputRows": 22, "durationMs": {"triggerExecution": 1000 + b}}) + "\n")
            rec = Path("results/benchmarks/E7/stream_runs/fake.json")
            rec.parent.mkdir(parents=True, exist_ok=True)
            n_pred = len(df) if self.n_predictions is None else self.n_predictions
            rec.write_text(json.dumps({"metrics": {"n_predictions": n_pred, "n_batches": STEPS + 1, "stop_reason": self.stop_reason,
                                                   "seconds": 42.0}}), encoding="utf-8")
            self.stdout.write("26/12/02 INFO SparkContext\nđã ghi results/benchmarks/E7/stream_runs/fake.json\n")
            self.returncode = self.exit_code
        return self.returncode

    def terminate(self):
        self.terminated, self.returncode = True, -15

    def kill(self):
        self.returncode = -9


def fake_producer_run(cmd, stdout=None, stderr=None, env=None, check=False):
    steps = STEPS
    Path(_arg(cmd, "--summary")).write_text(json.dumps(
        {"messages": 2112 + 22 * steps, "warmup_messages": 2112, "steps": steps, "seconds": 9.5, "max_lag_s": 0.004}),
        encoding="utf-8")
    return None


@pytest.fixture
def sandbox(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(E, "LOCAL_ROOT", (tmp_path / "tmp").as_posix())
    monkeypatch.setattr(E.subprocess, "run", fake_producer_run)
    jobs = []

    def install(**kw):
        def popen(cmd, **kwargs):
            jobs.append(FakeJob(cmd, **kwargs, **kw))
            return jobs[-1]
        monkeypatch.setattr(E.subprocess, "Popen", popen)
        return jobs
    return install


def test_stream_once_ok_counts_warmup_in_r17_check(sandbox):
    jobs = sandbox()
    m = E.stream_once(3600, STEPS, 0, poll_s=0.01)
    assert m["status"] == "ok", m
    assert m["n_local_rows"] == m["n_predictions"] == 22 * (STEPS + 1)       # gồm 22 dự báo warm-up
    assert m["n_live"] == 22 * (STEPS - 1) and m["n_excluded_warmup_batch"] == 22       # R18
    assert m["n_live"] + m["n_excluded_warmup_batch"] == m["n_expected_live"] == 22 * STEPS
    assert m["latency_p50_s"] == pytest.approx(2.0) and m["kept_up"] is True
    assert m["n_live_batches"] == STEPS - 1 and m["producer_max_lag_s"] == 0.004 and m["producer_seconds"] == 9.5
    assert m["stream_run_file"] == "results/benchmarks/E7/stream_runs/fake.json" and m["stop_reason"] == "idle"
    assert m["run_name"].startswith("e7_s3600_r0_") and Path(m["job_log"]).is_file()
    assert not jobs[0].terminated


def test_stream_once_count_mismatch(sandbox):
    sandbox(n_predictions=22 * (STEPS + 1) - 1)
    m = E.stream_once(3600, STEPS, 1, poll_s=0.01)
    assert m["status"] == "count_mismatch" and m["n_local_rows"] == 22 * (STEPS + 1)


@pytest.mark.parametrize("live_steps", [1, 2])
def test_stream_once_missing_live_predictions_is_incomplete(sandbox, live_steps):
    # 1: mọi dòng thật cùng batch với warm-up (R18 bỏ hết, như 3600000x khi job dừng giữa backlog) -> vẫn "incomplete",
    # không phải "error"; 2: còn dòng thật dùng được nhưng thiếu -> "incomplete"
    sandbox(live_steps=live_steps)
    m = E.stream_once(3600, STEPS, 0, poll_s=0.01)
    assert m["status"] == "incomplete" and m["n_expected_live"] == 22 * STEPS
    assert ("latency_p50_s" in m) == (live_steps > 1)


def test_stream_once_stop_reason_not_idle_is_not_ok(sandbox):
    sandbox(stop_reason="terminated")
    m = E.stream_once(3600, STEPS, 0, poll_s=0.01)
    assert m["status"] == "stop_terminated"


def test_stream_once_started_timeout_is_error_with_paths_and_stops_job(sandbox):
    jobs = sandbox(start=False)
    m = E.stream_once(3600, STEPS, 0, started_timeout=0.05, poll_s=0.01)
    assert m["status"] == "error" and "TimeoutError" in m["error"] and "started.json" in m["error"]
    assert m["run_name"].startswith("e7_s3600_r0_") and m["job_log"].endswith("_job.log")
    assert m["producer_log"].endswith("_producer.log") and "latency_p50_s" not in m
    assert jobs[0].terminated


def test_stream_once_job_exits_early_is_error(sandbox, monkeypatch):
    jobs = sandbox(start=False)
    monkeypatch.setattr(FakeJob, "poll", lambda self: 1)
    m = E.stream_once(3600, STEPS, 0, started_timeout=5, poll_s=0.01)
    assert m["status"] == "error" and "RuntimeError" in m["error"] and "thoát" in m["error"]
    assert len(jobs) == 1


def test_stream_once_producer_failure_is_error_with_producer_log(sandbox, monkeypatch):
    jobs = sandbox()

    def boom(cmd, **kw):
        raise E.subprocess.CalledProcessError(1, cmd)

    monkeypatch.setattr(E.subprocess, "run", boom)
    m = E.stream_once(3600, STEPS, 0, poll_s=0.01)
    assert m["status"] == "error" and "CalledProcessError" in m["error"] and m["producer_log"].endswith("_producer.log")
    assert jobs[0].terminated


def test_batch_once_reads_predict_record(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    calls = []

    def run(cmd, stdout=None, stderr=None, env=None, check=False, timeout=None):
        calls.append((cmd, timeout))
        Path("results/pipeline/predict").mkdir(parents=True)
        Path("results/pipeline/predict/p.json").write_text(json.dumps(
            {"metrics": {"n_windows": 132, "seconds": 12.0, "windows_per_s": 11.0}}), encoding="utf-8")
        stdout.write("INFO x\nđã ghi results/pipeline/predict/p.json\n")

    monkeypatch.setattr(E.subprocess, "run", run)
    m = E.batch_once(6, 1)
    assert _arg(calls[0][0], "--last-n") == "6" and _arg(calls[0][0], "--out") == "hdfs:///predictions/e7/batch_k6_r1"
    assert calls[0][1] == E.BATCH_TIMEOUT_S == 1800
    assert m == {"status": "ok", "n_windows": 132, "seconds": 12.0, "windows_per_s": 11.0,
                 "predict_file": "results/pipeline/predict/p.json", "job_log": m["job_log"]}


def test_batch_once_timeout_status(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    def run(cmd, timeout=None, **kw):
        raise E.subprocess.TimeoutExpired(cmd, timeout)

    monkeypatch.setattr(E.subprocess, "run", run)
    m = E.batch_once(6, 0)
    assert m["status"] == "timeout" and m["timeout_s"] == 1800 and m["job_log"].endswith(".log")
    assert "seconds" not in m


# ---------- CLI: ghi từng lần, lỗi không dừng, dừng mức nhanh hơn ----------

def test_cli_stream_writes_each_run_and_stops_after_level_never_kept_up(tmp_path, monkeypatch):
    seen = []

    def once(speedup, steps, idx, **kw):
        seen.append((speedup, idx))
        if speedup == 360 and idx == 2:
            raise RuntimeError("job hỏng")
        return {"status": "ok", "latency_p50_s": 1.0, "kept_up": speedup < 36000}

    monkeypatch.setattr(E, "stream_once", once)
    assert E.main(["stream", "--speeds", "360000", "360", "3600", "36000", "--out-dir", str(tmp_path)]) == 0
    assert seen == [(s, i) for s in (360, 3600, 36000) for i in range(4)]          # 360000 bị bỏ: 36000 không theo kịp
    recs = [json.loads(p.read_text(encoding="utf-8")) for p in sorted((tmp_path / "benchmarks/E7").glob("*.json"))]
    assert len(recs) == 12 and {r["config"]["engine"] for r in recs} == {"stream"}
    bad = [r for r in recs if r["metrics"]["status"] != "ok"]
    assert len(bad) == 1 and "job hỏng" in bad[0]["metrics"]["error"] and bad[0]["run_index"] == 2
    c = recs[0]["config"]
    assert c["checkpoint"].startswith("file:///tmp/bdwf-e7/") and c["checkpoint_note"]
    assert c["sink"].startswith("hdfs:///predictions/e7/") and c["offered_rate"] == pytest.approx(22 * 360 / 10800)
    assert c["steps"] == 6 and c["idle_stop"] == 70 and "node-1" in c["note"]
    assert len({r["config"]["session"] for r in recs}) == 1
    assert c["dfs_replication"] == "1" and "spark.hadoop.dfs.replication=1" in c["dfs_replication_via"]


def test_new_invocation_is_new_session_and_summary_uses_only_latest(tmp_path, monkeypatch):
    stamps = iter(["20261202T145343Z", "20261202T160000Z"])                # một stamp mỗi lần gọi CLI
    monkeypatch.setattr(E, "_stamp", lambda: next(stamps))
    p50 = {"v": 68.0}
    monkeypatch.setattr(E, "stream_once", lambda sp, steps, i, **kw: {"status": "ok", "latency_p50_s": p50["v"],
                                                                         "kept_up": True})
    E.main(["stream", "--speeds", "360", "--out-dir", str(tmp_path)])      # lần chạy hỏng (nhân bản 2): giữ làm lịch sử
    p50["v"] = 3.0
    E.main(["stream", "--speeds", "360", "--out-dir", str(tmp_path)])
    recs = [json.loads(p.read_text(encoding="utf-8")) for p in (tmp_path / "benchmarks/E7").glob("*.json")]
    assert len(recs) == 8 and {r["config"]["session"] for r in recs} == {"20261202T145343Z", "20261202T160000Z"}
    s = pd.read_csv(tmp_path / "benchmarks/E7" / "summary.csv")
    assert len(s) == 1 and s.iloc[0].session == "20261202T160000Z" and s.iloc[0].n_runs == 4
    assert s.iloc[0].latency_p50_s_mean == pytest.approx(3.0) and s.iloc[0].first_run_latency_p50_s == pytest.approx(3.0)


def test_cli_stream_timeout_counts_as_not_kept_up(tmp_path, monkeypatch):
    seen = []

    def once(speedup, steps, idx, **kw):
        seen.append((speedup, idx))
        return {"status": "timeout", "run_name": "x"} if speedup == 3600 else {"status": "ok", "kept_up": True}

    monkeypatch.setattr(E, "stream_once", once)
    assert E.main(["stream", "--speeds", "360", "3600", "36000", "--out-dir", str(tmp_path)]) == 0
    assert seen == [(s, i) for s in (360, 3600) for i in range(4)]                   # 36000 bị bỏ
    recs = [json.loads(p.read_text(encoding="utf-8")) for p in (tmp_path / "benchmarks/E7").glob("*.json")]
    timeouts = [r["metrics"] for r in recs if r["metrics"]["status"] == "timeout"]
    assert len(timeouts) == 4 and all("latency_p50_s" not in m and "kept_up" not in m for m in timeouts)
    assert "R18" in recs[0]["config"]["note"]


def test_cli_dry_run_prints_commands_and_writes_nothing(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(E, "stream_once", lambda *a, **k: pytest.fail("dry-run không được chạy"))
    monkeypatch.setattr(E, "batch_once", lambda *a, **k: pytest.fail("dry-run không được chạy"))
    assert E.main(["stream", "--speeds", "360", "--dry-run"]) == 0
    assert E.main(["batch", "--k", "6", "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "spark-submit --master 'local[4]'" in out and "bdwf.streaming.producer" in out and "--last-n 6" in out
    assert list(tmp_path.iterdir()) == []


# ---------- summary và hình ----------

def write_rec(d: Path, name, engine, level, session, idx, metrics):
    cfg = {"engine": engine, "session": session}
    if engine == "stream":
        cfg.update(speedup=level, steps=E.SPEED_STEPS[level], n_stations=22, offered_rate=E.offered_rate(level))
    else:
        cfg.update(k=level)
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_text(json.dumps({"experiment": "E7", "config": cfg, "metrics": metrics, "run_index": idx}),
                          encoding="utf-8")


def stream_m(p50, kept=True, status="ok"):
    return {"status": status, "latency_p50_s": p50, "latency_p95_s": p50 + 1, "latency_p99_s": p50 + 2,
            "latency_max_s": p50 + 3, "throughput_msg_s": 7.0, "batch_duration_p50_ms": 900.0, "kept_up": kept,
            "backlog_slope": 0.01 if kept else 0.5, "producer_max_lag_s": 0.01}


def test_summary_first_run_separate_mean_std_and_failed_excluded(tmp_path):
    d = tmp_path / "benchmarks/E7"
    write_rec(d, "old_r0.json", "stream", 360, "S1", 0, stream_m(99.0))                   # phiên cũ: bị thay
    for i, v in enumerate([10.0, 2.0, 4.0, 6.0]):
        write_rec(d, f"s360_r{i}.json", "stream", 360, "S2", i, stream_m(v))
    write_rec(d, "s360_r4.json", "stream", 360, "S2", 4, {"status": "error", "error": "x"})
    for i, v in enumerate([5.0, 50.0, 60.0, 70.0]):
        write_rec(d, f"s3600_r{i}.json", "stream", 3600, "S2", i, stream_m(v, kept=False))
    for i, v in enumerate([40.0, 10.0, 12.0, 14.0]):
        write_rec(d, f"b6_r{i}.json", "batch", 6, "S3", i, {"status": "ok", "seconds": v, "windows_per_s": 132 / v,
                                                             "n_windows": 132})
    path = E.write_summary_csv(tmp_path)
    s = pd.read_csv(path)
    assert list(s.columns) == E.SUMMARY_COLUMNS
    r = s[(s.engine == "stream") & (s.speedup == 360)].iloc[0]
    assert r.session == "S2" and r.first_run_latency_p50_s == 10.0
    assert r.latency_p50_s_mean == pytest.approx(4.0) and r.latency_p50_s_std == pytest.approx(2.0)
    assert r.n_measured_ok == 3 and r.n_failed == 1 and r.n_windows == 22 * 6 and bool(r.kept_up_all) is True
    assert r.offered_rate == pytest.approx(22 * 360 / 10800)
    q = s[(s.engine == "stream") & (s.speedup == 3600)].iloc[0]
    assert bool(q.kept_up_all) is False and q.n_kept_up == 0
    b = s[s.engine == "batch"].iloc[0]
    assert b.k == 6 and b.first_run_seconds == 40.0 and b.seconds_mean == pytest.approx(12.0)
    assert b.seconds_std == pytest.approx(2.0) and b.n_windows == 132


def test_summary_counts_timeout_as_not_kept_up(tmp_path):
    d = tmp_path / "benchmarks/E7"
    for i, st in enumerate(["ok", "ok", "ok", "timeout"]):                 # 2 lần đo kept_up + 1 lần đo timeout
        write_rec(d, f"a_r{i}.json", "stream", 360000, "S", i, stream_m(3.0) if st == "ok" else {"status": "timeout"})
    for i in range(4):                                                    # timeout mọi lần: không có số
        write_rec(d, f"b_r{i}.json", "stream", 3600000, "S", i, {"status": "timeout"})
    s = pd.read_csv(E.write_summary_csv(tmp_path))
    a = s[s.speedup == 360000].iloc[0]
    assert bool(a.kept_up_all) is False and a.n_kept_up == 2 and a.n_timeout == 1 and a.n_measured_ok == 2
    b = s[s.speedup == 3600000].iloc[0]
    assert bool(b.kept_up_all) is False and b.n_kept_up == 0 and b.n_timeout == 3 and pd.isna(b.latency_p50_s_mean)


def test_summary_has_n_live_and_excluded_means_for_stream_only(tmp_path):                     # M2
    d = tmp_path / "benchmarks/E7"
    for i, (nl, ne) in enumerate([(100, 5), (200, 7), (300, 9), (400, 11)]):                      # lần 0 = lần đầu, không tính
        write_rec(d, f"s_r{i}.json", "stream", 360, "S", i, {**stream_m(2.0), "n_live": nl, "n_excluded_warmup_batch": ne})
    write_rec(d, "s_r4.json", "stream", 360, "S", 4, {"status": "error", "n_live": 9999})                  # không ok: bỏ
    write_rec(d, "b_r1.json", "batch", 6, "S", 1, {"status": "ok", "seconds": 1.0, "windows_per_s": 1.0, "n_windows": 132})
    s = pd.read_csv(E.write_summary_csv(tmp_path))
    assert list(s.columns) == E.SUMMARY_COLUMNS and {"n_live_mean", "n_excluded_warmup_batch_mean"} <= set(s.columns)
    r = s[s.engine == "stream"].iloc[0]
    assert r.n_live_mean == pytest.approx(300.0) and r.n_excluded_warmup_batch_mean == pytest.approx(9.0)
    assert s[s.engine == "batch"][["n_live_mean", "n_excluded_warmup_batch_mean"]].isna().all().all()


def test_session_date_and_labels_only_when_sessions_differ():                                   # I1
    assert E.session_date("20261203T081157Z") == "2026-12-03" and E.session_date("S") == "S"
    same = pd.DataFrame({"speedup": [360, 3600], "session": ["20261202T154754Z", "20261202T154754Z"]})
    assert E.session_labels(same) == {}
    diff = pd.DataFrame({"speedup": [360, 3600000], "session": ["20261202T154754Z", "20261203T081157Z"]})
    assert E.session_labels(diff) == {360: "phiên 2026-12-02", 3600000: "phiên 2026-12-03"}


def test_wrap_caption_keeps_every_line_within_width_and_keeps_all_text():                       # I2
    parts = ["batch = " + E.BATCH_LATENCY + "; stream = " + E.STREAM_LATENCY_SCOPE, E.SESSION_FOOTNOTE]
    out = E.wrap_caption(*parts, width=90)
    assert all(len(line) <= 90 for line in out.split("\n")) and out.count("\n") >= 3
    assert " ".join(out.split()) == " ".join(" ".join(parts).split())
    assert "KHÔNG gồm thời gian ghi sink" in out and "seconds của predict_job" in out


def test_is_behind_only_for_kept_up_false():                                                    # M3
    assert E._is_behind(False) and E._is_behind("False") and not E._is_behind(True) and not E._is_behind(float("nan"))


def test_plot_with_different_sessions_and_not_kept_up_pair_writes_pngs(tmp_path):
    d = tmp_path / "benchmarks/E7"
    for lvl, k, sess, kept in ((360, 6, "20261202T154754Z", True), (3600, 56, "20261203T081157Z", False)):
        for i in range(4):
            write_rec(d, f"s{lvl}_r{i}.json", "stream", lvl, sess, i, stream_m(2.0 + i, kept=kept))
            write_rec(d, f"b{k}_r{i}.json", "batch", k, "20261202T170702Z", i,
                      {"status": "ok", "seconds": 20.0 + i, "windows_per_s": 1.0, "n_windows": 22 * k})
    paths = E.plot_e7(tmp_path, tmp_path / "figures")
    assert sorted(p.name for p in paths) == ["e7_batch_vs_stream.png", "e7_latency.png"]


def test_plot_writes_two_pngs(tmp_path):
    d = tmp_path / "benchmarks/E7"
    for i in range(4):
        write_rec(d, f"t_r{i}.json", "stream", 360000, "S", i, {"status": "timeout"})
    for lvl, k, base in ((360, 6, 2.0), (3600, 56, 3.0)):
        for i in range(4):
            write_rec(d, f"s{lvl}_r{i}.json", "stream", lvl, "S", i, stream_m(base + i, kept=lvl == 360))
            write_rec(d, f"b{k}_r{i}.json", "batch", k, "S", i, {"status": "ok", "seconds": 20.0 + i,
                                                                 "windows_per_s": 1.0, "n_windows": 22 * k})
    paths = E.plot_e7(tmp_path, tmp_path / "figures")
    assert sorted(p.name for p in paths) == ["e7_batch_vs_stream.png", "e7_latency.png"]
    for p in paths:
        assert p.read_bytes()[:4] == PNG_MAGIC
    assert (tmp_path / "benchmarks/E7" / "summary.csv").is_file()
