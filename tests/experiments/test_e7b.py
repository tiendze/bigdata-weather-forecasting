"""Code nhóm viết (không thuộc thuml). Test phần thuần của bộ chạy E7b: số đo, đối chiếu, dựng lệnh, tổng hợp."""
import json

import numpy as np
import pandas as pd
import pytest

from bdwf.common.channels import CHANNELS
from bdwf.common.results import write_result
from bdwf.experiments import e7b_stream as E

K = len(CHANNELS)


def test_backlog_counts_network_windows():
    assert E.backlog_stats(np.array([0., 1, 2, 3]), np.array([0.5, 1.5, 2.5, 3.5])) == {
        "backlog_max_windows": 1, "backlog_at_end_windows": 1}
    assert E.backlog_stats(np.array([0., 1, 2, 3]), np.array([5., 5, 9, 9])) == {
        "backlog_max_windows": 4, "backlog_at_end_windows": 4}


def test_network_metrics_separate_units_and_drop_warmup():
    pred = pd.DataFrame({"warmup": [True, False, False, False, False], "batch_id": [0, 1, 1, 2, 2],
                         "sent_at": [100., 200, 201, 202, 203], "processed_at": [150., 202, 202, 204, 204]})
    progress = [{"batchId": b, "timestamp": pd.Timestamp(t, unit="s", tz="UTC").isoformat(), "numInputRows": 44,
                 "durationMs": {"triggerExecution": 2000}} for b, t in ((0, 149), (1, 201), (2, 203))]
    m = E.network_metrics(pred, progress, 5.0, 22)
    assert m["n_live"] == 4 and m["latency_p50_s"] == pytest.approx(1.5)
    assert m["throughput_network_windows_per_s"] == pytest.approx(1.0)
    assert m["throughput_msg_per_s"] == pytest.approx(22.0)
    assert m["input_msg_per_s"] == pytest.approx(22 * m["input_network_windows_per_s"])
    assert m["busy_msg_per_s"] == pytest.approx(22.0)                    # 88 bản tin / 4 s bận
    assert m["commit_latency_p50_s"] == pytest.approx(2.5)


def test_compare_restores_token_order():
    ref = np.random.default_rng(0).normal(size=(3, 8, 2 * K)).astype(np.float32)         # (N, H, S*K)
    station = ref.reshape(3, 8, 2, K).transpose(0, 2, 1, 3).reshape(3, 2, 8 * K)
    ok = E.compare(station, ref)
    assert ok["passed"] and ok["max_abs_diff"] == 0 and ok["n_values"] == ref.size
    assert not E.compare(station[:, ::-1], ref)["passed"]                # đảo trạm phải bị phát hiện


def test_read_station_files_rejects_duplicate_windows(tmp_path):
    rows = pd.DataFrame({"station": ["A", "B"], "ts_last": pd.Timestamp("2024-01-01"), "batch_id": 0,
                         "y": [[1.0], [2.0]]})
    rows.to_parquet(tmp_path / "part-000000.parquet")
    pred, y = E.read_station_files(str(tmp_path), ["B", "A"])
    assert len(pred) == 1 and y.tolist() == [[[2.0], [1.0]]]   # thứ tự của checkpoint
    rows.assign(batch_id=1).to_parquet(tmp_path / "part-000001.parquet")
    with pytest.raises(ValueError, match="trùng"):
        E.read_station_files(str(tmp_path), ["B", "A"])


def test_commands():
    a = E.parse_args(["bench"])
    assert a.speeds == [3600, 360000]
    cmd = E.job_cmd("r", "/e2/e7b/r", 3600, a)
    assert "spark.task.cpus=2" in cmd and float(cmd[cmd.index("--idle-stop") + 1]) >= E.WARMUP_PAUSE + E.STEP_TIMEOUT
    feed = E.feed_cmd(3600, 12, "s.json", "late")
    assert feed[feed.index("--scenario") + 1] == "late" and feed[feed.index("--warmup-steps") + 1] == "98"
    with pytest.raises(SystemExit):
        E.parse_args(["bench", "--measured", "1"])


def test_summary_uses_latest_session_and_keeps_failures_visible(tmp_path):
    def bench(session, index, status="ok", p50=2.0):
        m = {"status": status}
        if status == "ok":
            m.update(latency_p50_s=p50, kept_up=True, parity={"max_abs_diff": 1e-6, "mean_abs_diff": 1e-7})
        write_result("E7b", {"speedup": 3600, "steps": 56, "session": session}, m, out_dir=tmp_path, env={},
                     run_index=index)

    bench("s1", 1, p50=99.0)
    for i, p50 in enumerate((50.0, 1.0, 3.0)):
        bench("s2", i, p50=p50)
    bench("s2", 3, status="timeout")
    write_result("E7b_check", {"kind": "smoke", "session": "s2"}, {"status": "ok", "n_dup": 0}, out_dir=tmp_path, env={})
    assert [p.name for p in E.write_summaries(tmp_path)] == ["summary.csv", "checks.csv"]
    row = pd.read_csv(tmp_path / "benchmarks/E7b/summary.csv").iloc[0]
    assert row["latency_p50_s_mean"] == 2.0 and (row["n_ok"], row["n_measured"]) == (2, 3)
    assert not row["kept_up_all"]                                        # có lần timeout thì không coi là theo kịp
    assert json.loads(json.dumps(pd.read_csv(tmp_path / "benchmarks/E7b/checks.csv").iloc[0]["status"])) == "ok"
