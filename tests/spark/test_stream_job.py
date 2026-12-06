"""Code nhóm viết (không thuộc thuml).

Test job Structured Streaming `bdwf.streaming.stream_job` (FR-SRV-3, X1) trong container (local[2], file:///):
nguồn là thư mục file JSON-lines (mỗi file một micro-batch nhờ maxFilesPerTrigger=1, trigger availableNow) thay cho
Kafka; dòng nào cũng là chuỗi JSON của producer như cột `value` của Kafka nên đi qua CÙNG `parse_messages`.
Dự báo streaming phải khớp `predict_windows(make_windows(...))` của Phase 6 trên cùng chuỗi (atol 1e-5).

Chạy: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_stream_job.py -q
"""
import json
import os
import time

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("pyspark")

from bdwf.common.channels import CHANNELS  # noqa: E402
from bdwf.common.results import write_result  # noqa: E402
from bdwf.spark.predict import predict_windows  # noqa: E402
from bdwf.spark.windows import make_windows  # noqa: E402
from bdwf.streaming import stream_job as S  # noqa: E402
from bdwf.streaming.producer import iter_messages, warmup_messages  # noqa: E402
from tests.helpers.tiny_export import STATIONS  # noqa: E402
from tests.helpers.tiny_model import make_model_dir  # noqa: E402

L, H = 96, 8
N_STEPS = 110
SINK_COLUMNS = ["station", "t_start", "ts_last", "horizon", "y", "model", "run_id", "sent_at", "warmup",
                "processed_at", "n_dup", "n_late", "batch_id"]


def make_grid():
    """STATIONS x 110 mốc 3 giờ, có khoảng NaN dài và một dòng toàn null; đủ cột mask cho producer."""
    ts = pd.date_range("2024-01-01 00:00", periods=N_STEPS, freq="3h")
    rng = np.random.default_rng(1)
    parts = []
    for st in STATIONS:
        df = pd.DataFrame({"station": st, "country": "VM", "ts": ts})
        for c in CHANNELS:
            df[c] = rng.normal(size=N_STEPS) * 4 + 20
            df["mask_" + c] = 1
        parts.append(df)
    grid = pd.concat(parts, ignore_index=True)
    grid.loc[20:40, "temperature"] = np.nan
    grid.loc[20:40, "mask_temperature"] = 0
    for c in CHANNELS:
        grid.loc[N_STEPS + 100, c] = np.nan
        grid.loc[N_STEPS + 100, "mask_" + c] = 0
    return grid


def make_stats():
    keys = [f"{s}__{c}" for s in STATIONS for c in CHANNELS]
    return {k: {"mean": 0.3 * (i + 1), "std": 0.5 + 0.25 * i} for i, k in enumerate(keys)}


def write_batches(src, batches):
    """Mỗi batch một file JSON-lines; mtime tăng dần để file source đọc đúng thứ tự."""
    src.mkdir()
    base = time.time() - 1000
    for i, batch in enumerate(batches):
        path = src / f"b{i:03d}.jsonl"
        path.write_text("".join(json.dumps(m, allow_nan=False) + "\n" for m in batch), encoding="utf-8")
        os.utime(path, (base + i, base + i))


def grid_df(spark, tmp_path, grid):
    d = tmp_path / "grid"
    d.mkdir()
    grid.to_parquet(d / "grid.parquet", index=False, coerce_timestamps="us")     # Spark 3.x không đọc ns
    return spark.read.parquet(str(d))


def test_stream_predictions_match_batch_predictions(spark, tmp_path):
    grid, stats = make_grid(), make_stats()
    d = make_model_dir(tmp_path / "m_stream", L, H)
    start = grid["ts"].iloc[L].strftime("%Y-%m-%d %H:%M")
    end = grid["ts"].iloc[N_STEPS - 1].strftime("%Y-%m-%d %H:%M")
    warm, live = list(warmup_messages(grid, start, L)), list(iter_messages(grid, start, end))
    now = time.time()
    for m in warm + live:
        m["sent_at"] = now
    n_st = len(STATIONS)
    dups = [dict(m) for m in live[n_st:n_st + 2]]                           # gửi lại 2 message ở batch sau
    # warm-up tách 2 batch: batch đầu chưa đủ 96 mốc -> hàm state trả DataFrame rỗng qua Arrow
    batches = [warm[:50 * n_st], warm[50 * n_st:], live[:n_st], live[n_st:6 * n_st] + dups, live[6 * n_st:]]
    write_batches(tmp_path / "src", batches)

    raw = spark.readStream.option("maxFilesPerTrigger", 1).text(str(tmp_path / "src"))
    preds = S.build_predictions(S.parse_messages(raw), stats, str(d), "m_stream", 16, L)
    out, local = tmp_path / "out", tmp_path / "local"
    listener = S.progress_listener(str(tmp_path / "log"), "stream_test")
    spark.streams.addListener(listener)
    try:
        q = S.start_stream(preds, str(out), S.local_uri(str(local)), str(tmp_path / "ckpt"), {"availableNow": True})
        q.awaitTermination()
        deadline = time.time() + 20                                          # listener nhận sự kiện bất đồng bộ
        while listener.n_input_rows < sum(map(len, batches)) and time.time() < deadline:
            time.sleep(0.2)
    finally:
        spark.streams.removeListener(listener)

    sink = spark.read.parquet(str(out))
    assert sink.columns == SINK_COLUMNS and "x" not in sink.columns
    rows = sink.collect()                                                    # 30 dòng nhỏ trong test
    assert len(rows) == n_st * (N_STEPS - L + 1)                             # mỗi cửa sổ đủ 96 một dự báo
    assert {r.batch_id for r in rows} == {1, 2, 3, 4}                         # batch 0 (50 mốc warm-up): chưa có cửa sổ
    assert all(r.processed_at >= r.sent_at for r in rows)
    assert sum(r.warmup for r in rows) == n_st                               # cửa sổ đầu kết thúc ở mốc warm-up cuối
    assert max(r.n_dup for r in rows) == 1 and max(r.n_late for r in rows) == 0
    assert all((r.horizon, r.model, r.run_id) == (H, "dlinear", "m_stream") for r in rows)
    assert spark.read.parquet(str(local)).count() == len(rows)

    ref = predict_windows(make_windows(grid_df(spark, tmp_path, grid), stats, L, H), str(d), 16)
    expected = {(r.station, pd.Timestamp(r.t_start)): r.y for r in ref.collect()}
    assert len(expected) == len(rows)
    for r in rows:
        assert pd.Timestamp(r.ts_last) == pd.Timestamp(r.t_start) + pd.Timedelta(hours=3 * (L - 1))
        np.testing.assert_allclose(np.array(r.y, dtype=np.float32),
                                   np.array(expected[(r.station, pd.Timestamp(r.t_start))], dtype=np.float32), atol=1e-5)

    # compare (R10) trên chính đầu ra này và đầu ra batch
    ref.write.parquet(str(tmp_path / "batch"))
    c = S.compare_stream(spark, str(out), str(tmp_path / "batch"), 1e-5)
    assert c["passed"] is True and c["n_joined"] == c["n_stream"] == len(rows) and c["n_unmatched"] == 0
    assert c["max_abs_diff"] <= 1e-5

    # log tiến độ: started.json + một dòng progress mỗi micro-batch
    assert listener.n_input_rows == sum(map(len, batches)) and listener.last_rows_at is not None
    assert listener.last_batch_id == q.lastProgress["batchId"]
    assert json.loads((tmp_path / "log" / "started.json").read_text(encoding="utf-8"))["run_name"] == "stream_test"
    lines = (tmp_path / "log" / "progress.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == listener.n_batches >= 5
    assert sum(json.loads(ln)["numInputRows"] for ln in lines) == listener.n_input_rows


@pytest.fixture
def results_in_tmp(monkeypatch, tmp_path):
    def _write(experiment, config, metrics, **kw):
        return write_result(experiment, config, metrics, out_dir=tmp_path / "results", **kw)
    monkeypatch.setattr(S, "write_result", _write)
    return tmp_path / "results"


def _pred_df(spark, ys, run_id="A_h8_l96", horizon=2):
    rows = [("VMS1", (pd.Timestamp("2024-01-01") + pd.Timedelta(hours=3 * i)).to_pydatetime(), horizon, y, run_id)
            for i, y in enumerate(ys)]
    return spark.createDataFrame(rows, "station string, t_start timestamp, horizon int, y array<float>, run_id string")


def test_compare_command_detects_differences(spark, tmp_path, results_in_tmp):
    ys = [[0.0, 1.0, 2.0, 3.0], [4.0, 5.0, 6.0, 7.0]]
    _pred_df(spark, ys).write.parquet(str(tmp_path / "batch"))
    _pred_df(spark, [[v + 0.5 for v in y] for y in ys][:1]).write.parquet(str(tmp_path / "off"))
    _pred_df(spark, [ys[0][:3]]).write.parquet(str(tmp_path / "short"))
    _pred_df(spark, ys, run_id="B_h8_l96").write.parquet(str(tmp_path / "other"))

    ok = S.main(["compare", "--stream", str(tmp_path / "batch"), "--batch", str(tmp_path / "batch")])
    assert ok["passed"] is True and ok["n_joined"] == 2 and ok["max_abs_diff"] == 0.0
    off = S.main(["compare", "--stream", str(tmp_path / "off"), "--batch", str(tmp_path / "batch"), "--atol", "0.1"])
    assert off["passed"] is False and off["max_abs_diff"] == pytest.approx(0.5) and off["n_joined"] == 1
    assert S.compare_stream(spark, str(tmp_path / "short"), str(tmp_path / "batch"), 1e-5)["passed"] is False
    assert S.compare_stream(spark, str(tmp_path / "other"), str(tmp_path / "batch"), 1e-5)["passed"] is False
    assert len(list(results_in_tmp.glob("benchmarks/E7/checks/*.json"))) == 2


def test_qualify_path_fills_scheme_and_authority(spark, tmp_path):
    """Checkpoint của streaming đi qua Hadoop FileContext (không tự điền authority cho "hdfs:///…"): driver phải
    chuẩn hóa bằng FileSystem.makeQualified. Trong test fs.defaultFS = file:///."""
    p = (tmp_path / "ckpt").as_posix()
    assert S.qualify_path(spark, "file://" + p) == "file:" + p
    assert S.qualify_path(spark, p) == "file:" + p                                 # không scheme -> theo fs.defaultFS
    assert S.qualify_path(spark, p + "/") == "file:" + p


def test_listener_refuses_reused_log_dir(spark, tmp_path):
    for name in ("started.json", "progress.jsonl"):
        d = tmp_path / name.split(".")[0]
        d.mkdir()
        (d / name).write_text("{}", encoding="utf-8")
        with pytest.raises(FileExistsError, match="--out"):
            S.progress_listener(str(d), "r")
    S.progress_listener(str(tmp_path / "moi"), "r")                                  # thư mục mới: được


def test_check_inputs_rejects_proposed_wrong_commit_and_missing_stats():
    cfg = {"role": "A", "n_channels": 8, "data_meta_commit": "abc"}
    meta = {"git_commit": "abc", "stations": ["VMS1"]}
    stats = {f"VMS1__{c}": {"mean": 0.0, "std": 1.0} for c in CHANNELS}
    S.check_inputs(cfg, meta, stats)
    S.check_inputs(dict(cfg, role="B"), meta, stats)
    with pytest.raises(ValueError, match="role"):
        S.check_inputs(dict(cfg, role="proposed"), meta, stats)
    with pytest.raises(ValueError, match="n_channels"):
        S.check_inputs(dict(cfg, n_channels=176), meta, stats)
    with pytest.raises(ValueError, match="commit"):
        S.check_inputs(dict(cfg, data_meta_commit="khac"), meta, stats)
    with pytest.raises(ValueError, match="VMS2__temperature"):
        S.check_inputs(cfg, dict(meta, stations=["VMS1", "VMS2"]), stats)


def test_parse_args_defaults_and_trigger():
    a = S.parse_args(["run", "--bootstrap", "localhost:9092", "--topic", "observations", "--features", "f",
                      "--model", "hdfs:///models/A_h8_l96", "--out", "hdfs:///predictions/stream_r1/"])
    assert (a.trigger, a.starting_offsets, a.batch_size, a.shuffle_partitions, a.idle_stop, a.max_seconds) == (
        "5 seconds", "latest", 256, 4, 30.0, 0.0)
    assert a.run_name == "stream_r1" and a.checkpoint == "hdfs:///predictions/stream_r1_checkpoint"
    assert a.log_dir == "logs/stream/stream_r1" and a.local_copy == "logs/stream/stream_r1/predictions"
    assert S.parse_args(["run", "--bootstrap", "b", "--topic", "t", "--features", "f", "--model", "m", "--out", "o",
                         "--trigger", "5s"]).trigger == "5 seconds"
    c = S.parse_args(["compare", "--stream", "s", "--batch", "b"])
    assert c.atol == 1e-5
    assert S.local_uri("file:///x/y") == "file:///x/y" and S.local_uri("/x/y") == "file:///x/y"
    assert S.local_uri("rel/p").startswith("file:///") and S.local_uri("rel/p").endswith("/rel/p")


class _Query:
    def __init__(self, done_after=None):
        self.calls, self.done_after = 0, done_after

    def awaitTermination(self, timeout=None):
        self.calls += 1
        return self.done_after is not None and self.calls >= self.done_after

    @property
    def status(self):                   # R20: wait_until_stop đọc query.status; ở đây không còn dữ liệu chờ
        return {"message": "Waiting for data to arrive", "isDataAvailable": False, "isTriggerActive": False}


class _Tracker:
    def __init__(self, last_rows_at, last_batch_id=None):
        self.last_rows_at, self.last_batch_id = last_rows_at, last_batch_id


def test_drain_listener_waits_for_last_batch_then_gives_up():
    q = _Query()
    q.lastProgress = {"batchId": 3}
    t = time.time()
    S.drain_listener(q, _Tracker(None, last_batch_id=3), timeout=5)               # đã thấy batch cuối: không chờ
    q0 = _Query()
    q0.lastProgress = None
    S.drain_listener(q0, _Tracker(None), timeout=5)                               # chưa có batch nào: không chờ
    assert time.time() - t < 1
    S.drain_listener(q, _Tracker(None, last_batch_id=2), timeout=0.3)             # thiếu batch cuối: chờ tới hạn
    assert time.time() - t >= 0.3


def test_wait_until_stop_reasons():
    assert S.wait_until_stop(_Query(done_after=2), _Tracker(None), 30, 0) == "terminated"
    assert S.wait_until_stop(_Query(), _Tracker(time.time() - 100), 30, 0) == "idle"
    assert S.wait_until_stop(_Query(), _Tracker(None), 30, 1e-9) == "max_seconds"   # chưa nhận dòng nào: không idle
