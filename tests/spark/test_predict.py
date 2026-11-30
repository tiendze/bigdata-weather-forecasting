"""Code nhóm viết (không thuộc thuml).

Test `bdwf.spark.predict` và `bdwf.spark.jobs.predict_job` (FR-SRV-1, FR-ML-9) trên mô hình DLinear nhỏ được export
THẬT bằng `bdwf.ml.export.export_checkpoint` (TorchScript, `config.json`):
- đầu ra Spark (`mapInPandas`, `local[2]`) trùng `model.ts` gọi trực tiếp trên cùng cửa sổ (atol 1e-5);
- model chỉ nạp một lần mỗi tiến trình Python worker dù có nhiều batch/partition/task (R10);
- bảo vệ addFile thư mục cục bộ khi master không phải local (R6);
- job `predict_job` trên tập đặc trưng nhỏ dựng từ `tiny_export`, kể cả đối chiếu mẫu với `test_preds.npz` giả (R13).

Mỗi test dùng tên thư mục model DUY NHẤT: phiên Spark dùng chung cả session, cùng tên addFile từ hai đường dẫn khác
nhau sẽ xung đột.

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_predict.py -q
"""
import json
import os

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("pyspark")
import torch  # noqa: E402

from bdwf.common.results import write_result  # noqa: E402
from bdwf.common.splits import split_index_range  # noqa: E402
from bdwf.ml.export import export_checkpoint, load_torchscript_cpu  # noqa: E402
from bdwf.ml.models import build_model, load_config  # noqa: E402
from bdwf.ml.vn_data import load_vn_arrays  # noqa: E402
from bdwf.ml.windows import window_starts  # noqa: E402
from bdwf.spark import predict as P  # noqa: E402
from bdwf.spark.features import CHANNELS  # noqa: E402
from bdwf.spark.jobs import predict_job as J  # noqa: E402
from bdwf.spark.windows import WINDOW_SCHEMA  # noqa: E402
from tests.helpers.tiny_export import STATIONS, make_tiny_export  # noqa: E402

K = len(CHANNELS)
HP = load_config()["dlinear"]["params"]


def make_model_dir(path, lookback, horizon, data_meta_commit="tiny", seed=0):
    """Export thật một DLinear nhỏ (vai trò A, mọi trạm dùng chung trọng số) vào `path`; trả về path."""
    torch.manual_seed(seed)
    model = build_model("dlinear", K, lookback, horizon, HP).eval()
    meta = {"model": "dlinear", "role": "A", "n_channels": K, "lookback": lookback, "horizon": horizon,
            "hparams": HP, "channels": list(CHANNELS), "stations": list(STATIONS),
            "columns": [f"{s}__{c}" for s in STATIONS for c in CHANNELS],
            "mean": [0.0] * K, "std": [1.0] * K, "data_meta_commit": data_meta_commit, "seed": seed}
    export_checkpoint(model, meta, path, torch.randn(2, lookback, K))
    return path


def windows_pdf(n, lookback, seed=0, offset=0):
    """n cửa sổ giả: station S0..S2, t_start duy nhất (offset + i) * 3 giờ, x ngẫu nhiên float32 độ dài lookback*K."""
    rng = np.random.default_rng(seed)
    idx = np.arange(offset, offset + n)
    return pd.DataFrame({
        "station": [f"S{i % 3}" for i in idx],
        "t_start": pd.Timestamp("2020-01-01") + pd.to_timedelta(idx * 3, unit="h"),
        "x": pd.Series(list(rng.normal(size=(n, lookback * K)).astype(np.float32)), dtype=object)})


def windows_df(spark, pdf):
    """pandas -> DataFrame Spark theo WINDOW_SCHEMA (createDataFrame không nhận np.float32 nên đổi x sang list float)."""
    rows = [(s, t.to_pydatetime(), x.tolist()) for s, t, x in zip(pdf["station"], pdf["t_start"], pdf["x"])]
    return spark.createDataFrame(rows, WINDOW_SCHEMA)


def direct_forward(model_dir, x2d, lookback):
    ts = load_torchscript_cpu(model_dir / "model.ts")
    with torch.no_grad():
        return ts(torch.from_numpy(x2d).reshape(-1, lookback, K)).reshape(len(x2d), -1).numpy()


def with_small_arrow_batches(spark, n):
    """Context: ép Arrow chia partition thành nhiều batch nhỏ; trả lại giá trị cũ khi thoát (spark dùng chung session)."""
    class _Ctx:
        def __enter__(self):
            self.old = spark.conf.get("spark.sql.execution.arrow.maxRecordsPerBatch")
            spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", str(n))

        def __exit__(self, *exc):
            spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", self.old)
    return _Ctx()


# ---------------------------------------------------------------- lõi suy luận dùng chung (R9)

def test_forward_array_batching_equals_direct(tmp_path):
    d = make_model_dir(tmp_path / "m_forward", 8, 4)
    model, cfg = P.load_model(d)
    x = np.random.default_rng(1).normal(size=(37, 8 * K)).astype(np.float32)
    got = P.forward_array(model, x, cfg["lookback"], cfg["n_channels"], batch_size=10)   # 4 chunk, chunk cuối lẻ
    assert got.shape == (37, 4 * K) and got.dtype == np.float32
    np.testing.assert_allclose(got, direct_forward(d, x, 8), atol=1e-5)


def test_stack_windows_rejects_wrong_length():
    ok = pd.Series([np.zeros(8 * K, dtype=np.float32)] * 2)
    assert P.stack_windows(ok, 8, K).shape == (2, 8 * K)
    bad = pd.Series([np.zeros(8 * K, dtype=np.float32), np.zeros(8 * K - 1, dtype=np.float32)])
    with pytest.raises(ValueError, match=r"lookback\*n_channels"):
        P.stack_windows(bad, 8, K)


def test_model_loaded_once_across_batches_and_tasks_in_process(tmp_path):
    d = make_model_dir(tmp_path / "m_inproc", 8, 4)
    before = P.model_load_count()

    def batches():
        yield from (windows_pdf(50, 8, seed=1), windows_pdf(30, 8, seed=2, offset=50), windows_pdf(70, 8, seed=3, offset=80))

    n1 = sum(len(o) for o in P.predict_partition(batches(), str(d), 16, "m_inproc"))        # "task" 1
    n2 = sum(len(o) for o in P.predict_partition(batches(), str(d), 16, "m_inproc"))        # "task" 2 trong cùng worker
    assert (n1, n2) == (150, 150)
    assert P.model_load_count() - before == 1


def test_predict_partition_rejects_wrong_length_and_missing_dir(tmp_path):
    d = make_model_dir(tmp_path / "m_badlen", 8, 4)
    with pytest.raises(ValueError, match=r"lookback\*n_channels"):
        list(P.predict_partition([windows_pdf(3, 6)], str(d), 16, "m_badlen"))              # x ứng với lookback 6
    with pytest.raises(FileNotFoundError, match="model"):
        list(P.predict_partition([windows_pdf(3, 8)], str(tmp_path / "khong_co"), 16, "x"))


def test_predict_partition_empty_input_yields_nothing(tmp_path):
    d = make_model_dir(tmp_path / "m_empty", 8, 4)
    assert sum(len(o) for o in P.predict_partition([windows_pdf(0, 8)], str(d), 16, "m_empty")) == 0


# ---------------------------------------------------------------- Spark: mapInPandas

def test_predict_windows_matches_model_ts_directly(spark, tmp_path):
    L, H, n = 8, 4, 500
    d = make_model_dir(tmp_path / "m_equiv", L, H)
    pdf = windows_pdf(n, L, seed=5)
    df = windows_df(spark, pdf).repartition(5)
    with with_small_arrow_batches(spark, 40):                                              # nhiều batch Arrow mỗi partition
        out = P.predict_windows(df, str(d), batch_size=16)
        assert out.columns == ["station", "t_start", "horizon", "y", "model", "run_id"]
        rows = out.collect()                                                               # chỉ 500 dòng nhỏ trong test
    assert len(rows) == n
    expected = direct_forward(d, np.stack(pdf["x"].to_numpy()), L)
    by_key = {(r.station, pd.Timestamp(r.t_start)): r for r in rows}
    assert len(by_key) == n
    for i, (st, t) in enumerate(zip(pdf["station"], pdf["t_start"])):
        r = by_key[(st, t)]
        assert (r.horizon, r.model, r.run_id) == (H, "dlinear", "m_equiv")
        assert len(r.y) == H * K
        np.testing.assert_allclose(np.array(r.y, dtype=np.float32), expected[i], atol=1e-5)


def test_model_loaded_once_per_worker_process(spark, tmp_path):
    L, H, n = 8, 4, 600
    d = make_model_dir(tmp_path / "m_loadpid", L, H)
    name = d.name
    df = windows_df(spark, windows_pdf(n, L, seed=6)).repartition(6)  # 6 task > 2 lõi: worker tái dùng
    spark.sparkContext.addFile(str(d), recursive=True)

    def diag(batches):
        import os

        import pandas as pd
        from pyspark import SparkFiles

        from bdwf.spark.predict import model_load_count, predict_partition

        before = model_load_count()
        counted = {"batches": 0}

        def counting(it):
            for b in it:
                counted["batches"] += 1
                yield b

        rows = sum(len(o) for o in predict_partition(counting(batches), SparkFiles.get(name), 16, name))
        yield pd.DataFrame({"pid": [os.getpid()], "before": [before], "after": [model_load_count()], "rows": [rows],
                            "batches": [counted["batches"]]})

    with with_small_arrow_batches(spark, 20):
        res = df.mapInPandas(diag, "pid long, before long, after long, rows long, batches long").collect()
    assert sum(r.rows for r in res) == n
    assert all(r.batches > 1 for r in res)                                                 # nhiều batch mỗi partition
    pids = {r.pid for r in res}
    assert len(res) == 6 and len(pids) < len(res)                                          # có worker chạy >= 2 task
    for pid in pids:        # bộ đếm là của cả tiến trình (worker sống qua các test): đếm số lần nạp TRONG test này
        mine = [r for r in res if r.pid == pid]
        assert max(r.after for r in mine) - min(r.before for r in mine) == 1


def test_check_distributable_rejects_local_dir_on_cluster_master():
    P.check_distributable("local[2]", "/tmp/model")                                         # local: được
    P.check_distributable("local", "file:///tmp/model")
    P.check_distributable("spark://node-1:7077", "hdfs:///models/A_h8_l96")                 # HDFS: được
    for master in ("spark://node-1:7077", "local-cluster[1,1,1024]", "yarn"):               # local-cluster KHÔNG phải local
        for bad in ("/tmp/model", "file:///tmp/model", "relative/model"):
            with pytest.raises(ValueError, match="hdfs://"):
                P.check_distributable(master, bad)


# ---------------------------------------------------------------- job predict_job

L_JOB, H_JOB = 4, 2


def make_features(tmp_path):
    """Tập đặc trưng nhỏ như `/features/vn_3h`: grid/ (bảng dài), stats.json, meta.json (từ tiny_export)."""
    feat = make_tiny_export(tmp_path / "features")
    stats = json.loads((feat / "stats.json").read_text(encoding="utf-8"))
    for i, key in enumerate(stats):
        stats[key].update(mean=0.3 * (i + 1), std=0.5 + 0.25 * i)
    (feat / "stats.json").write_text(json.dumps(stats), encoding="utf-8")
    vals = pd.read_parquet(feat / "wide_values.parquet")
    parts = []
    for st in STATIONS:
        df = pd.DataFrame({"station": st, "country": "VM", "ts": vals["ts"]})
        for c in CHANNELS:
            df[c] = vals[f"{st}__{c}"].to_numpy()
        parts.append(df)
    (feat / "grid").mkdir()
    pd.concat(parts, ignore_index=True).to_parquet(feat / "grid" / "grid.parquet", index=False, coerce_timestamps="us")
    return feat


def expected_wide(feat, model_dir):
    """Dự báo tham chiếu theo bố cục npz Phase 4: (N, H, S*K), N theo window_starts của split train (tiny export ở năm 2010)."""
    arr = load_vn_arrays(feat)
    ts_model = load_torchscript_cpu(model_dir / "model.ts")
    starts = window_starts(len(arr.ts), L_JOB, H_JOB, split_index_range(arr.ts, "train"))
    pred = np.zeros((len(starts), H_JOB, len(STATIONS) * K), dtype=np.float32)
    for i, s in enumerate(starts):
        for st in range(len(STATIONS)):
            x = arr.values[s:s + L_JOB, st * K:(st + 1) * K]
            with torch.no_grad():
                pred[i, :, st * K:(st + 1) * K] = ts_model(torch.from_numpy(x[None])).numpy()[0]
    return starts, pred


@pytest.fixture
def results_in_tmp(monkeypatch, tmp_path):
    """Đưa file kết quả của job vào tmp_path/results thay vì thư mục results/ của repo."""
    def _write(experiment, config, metrics, **kw):
        return write_result(experiment, config, metrics, out_dir=tmp_path / "results", **kw)
    monkeypatch.setattr(J, "write_result", _write)
    return tmp_path / "results"


def run_job(spark, tmp_path, extra=(), model_name="m_job", data_meta_commit="tiny"):
    feat = make_features(tmp_path)
    d = make_model_dir(tmp_path / model_name, L_JOB, H_JOB, data_meta_commit=data_meta_commit)
    out = tmp_path / "pred_out"
    argv = ["--features", str(feat), "--model", str(d), "--out", str(out), "--split", "train", *extra]
    return feat, d, out, argv


def test_job_writes_predictions_and_result(spark, tmp_path, results_in_tmp):
    feat, d, out, argv = run_job(spark, tmp_path, ["--batch-size", "3"], "m_job_basic")
    metrics = J.main(argv)
    starts, wide = expected_wide(feat, d)
    got = spark.read.parquet(str(out)).collect()
    assert len(got) == metrics["n_windows"] == len(starts) * len(STATIONS)
    arr = load_vn_arrays(feat)
    for r in got:
        i = int(np.searchsorted(starts, arr.ts.get_loc(pd.Timestamp(r.t_start))))
        st = STATIONS.index(r.station)
        np.testing.assert_allclose(np.array(r.y, dtype=np.float32).reshape(H_JOB, K), wide[i, :, st * K:(st + 1) * K],
                                   atol=1e-5)
        assert (r.horizon, r.model, r.run_id) == (H_JOB, "dlinear", "m_job_basic")
    files = list(results_in_tmp.glob("predict/*.json"))
    assert len(files) == 1
    rec = json.loads(files[0].read_text(encoding="utf-8"))
    assert rec["experiment"] == "predict"
    assert rec["metrics"]["n_windows"] == len(got) and rec["metrics"]["seconds"] > 0
    assert rec["metrics"]["windows_per_s"] == pytest.approx(rec["metrics"]["n_windows"] / rec["metrics"]["seconds"])
    assert rec["config"]["batch_size"] == 3 and rec["config"]["split"] == "train"
    assert rec["config"]["stations"] == 2 and rec["config"]["spark_master"].startswith("local")


def test_job_stations_and_last_n(spark, tmp_path, results_in_tmp):
    feat, d, out, argv = run_job(spark, tmp_path, ["--stations", "1", "--last-n", "2"], "m_job_lastn")
    metrics = J.main(argv)
    rows = spark.read.parquet(str(out)).collect()
    starts, _ = expected_wide(feat, d)
    assert metrics["n_windows"] == len(rows) == 2 and metrics["n_stations"] == 1
    assert {r.station for r in rows} == {STATIONS[0]}
    ts = pd.date_range("2010-01-01", periods=10, freq="3h")
    assert {pd.Timestamp(r.t_start) for r in rows} == {ts[s] for s in starts[-2:]}


def test_job_compare_npz_maps_windows_and_passes(spark, tmp_path, results_in_tmp):
    feat, d, out, argv = run_job(spark, tmp_path, [], "m_job_cmp")
    _, wide = expected_wide(feat, d)
    npz = tmp_path / "preds.npz"
    np.savez(npz, pred=wide, target=wide, mask=np.ones_like(wide))
    metrics = J.main([*argv, "--compare-npz", str(npz)])
    c = metrics["compare"]
    assert c["passed"] is True and c["n_compared"] == 6 and c["max_abs_diff"] < 1e-5 and c["tolerance"] == 1e-4


def test_job_pins_session_timezone_to_utc(spark, tmp_path, results_in_tmp):
    """Phiên đang ở múi giờ khác: job phải đặt UTC (như build_dataset/clean_job), compare vẫn khớp và config ghi lại."""
    feat, d, out, argv = run_job(spark, tmp_path, [], "m_job_tz")
    _, wide = expected_wide(feat, d)
    npz = tmp_path / "preds_tz.npz"
    np.savez(npz, pred=wide, target=wide, mask=np.ones_like(wide))
    spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
    try:
        c = J.main([*argv, "--compare-npz", str(npz)])["compare"]
        assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
    assert c["passed"] is True and c["n_compared"] == 6
    rec = json.loads(next(results_in_tmp.glob("predict/*.json")).read_text(encoding="utf-8"))
    assert rec["config"]["session_timezone"] == "UTC"


def test_job_compare_npz_detects_wrong_values(spark, tmp_path, results_in_tmp):
    feat, d, out, argv = run_job(spark, tmp_path, [], "m_job_cmpbad")
    _, wide = expected_wide(feat, d)
    npz = tmp_path / "preds_bad.npz"
    np.savez(npz, pred=wide + 1e-2, target=wide, mask=np.ones_like(wide))
    c = J.main([*argv, "--compare-npz", str(npz)])["compare"]
    assert c["passed"] is False and c["max_abs_diff"] == pytest.approx(1e-2, abs=1e-5)


def test_job_compare_npz_wrong_layout_and_commit_fail_clearly(spark, tmp_path, results_in_tmp):
    feat, d, out, argv = run_job(spark, tmp_path, [], "m_job_cmplay")
    _, wide = expected_wide(feat, d)
    npz = tmp_path / "preds_layout.npz"
    np.savez(npz, pred=wide[:, :, :K], target=wide[:, :, :K], mask=wide[:, :, :K])         # thiếu một trạm
    with pytest.raises(ValueError, match="npz"):
        J.main([*argv, "--compare-npz", str(npz)])
    feat2, d2, out2, argv2 = run_job(spark, tmp_path / "x", [], "m_job_cmpcommit", data_meta_commit="khac")
    np.savez(tmp_path / "ok.npz", pred=wide, target=wide, mask=wide)
    with pytest.raises(ValueError, match="commit"):
        J.main([*argv2, "--compare-npz", str(tmp_path / "ok.npz")])
    assert not out2.exists()                                                                # fail sớm, chưa suy luận gì
    with pytest.raises(ValueError, match="last-n"):
        J.main([*argv, "--last-n", "1", "--compare-npz", str(tmp_path / "ok.npz")])


def test_compare_sample_maps_station_and_window_index():
    ts = pd.date_range("2010-01-01", periods=10, freq="3h")
    starts = window_starts(10, L_JOB, H_JOB, split_index_range(ts, "train"))
    rng = np.random.default_rng(0)
    pred = rng.normal(size=(len(starts), H_JOB, 2 * K)).astype(np.float32)
    cfg = {"stations": ["VMS1", "VMS2"], "n_channels": K, "horizon": H_JOB, "lookback": L_JOB}
    rows = [("VMS2", int(ts[starts[3]].value // 10**9), pred[3, :, K:2 * K].reshape(-1).tolist()),
            ("VMS1", int(ts[starts[0]].value // 10**9), pred[0, :, :K].reshape(-1).tolist())]
    res = J.compare_sample(rows, pred, cfg, ts, "train")
    assert res["n_compared"] == 2 and res["max_abs_diff"] == 0.0 and res["passed"] is True
    swapped = [("VMS1", rows[0][1], rows[0][2])]                                            # sai trạm -> phải lệch
    assert J.compare_sample(swapped, pred, cfg, ts, "train")["passed"] is False
    with pytest.raises(ValueError, match="rỗng"):
        J.compare_sample([], pred, cfg, ts, "train")


def test_parse_args_defaults():
    a = J.parse_args(["--features", "f", "--model", "m", "--out", "o"])
    assert (a.split, a.stations, a.batch_size, a.last_n, a.compare_npz) == ("test", None, 256, None, None)
