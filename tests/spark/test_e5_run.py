"""Code nhóm viết (không thuộc thuml).

Test phần cần Spark của runner E5 (G6, FR-SRV-2, FR-EXP-3/4) trên phiên local[2]:
- bộ đếm thời gian forward / số lô của `predict_windows(..., timing_accumulators=...)` (R23): một partition 100 cửa sổ,
  maxRecordsPerBatch = 40, batch_size = 16 cho 3 + 3 + 2 = 8 lần forward;
- `e5_run` engine spark trên thư mục cửa sổ nhỏ (kiểm tập worker được tiêm giả, vì phiên local không có executor ngoài driver):
  bản ghi hợp lệ (1 lần đầu + 3 lần đo, số tác vụ = số file, số lô khớp định nghĩa), hai mức cùng một phiên (chỉ mức đầu lạnh),
  trần --max-first-run-s, lệch worker trước (không đo, không ghi) / sau khi đo (đánh dấu), kiểm worker mặc định từ chối phiên local.

Mỗi test dùng tên thư mục model DUY NHẤT (phiên Spark dùng chung, addFile cùng tên từ hai đường dẫn xung đột).
Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_e5_run.py -q
"""
import math

import pyarrow.parquet as pq
import pytest

pytest.importorskip("pyspark")

from bdwf.experiments import e3_scaling as e3  # noqa: E402
from bdwf.experiments import e5_predict as E  # noqa: E402
from bdwf.experiments.e5_single import export_windows  # noqa: E402
from bdwf.spark import predict as P  # noqa: E402
from tests.helpers.tiny_model import make_model_dir, windows_df, windows_pdf  # noqa: E402

L, H, BS = 8, 4, 16
SUFFIX = ".tail61f4d5.ts.net"


def small_arrow_batches(spark, n):
    class _Ctx:
        def __enter__(self):
            self.old = spark.conf.get("spark.sql.execution.arrow.maxRecordsPerBatch")
            spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", str(n))

        def __exit__(self, *exc):
            spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", self.old)
    return _Ctx()


def node_config(*nodes):
    return {"spark_master": "spark://m:7077", "spark_conf": {}, "default_parallelism": 4,
            "driver": {"host": e3.NODE_HOSTS["node-1"] + SUFFIX, "port": 7079},
            "executors": [{"host": e3.NODE_HOSTS[n] + SUFFIX, "port": 7080 + i, "total_on_heap_storage_memory": 1}
                          for i, n in enumerate(nodes)]}


def part_rows(wdir):
    return [pq.ParquetFile(p).metadata.num_rows for p in sorted(wdir.glob("part-*.parquet"))]


@pytest.fixture(autouse=True)
def restore_packing(spark):
    """e5_run đặt packing one-file trên phiên dùng chung: trả lại sau mỗi test (như test 4a)."""
    old = spark.conf.get("spark.sql.files.openCostInBytes")
    yield
    spark.conf.set("spark.sql.files.openCostInBytes", old)


@pytest.fixture
def setup(spark, tmp_path, monkeypatch):
    """Thư mục model + cửa sổ nhỏ (3 file part) + Spark giả có executor đúng ở node-1."""
    def make(name, n=100, files=3):
        make_model_dir(tmp_path / name, L, H)
        wdir = tmp_path / f"w_{name}"
        export_windows(windows_df(spark, windows_pdf(n, L, seed=2)).repartition(files), wdir)
        return dict(model_dir=tmp_path / name, windows=wdir, pred=tmp_path / f"p_{name}")
    monkeypatch.setattr(E, "spark_node_config", lambda s: node_config("node-1"))
    return make


def run(spark, setup_paths, name, level=3, **kw):
    args = dict(k=50, nodes_label="n1", batch_size=BS, spark=spark, windows_path=str(setup_paths["windows"]),
                pred_path=str(setup_paths["pred"]), model_dir_hdfs=str(setup_paths["model_dir"]),
                network_label="same-wifi", workers=["node-1"], verify_workers=lambda s, w: node_config("node-1"))
    args.update(kw)
    return E.e5_run(level, "spark", 1, name, **args)


# ---------------------------------------------------------------- bộ đếm (R23)

def test_timing_accumulators_count_forward_calls_and_seconds(spark, tmp_path):
    d = make_model_dir(tmp_path / "m_e5_acc", L, H)
    df = windows_df(spark, windows_pdf(100, L, seed=1)).coalesce(1)
    sc = spark.sparkContext
    sec, nb = sc.accumulator(0.0), sc.accumulator(0)
    with small_arrow_batches(spark, 40):
        rows = P.predict_windows(df, str(d), BS, timing_accumulators=(sec, nb)).collect()
    assert len(rows) == 100
    assert nb.value == 3 + 3 + 2 and sec.value > 0                              # batch Arrow 40, 40, 20 -> ceil(/16)


def test_predict_windows_without_accumulators_unchanged(spark, tmp_path):
    d = make_model_dir(tmp_path / "m_e5_noacc", L, H)
    df = windows_df(spark, windows_pdf(30, L, seed=1))
    assert len(P.predict_windows(df, str(d), BS).collect()) == 30


# ---------------------------------------------------------------- e5_run spark

def test_e5_run_spark_valid_record_one_first_plus_three_measured(spark, setup):
    p = setup("m_e5_run_a")
    out = run(spark, p, "m_e5_run_a")
    c, m = out["config"], out["metrics"]
    assert (c["engine"], c["model"], c["n_nodes"], c["workers"], c["nodes_label"], c["level"], c["n_stations"]) == \
           ("spark", "m_e5_run_a", 1, ["node-1"], "n1", 3, 3)
    assert c["n_windows"] == 100 and c["n_files"] == 3 and c["n_tasks"] == 3        # packing one-file: mỗi file một tác vụ
    assert c["packing"] == "one-file" and c["cold_start"] is True and c["batch_size"] == BS
    assert c["spark_task_cpus"] == "1" and c["default_parallelism"] >= 1 and c["threads"] is None
    assert c["workers_match_after_run"] is True and c["after_run_problem"] is None
    assert c["network_label"] == "same-wifi" and c["cluster"] == "1-node" and c["executor_hosts"] == [e3.NODE_HOSTS["node-1"] + SUFFIX]
    assert c["model_dir"].endswith("m_e5_run_a") and c["windows_path"] == str(p["windows"])
    assert c["spark_app_id"] and "job_seconds" in c["measurement"]
    assert m["status"] == "ok" and len(m["runs"]) == 3
    expected_batches = sum(math.ceil(n / BS) for n in part_rows(p["windows"]))      # một Arrow batch mỗi file nhỏ
    for r in [m["first_run"], *m["runs"]]:
        x = r["metrics"]
        assert x["n_windows"] == 100 and x["n_batches"] == expected_batches
        assert x["windows_per_s"] == pytest.approx(100 / x["job_seconds"])
        assert x["latency_ms_per_batch"] == pytest.approx(1000 * x["forward_seconds"] / x["n_batches"]) and x["forward_seconds"] > 0
    for key in ("windows_per_s", "job_seconds", "latency_ms_per_batch"):
        assert m["summary"][key]["n_measured"] == 3
    assert spark.read.parquet(str(p["pred"])).count() == 100


def test_e5_run_spark_two_levels_same_session_cold_flag_is_caller_choice(spark, setup):
    p1, p2 = setup("m_e5_run_b"), setup("m_e5_run_b", n=60, files=2)
    a = run(spark, p1, "m_e5_run_b", cold_start=True)
    b = run(spark, p2, "m_e5_run_b", level="all", cold_start=False)               # addFile cùng đường dẫn model lần 2: vô hại
    assert (a["config"]["cold_start"], b["config"]["cold_start"]) == (True, False)
    assert b["config"]["level"] == "all" and b["config"]["n_windows"] == 60 and b["config"]["n_tasks"] == 2
    assert len(b["metrics"]["runs"]) == 3


def test_e5_run_spark_cap_skips_measured_runs(spark, setup):
    out = run(spark, setup("m_e5_run_c"), "m_e5_run_c", max_first_run_s=1e-9)
    m = out["metrics"]
    assert m["status"] == "skipped_after_cap" and m["runs"] == [] and m["summary"] == {}
    assert m["first_run"]["metrics"]["n_windows"] == 100


def test_e5_run_spark_mismatch_before_raises_and_writes_no_predictions(spark, setup):
    p = setup("m_e5_run_d")

    def bad(s, w):
        raise e3.WorkerMismatch("executor thật chạy trên ['node-2']")

    with pytest.raises(e3.WorkerMismatch):
        run(spark, p, "m_e5_run_d", verify_workers=bad)
    assert not p["pred"].exists()


def test_e5_run_spark_mismatch_after_run_is_flagged(spark, setup, monkeypatch):
    p = setup("m_e5_run_e")
    monkeypatch.setattr(E, "spark_node_config", lambda s: node_config("node-1", "node-2"))     # node-2 vào sau khi đo
    c = run(spark, p, "m_e5_run_e")["config"]
    assert c["workers_match_after_run"] is False and "node-2" in c["after_run_problem"]


def test_e5_run_spark_default_worker_check_rejects_local_session(spark, setup, monkeypatch):
    p = setup("m_e5_run_f")
    monkeypatch.undo()                                                          # spark_node_config thật: phiên local không có executor
    with pytest.raises(e3.WorkerMismatch, match="không có executor"):
        run(spark, p, "m_e5_run_f", verify_workers=None, wait_s=0, stable_s=0)
    assert not p["pred"].exists()
