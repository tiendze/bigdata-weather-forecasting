"""Code nhóm viết (không thuộc thuml).

Test baseline một tiến trình của E5 (`bdwf.experiments.e5_single`, FR-SRV-1, G6) trên DLinear nhỏ export THẬT:
- kết quả trùng `predict_windows` (Spark) trên cùng thư mục Parquet cửa sổ do `export_windows` ghi (atol 1e-5);
- đọc theo lô: số lần forward = ceil(n / batch_size), mỗi lần đúng batch_size trừ lần cuối, dù input chia nhiều file
  và nhiều row group lệch cỡ batch; forward chạy xen kẽ với đọc (không nạp hết rồi mới chạy);
- module (và lõi suy luận của predict.py) import được khi KHÔNG có pyspark (R14).

Test cần Spark tự skip khi không có pyspark (host .venv). Chạy trong container:
docker exec -w /workspace bdwf-tools python -m pytest tests/experiments/test_e5_single.py -q
"""
import math
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import torch

from bdwf.experiments import e5_single as E
from tests.helpers.tiny_model import K, make_model_dir, windows_df, windows_pdf

SRC = Path(__file__).resolve().parents[2] / "src"
L, H = 8, 4


@pytest.fixture(scope="module")
def spark():
    """Phiên local[2] giống tests/spark/conftest.py (không stop: phiên có thể dùng chung với test khác trong tiến trình)."""
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    return (SparkSession.builder.master("local[2]").appName("bdwf-tests-e5")
            .config("spark.ui.enabled", "false")
            .config("spark.eventLog.enabled", "false")
            .config("spark.hadoop.fs.defaultFS", "file:///")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def write_windows_files(directory, pdf, sizes, row_group_size):
    """Chia `pdf` thành len(sizes) file part-*.parquet (pyarrow, row group nhỏ) + _SUCCESS giống đầu ra Spark."""
    directory.mkdir(parents=True)
    assert sum(sizes) == len(pdf)
    start = 0
    for i, n in enumerate(sizes):
        part = pdf.iloc[start:start + n]
        start += n
        table = pa.table({"station": pa.array(part["station"].tolist(), pa.string()),
                          "t_start": pa.array(part["t_start"].to_numpy().astype("datetime64[us]"), pa.timestamp("us")),
                          "x": pa.array([x.tolist() for x in part["x"]], pa.list_(pa.float32()))})
        pq.write_table(table, directory / f"part-{i:05d}.snappy.parquet", row_group_size=row_group_size)
    (directory / "_SUCCESS").write_bytes(b"")
    (directory / ".part-00000.snappy.parquet.crc").write_bytes(b"crc")                       # rác Spark: phải bị bỏ qua


def direct_forward(model_dir, x2d):
    from bdwf.ml.export import load_torchscript_cpu

    ts = load_torchscript_cpu(model_dir / "model.ts")
    with torch.no_grad():
        return ts(torch.from_numpy(x2d).reshape(-1, L, K)).reshape(len(x2d), -1).numpy()


# ---------------------------------------------------------------- trùng với Spark (E5 công bằng)

def test_single_process_matches_spark_predict_windows(spark, tmp_path):
    from bdwf.spark.predict import predict_windows

    n = 200
    d = make_model_dir(tmp_path / "m_e5_eq", L, H)
    pdf = windows_pdf(n, L, seed=11)
    wdir = tmp_path / "windows"
    E.export_windows(windows_df(spark, pdf).repartition(3), wdir)                           # Spark ghi MỘT lần
    assert len(list(wdir.glob("part-*.parquet"))) >= 2

    out = tmp_path / "single" / "pred.parquet"
    res = E.single_process_predict(wdir, d, 16, out_path=out)
    assert pq.read_schema(out).field("t_start").type == pa.timestamp("us", tz="UTC")       # Spark 3.x từ chối ns
    single = pq.read_table(out).to_pandas()
    assert list(single.columns) == ["station", "t_start", "horizon", "y", "model", "run_id"]
    assert res["n_windows"] == len(single) == n

    back = spark.read.parquet(str(out))                                                     # Spark đọc lại được file đã ghi
    assert dict(back.dtypes)["t_start"] == "timestamp" and back.count() == n

    spark_rows = predict_windows(spark.read.parquet(str(wdir)), str(d), batch_size=16).collect()
    assert len(spark_rows) == n
    by_key = {(r.station, pd.Timestamp(r.t_start)): r for r in spark_rows}
    assert len(by_key) == n
    single_ts = pd.to_datetime(single["t_start"], utc=True).dt.tz_localize(None)
    for st, t, y, hz, model, run_id in zip(single["station"], single_ts, single["y"], single["horizon"],
                                           single["model"], single["run_id"]):
        r = by_key[(st, pd.Timestamp(t))]
        assert (hz, model, run_id) == (r.horizon, r.model, r.run_id) == (H, "dlinear", "m_e5_eq")
        assert len(y) == len(r.y) == H * K
        np.testing.assert_allclose(np.asarray(y, dtype=np.float32), np.asarray(r.y, dtype=np.float32), atol=1e-5)


def test_single_process_matches_model_ts_directly(tmp_path):
    """Không cần Spark: đối chiếu thẳng model.ts trên cửa sổ gốc (cũng kiểm thứ tự dòng)."""
    n = 45
    d = make_model_dir(tmp_path / "m_e5_direct", L, H)
    pdf = windows_pdf(n, L, seed=12)
    write_windows_files(tmp_path / "w", pdf, [30, 15], row_group_size=10)
    out = tmp_path / "pred.parquet"
    E.single_process_predict(tmp_path / "w", d, 16, out_path=out)
    got = pq.read_table(out).to_pandas()
    assert got["station"].tolist() == pdf["station"].tolist()                              # giữ thứ tự file/row group
    np.testing.assert_allclose(np.stack(got["y"].to_numpy()), direct_forward(d, np.stack(pdf["x"].to_numpy())), atol=1e-5)


# ---------------------------------------------------------------- đọc theo lô

def test_batches_are_exact_and_interleaved_with_reading(tmp_path, monkeypatch):
    n, bs = 53, 16
    d = make_model_dir(tmp_path / "m_e5_batches", L, H)
    write_windows_files(tmp_path / "w", windows_pdf(n, L, seed=13), [23, 4, 26], row_group_size=7)   # 3 file, row group 7

    events = []
    orig_forward = E.forward_array
    monkeypatch.setattr(E, "forward_array", lambda model, x, lb, c, b: (events.append(("fwd", len(x))),
                                                                       orig_forward(model, x, lb, c, b))[1])
    orig_iter = pq.ParquetFile.iter_batches

    def spy_iter(self, *a, **kw):
        for rb in orig_iter(self, *a, **kw):
            events.append(("read", rb.num_rows))
            yield rb

    monkeypatch.setattr(pq.ParquetFile, "iter_batches", spy_iter)

    res = E.single_process_predict(tmp_path / "w", d, bs)
    fwd = [k for e, k in events if e == "fwd"]
    assert fwd == [16, 16, 16, 5] and res["n_batches"] == math.ceil(n / bs) == 4          # đầy lô, chỉ lô cuối lẻ
    assert res["n_windows"] == n and res["batch_size"] == bs
    reads = [i for i, (e, _) in enumerate(events) if e == "read"]
    first_fwd = next(i for i, (e, _) in enumerate(events) if e == "fwd")
    assert first_fwd < reads[-1]                                                           # forward trước khi đọc xong hết
    assert max(k for e, k in events if e == "read") <= bs                                  # mỗi lần đọc <= một lô


def test_exact_multiple_of_batch_size_has_no_partial_batch(tmp_path):
    d = make_model_dir(tmp_path / "m_e5_mult", L, H)
    write_windows_files(tmp_path / "w", windows_pdf(32, L, seed=14), [10, 22], row_group_size=5)
    assert E.single_process_predict(tmp_path / "w", d, 16)["n_batches"] == 2


def test_single_file_input_and_result_metrics(tmp_path):
    n = 40
    d = make_model_dir(tmp_path / "m_e5_metrics", L, H)
    write_windows_files(tmp_path / "w", windows_pdf(n, L, seed=15), [n], row_group_size=40)
    f = tmp_path / "w" / "part-00000.snappy.parquet"
    old = torch.get_num_threads()
    try:
        res = E.single_process_predict(f, d, 16, num_threads=1)
    finally:
        torch.set_num_threads(old)
    assert res["torch_num_threads"] == 1 and res["n_windows"] == n and res["n_batches"] == 3
    assert res["seconds"] >= res["load_seconds"] >= 0
    assert res["windows_per_s"] == pytest.approx(n / res["seconds"])
    assert res["latency_ms_per_batch"] > 0 and res["peak_rss_gb"] > 0


def test_missing_input_and_empty_directory_fail_clearly(tmp_path):
    d = make_model_dir(tmp_path / "m_e5_err", L, H)
    with pytest.raises(FileNotFoundError):
        E.single_process_predict(tmp_path / "khong_co", d, 16)
    (tmp_path / "empty").mkdir()
    (tmp_path / "empty" / "_SUCCESS").write_bytes(b"")
    with pytest.raises(ValueError, match="parquet"):
        E.single_process_predict(tmp_path / "empty", d, 16)


# ---------------------------------------------------------------- import không cần pyspark (R14)

def test_modules_import_without_pyspark():
    """Chặn pyspark bằng meta_path (đúng cả khi môi trường có pyspark): lõi suy luận + e5_single vẫn import được."""
    code = (
        "import sys\n"
        "sys.path.insert(0, sys.argv[1])\n"
        "class Block:\n"
        "    def find_spec(self, name, path=None, target=None):\n"
        "        if name.split('.')[0] == 'pyspark':\n"
        "            raise ImportError('pyspark bị chặn')\n"
        "sys.meta_path.insert(0, Block())\n"
        "import bdwf.experiments.e5_single as e\n"
        "from bdwf.spark.predict import load_model, stack_windows, forward_array, predict_windows\n"
        "assert callable(e.single_process_predict) and callable(e.export_windows)\n"
        "assert not any(m.split('.')[0] == 'pyspark' for m in sys.modules), 'pyspark đã bị import'\n"
        "print('ok')\n")
    res = subprocess.run([sys.executable, "-I", "-c", code, str(SRC)], capture_output=True, text=True, timeout=120)
    assert res.returncode == 0 and res.stdout.strip() == "ok", res.stderr[-2000:]
