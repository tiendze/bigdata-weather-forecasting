"""Test đọc thử dữ liệu thô GHCNh bằng Spark (FR-INF-1, chuẩn bị FR-PRO-1).

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark -q
(máy host không có Java/pyspark nên module này tự bỏ qua).
"""
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from bdwf.spark.jobs import read_check as read_check_mod  # noqa: E402
from bdwf.spark.jobs.read_check import read_check  # noqa: E402
from bdwf.spark.schema import read_raw  # noqa: E402
from bdwf.spark import session as session_mod  # noqa: E402

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "ghcnh"


def _stage(tmp_path, fmt, names=("GHCNh_SAMPLE_2023",)):
    """Chép fixture vào tmp_path/<fmt>/year=2023/ như bố cục HDFS /raw/ghcnh."""
    d = tmp_path / fmt / "year=2023"
    d.mkdir(parents=True)
    for n in names:
        shutil.copy(FIX / f"GHCNh_SAMPLE_2023.{fmt}", d / f"{n}.{fmt}")
    return d


def test_read_raw_psv_keeps_all_columns_as_string(spark):
    df = read_raw(spark, str(FIX / "GHCNh_SAMPLE_2023.psv"), "psv")
    header = (FIX / "GHCNh_SAMPLE_2023.psv").read_text(encoding="utf-8").splitlines()[0].split("|")
    assert len(df.columns) == len(header) + 1          # + source_file
    assert all(t == "string" for _, t in df.dtypes)
    assert df.count() == 100


def test_read_raw_parquet(spark):
    df = read_raw(spark, str(FIX / "GHCNh_SAMPLE_2023.parquet"), "parquet")
    assert df.count() == 100
    assert "source_file" in df.columns


def test_read_raw_adds_source_file(spark):
    row = read_raw(spark, str(FIX / "GHCNh_SAMPLE_2023.psv"), "psv").select("source_file").first()
    assert row["source_file"].endswith("GHCNh_SAMPLE_2023.psv")


def test_read_raw_directory_skips_header_of_every_file(spark, tmp_path):
    d = _stage(tmp_path, "psv", names=("a", "b"))
    df = read_raw(spark, str(d), "psv")
    assert df.count() == 200                           # header của file thứ hai không thành dòng dữ liệu
    assert df.select("source_file").distinct().count() == 2


def test_read_raw_rejects_unknown_format(spark):
    with pytest.raises(ValueError):
        read_raw(spark, str(FIX), "csv")


def test_read_check_counts(spark, tmp_path):
    _stage(tmp_path, "psv")
    r = read_check(spark, str(tmp_path), 2023, "psv")
    assert r["n_rows"] == 100 and r["n_stations"] == 1
    assert r["rows_per_station"] == {"VMM00048802": 100}
    header_len = len((FIX / "GHCNh_SAMPLE_2023.psv").read_text(encoding="utf-8").splitlines()[0].split("|"))
    assert r["n_cols"] == header_len + 1               # + source_file
    assert r["seconds"] > 0


def test_read_check_parquet(spark, tmp_path):
    _stage(tmp_path, "parquet")
    r = read_check(spark, str(tmp_path), 2023, "parquet")
    assert r["n_rows"] == 100 and r["n_stations"] == 1


def test_read_check_main_records_result(spark, tmp_path, monkeypatch):
    _stage(tmp_path, "psv")
    calls = []
    monkeypatch.setattr(read_check_mod, "write_result", lambda *a, **k: calls.append((a, k)) or tmp_path)
    monkeypatch.delenv("SPARK_MASTER_URL", raising=False)
    read_check_mod.main(["--raw-root", str(tmp_path), "--year", "2023", "--format", "psv"])
    (experiment, config, metrics), _ = calls[0]
    assert experiment == "p2_read_check"
    assert config["cluster"] == "single-node"
    assert config["format"] == "psv" and config["year"] == 2023 and config["raw_root"] == str(tmp_path)
    assert config["spark_master"] == spark.sparkContext.master
    assert metrics["n_rows"] == 100


class _FakeBuilder:
    def __init__(self):
        self.calls = []

    def appName(self, name):
        self.calls.append(("appName", name))
        return self

    def master(self, url):
        self.calls.append(("master", url))
        return self

    def getOrCreate(self):
        return self


def test_get_spark_calls_master_only_when_env_set(monkeypatch):
    fake = _FakeBuilder()
    monkeypatch.setattr(session_mod, "SparkSession", type("FakeSparkSession", (), {"builder": fake}))
    monkeypatch.delenv("SPARK_MASTER_URL", raising=False)
    session_mod.get_spark("x")
    assert fake.calls == [("appName", "x")]            # không .master(): spark-submit --master vẫn có hiệu lực

    fake.calls.clear()
    monkeypatch.setenv("SPARK_MASTER_URL", "spark://node-1:7077")
    session_mod.get_spark("x")
    assert fake.calls == [("appName", "x"), ("master", "spark://node-1:7077")]


@pytest.mark.parametrize("env_master, expected", [(None, "local[*]"), ("local[1]", "local[1]")])
def test_get_spark_master_in_fresh_process(env_master, expected, tmp_path):
    """Session thật trong tiến trình riêng (getOrCreate trong pytest sẽ trả lại session fixture).

    SPARK_CONF_DIR trỏ tới thư mục rỗng để spark-defaults.conf của container (spark.master cụm,
    event log lên HDFS) không xen vào; khi đó mặc định của Spark là local[*].
    """
    env = {k: v for k, v in os.environ.items() if k != "SPARK_MASTER_URL"}
    env["SPARK_CONF_DIR"] = str(tmp_path)
    if env_master:
        env["SPARK_MASTER_URL"] = env_master
    code = ("from bdwf.spark.session import get_spark\n"
            "s = get_spark('t')\n"
            "print('MASTER=' + s.sparkContext.master)\n"
            "s.stop()")
    out = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, timeout=120)
    assert f"MASTER={expected}" in out.stdout, out.stderr[-2000:]
