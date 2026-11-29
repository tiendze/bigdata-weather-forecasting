"""Test E1 (PSV vs Parquet) trên fixture 100 dòng, cùng dữ liệu ở hai định dạng.

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark -q
(máy host không có Java/pyspark nên module này tự bỏ qua).
"""
import os
import re
import shutil
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from bdwf.experiments.e1_formats import (e1_run, filter_query, full_read_query, hadoop_bytes,  # noqa: E402
                                         spark_node_config)
from bdwf.spark.schema import read_raw  # noqa: E402

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "ghcnh"
KEYS = {"bytes_psv", "bytes_parquet", "full_read_s_psv", "full_read_s_parquet", "filter_query_s_psv",
        "filter_query_s_parquet", "n_rows_psv", "n_rows_parquet", "filter_n_rows_psv", "filter_n_rows_parquet",
        "filter_n_temp_psv", "filter_n_temp_parquet", "filter_temp_sum_psv", "filter_temp_sum_parquet",
        "filter_n_date_psv", "filter_n_date_parquet"}


@pytest.fixture
def pair():
    return str(FIX / "GHCNh_SAMPLE_2023.psv"), str(FIX / "GHCNh_SAMPLE_2023.parquet")


def test_e1_formats_agree_on_rows_and_filter_result(spark, pair):
    psv, pq = pair
    m = e1_run(spark, psv, pq, station_prefix="VM")
    assert KEYS <= set(m)
    assert m["n_rows_psv"] == m["n_rows_parquet"] == 100
    assert m["filter_n_rows_psv"] == m["filter_n_rows_parquet"] == 100         # trạm fixture là VMM00048802
    assert m["filter_n_temp_psv"] == m["filter_n_temp_parquet"] > 0
    assert m["filter_temp_sum_psv"] == pytest.approx(m["filter_temp_sum_parquet"])
    for k in ("full_read_s_psv", "full_read_s_parquet", "filter_query_s_psv", "filter_query_s_parquet"):
        assert m[k] > 0


def test_e1_accepts_file_lists(spark, pair):
    psv, pq = pair
    m = e1_run(spark, [psv], [pq])
    assert m["n_rows_psv"] == m["n_rows_parquet"] == 100


def test_e1_prefix_matching_nothing_gives_zero_rows(spark, pair):
    psv, pq = pair
    m = e1_run(spark, psv, pq, station_prefix="ZZ")
    assert m["filter_n_rows_psv"] == m["filter_n_rows_parquet"] == 0
    assert m["filter_n_temp_psv"] == m["filter_n_temp_parquet"] == 0
    assert m["filter_temp_sum_psv"] == m["filter_temp_sum_parquet"] == 0
    assert m["n_rows_psv"] == m["n_rows_parquet"] == 100                       # đọc toàn bộ không bị lọc


def test_e1_bytes_equal_file_sizes(spark, pair):
    psv, pq = pair
    m = e1_run(spark, psv, pq)
    assert m["bytes_psv"] == os.path.getsize(psv)
    assert m["bytes_parquet"] == os.path.getsize(pq)


def test_hadoop_bytes_sums_over_file_list(spark, pair, tmp_path):
    psv, pq = pair
    copy = tmp_path / "copy.psv"
    shutil.copy(psv, copy)
    assert hadoop_bytes(spark, [psv, str(copy)]) == 2 * os.path.getsize(psv)
    assert hadoop_bytes(spark, f"file://{psv}") == os.path.getsize(psv)         # có scheme vẫn đúng


def _read_schema_cols(spark, query_df) -> set[str]:
    """Tên cột trong `ReadSchema` của kế hoạch vật lý (đã qua ColumnPruning). Nới giới hạn cắt chuỗi metadata."""
    key = "spark.sql.maxMetadataStringLength"
    old = spark.conf.get(key)
    spark.conf.set(key, "100000")
    try:
        plan = query_df._jdf.queryExecution().sparkPlan().toString()
    finally:
        spark.conf.set(key, old)
    m = re.search(r"ReadSchema: struct<(.*?)>(?:,|\s|$)", plan)
    assert m, plan
    return set(re.findall(r"(?:^|,)(\w+):", m.group(1)))


@pytest.mark.parametrize("fmt", ["psv", "parquet"])
def test_filter_plan_really_reads_station_date_temperature(spark, pair, fmt):
    df = read_raw(spark, pair[0] if fmt == "psv" else pair[1], fmt)
    assert _read_schema_cols(spark, filter_query(df, "VM")) == {"STATION", "DATE", "temperature"}


@pytest.mark.parametrize("fmt", ["psv", "parquet"])
def test_full_read_plan_reads_every_data_column(spark, pair, fmt):
    df = read_raw(spark, pair[0] if fmt == "psv" else pair[1], fmt)
    assert _read_schema_cols(spark, full_read_query(df)) == set(df.columns) - {"source_file"}


def test_spark_node_config_on_local_session(spark):
    c = spark_node_config(spark)
    assert c["default_parallelism"] == spark.sparkContext.defaultParallelism
    assert c["spark_master"].startswith("local")
    assert c["executors"] == []                           # chỉ có driver, đã loại
    assert "spark.sql.parquet.enableVectorizedReader" in c["spark_conf"]
    assert "spark.sql.files.maxPartitionBytes" in c["spark_conf"]
    assert c["driver"]["host"]


def test_spark_node_config_records_effective_executor_conf_with_defaults(spark):
    """Giá trị hiệu lực (kể cả mặc định) của bộ nhớ/core executor, driver, cores.max, locality.wait; ghi rõ cái nào là mặc định."""
    c = spark_node_config(spark)["spark_effective_conf"]
    assert set(c) == {"spark.executor.memory", "spark.executor.cores", "spark.driver.memory",
                      "spark.cores.max", "spark.locality.wait"}
    assert c["spark.executor.memory"] == {"value": "1g", "source": "default"}
    assert c["spark.driver.memory"] == {"value": "1g", "source": "default"}
    assert c["spark.locality.wait"] == {"value": "3s", "source": "default"}
    assert c["spark.executor.cores"] == {"value": None, "source": "default"}   # standalone: mọi core của worker
    assert c["spark.cores.max"] == {"value": None, "source": "default"}


def test_spark_node_config_effective_conf_marks_explicit_values(spark, monkeypatch):
    from bdwf.experiments import e1_formats

    class FakeConf:
        def getAll(self):
            return [("spark.executor.memory", "6g"), ("spark.cores.max", "6")]

        def get(self, k, default=None):
            return dict(self.getAll()).get(k, default)

    monkeypatch.setattr(spark.sparkContext, "getConf", lambda: FakeConf())
    c = e1_formats.spark_node_config(spark)["spark_effective_conf"]
    assert c["spark.executor.memory"] == {"value": "6g", "source": "set"}
    assert c["spark.cores.max"] == {"value": "6", "source": "set"}
    assert c["spark.driver.memory"]["source"] == "default"
