"""Kiểm tra ghép token Proposed qua Spark trước khi chạy TorchScript."""
import numpy as np
import pytest

from bdwf.common.channels import CHANNELS
from bdwf.experiments.e5b_inference import assemble_network_windows, compare_spark
from bdwf.spark.windows import WINDOW_SCHEMA


def test_network_window_keeps_time_axis_and_checkpoint_station_order(spark):
    k = len(CHANNELS)
    first = np.arange(2 * k).reshape(2, k)
    second = first + 100
    windows = spark.createDataFrame([("B", second.astype(float).ravel().tolist()),
                                     ("A", first.astype(float).ravel().tolist())], "station string, x array<float>")
    windows = windows.selectExpr("station", "timestamp'2025-01-01 00:00:00' as t_start", "x").repartition(2)

    result = assemble_network_windows(windows, ["B", "A"], 2).first()

    assert result.station == "network"
    np.testing.assert_array_equal(result.x, np.concatenate([second, first], axis=1).ravel())


def test_network_window_rejects_duplicate_when_station_count_matches(spark):
    from datetime import datetime

    row = ("A", datetime(2025, 1, 1), [0.0] * len(CHANNELS))
    windows = spark.createDataFrame([row, row], WINDOW_SCHEMA)

    with pytest.raises(Exception, match="Cửa sổ E5b thiếu trạm"):
        assemble_network_windows(windows, ["A", "B"], 1).collect()


def test_compare_spark_matches_by_time_and_checks_all_tokens(spark):
    reference = spark.createDataFrame([(1, [2.0, 3.0]), (2, [4.0, 5.0])],
                                      "t_start long, y array<float>")
    workload = {"n_windows": 2, "horizon": 1, "columns": ["A__temp", "B__temp"]}

    assert compare_spark(reference.orderBy("t_start", ascending=False), reference, workload) == 0
    with pytest.raises(ValueError, match="mốc thiếu/trùng"):
        compare_spark(reference.limit(1), reference, workload)

    changed = reference.selectExpr("t_start", "array(y[0], y[1] + 0.01) as y")
    with pytest.raises(ValueError, match="vượt dung sai"):
        compare_spark(changed, reference, workload)
