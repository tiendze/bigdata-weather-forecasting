"""Code nhóm viết (không thuộc thuml).

Test thống kê z-score chỉ trên train (FR-PRO-2, so sánh công bằng CLAUDE.md §3, Phase 3 Task 5).

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_normalize.py -q
(máy host không có Java/pyspark nên module này tự bỏ qua).

Thời gian dựng từ chuỗi UTC -> epoch giây, độc lập múi giờ máy.
"""
import json
from datetime import datetime, timezone

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import Row, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType  # noqa: E402

from bdwf.spark.normalize import compute_train_stats, stats_to_json  # noqa: E402

STEP = 3 * 3600


def epoch(text):
    return float(datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc).timestamp())


def build(rows, channels=("temperature",)):
    """rows: (station, "YYYY-MM-DD HH:MM", v1, m1, v2, m2, ...) -> DataFrame station, ts, <kênh>, mask_<kênh>.

    Giá trị double (None được), mask int. Cột theo thứ tự: kênh rồi mask, như đầu ra interpolate_short_gaps.
    """
    spark = SparkSession.getActiveSession()
    schema = StructType([StructField("station", StringType()), StructField("epoch", DoubleType()),
                         *[StructField(f, t) for c in channels
                           for f, t in ((c, DoubleType()), (f"mask_{c}", IntegerType()))]])
    data = [(st, epoch(ts), *vals) for st, ts, *vals in rows]
    df = spark.createDataFrame(data, schema).select("station", F.timestamp_seconds("epoch").alias("ts"),
                                                    *[f.name for f in schema.fields[2:]])
    return df.select("station", "ts", *channels, *[f"mask_{c}" for c in channels])


def series(station, start, values, mask=1):
    """Chuỗi một kênh temperature cho một trạm: bước 3 giờ từ `start`, mọi điểm mask `mask`."""
    t0 = epoch(start)
    return [(station, datetime.fromtimestamp(t0 + i * STEP, tz=timezone.utc).strftime("%Y-%m-%d %H:%M"), v, mask)
            for i, v in enumerate(values)]


def features(train=(), val=(), test=(), station="S1"):
    """Một trạm, kênh temperature: train từ 2015, val từ 2022-06, test từ 2024-06 (đều mask = 1)."""
    rows = (series(station, "2015-01-01 00:00", train) + series(station, "2022-06-01 00:00", val)
            + series(station, "2024-06-01 00:00", test))
    return build(rows)


def stats_dict(stats):
    """{(station, channel): {mean, std, n, std_was_zero}} từ DataFrame thống kê (bảng nhỏ)."""
    return {(r["station"], r["channel"]): {"mean": r["mean"], "std": r["std"], "n": r["n"],
                                           "std_was_zero": r["std_was_zero"]}
            for r in stats.collect()}


def features_with_interpolated_1000():
    """Train: hai điểm thật 1.0, 3.0 (mask 1) và một điểm nội suy 1000.0 (mask 0)."""
    return build([("S1", "2015-01-01 00:00", 1.0, 1),
                  ("S1", "2015-01-01 03:00", 1000.0, 0),
                  ("S1", "2015-01-01 06:00", 3.0, 1)])


def boundary_features():
    """Mốc cuối train 2021-12-31 21:00 (trong) và mốc đầu val 2022-01-01 00:00 (ngoài)."""
    return build([("S1", "2021-12-31 21:00", 4.0, 1), ("S1", "2022-01-01 00:00", 500.0, 1)])


def test_stats_columns(spark):
    stats = compute_train_stats(features(train=[1.0, 3.0]), ["temperature"])
    assert stats.columns == ["station", "channel", "mean", "std", "n", "std_was_zero"]


def test_stats_ignore_val_test(spark):
    a = stats_dict(compute_train_stats(features(train=[1.0, 3.0], val=[100.0], test=[-50.0]), ["temperature"]))
    b = stats_dict(compute_train_stats(features(train=[1.0, 3.0], val=[7.0], test=[9.0]), ["temperature"]))
    assert a == b and a[("S1", "temperature")]["mean"] == 2.0


def test_stats_ignore_val_test_second_channel(spark):
    def two(val, test):
        return build([("S1", "2015-01-01 00:00", 1.0, 1, 10.0, 1),
                      ("S1", "2015-01-01 03:00", 3.0, 1, 30.0, 1),
                      ("S1", "2022-06-01 00:00", val, 1, val * 10, 1),
                      ("S1", "2024-06-01 00:00", test, 1, test * 10, 1)], ("temperature", "pressure"))
    a = stats_dict(compute_train_stats(two(100.0, -50.0), ["temperature", "pressure"]))
    b = stats_dict(compute_train_stats(two(7.0, 9.0), ["temperature", "pressure"]))
    assert a == b and a[("S1", "pressure")]["mean"] == 20.0


def test_stats_ignore_masked_points(spark):
    # giá trị nội suy (mask 0) = 1000 không được tính
    s = stats_dict(compute_train_stats(features_with_interpolated_1000(), ["temperature"]))[("S1", "temperature")]
    assert s["mean"] == 2.0 and s["n"] == 2


def test_stats_ignore_null_values(spark):
    df = build([("S1", "2015-01-01 00:00", 1.0, 1), ("S1", "2015-01-01 03:00", None, 1),
                ("S1", "2015-01-01 06:00", 3.0, 1)])
    s = stats_dict(compute_train_stats(df, ["temperature"]))[("S1", "temperature")]
    assert s["mean"] == 2.0 and s["n"] == 2


def test_population_std(spark):
    s = stats_dict(compute_train_stats(features(train=[1.0, 3.0]), ["temperature"]))[("S1", "temperature")]
    assert s["std"] == pytest.approx(1.0)       # stddev_pop; stddev_samp sẽ là sqrt(2)
    assert s["std_was_zero"] is False


def test_constant_channel_flagged(spark):
    s = stats_dict(compute_train_stats(features(train=[5.0, 5.0]), ["temperature"]))[("S1", "temperature")]
    assert s["std"] == 1.0 and s["std_was_zero"] is True and s["mean"] == 5.0


def test_single_point_flagged(spark):
    s = stats_dict(compute_train_stats(features(train=[5.0]), ["temperature"]))[("S1", "temperature")]
    assert s["n"] == 1 and s["std"] == 1.0 and s["std_was_zero"] is True


def test_train_boundary_inclusive(spark):
    # mốc 2021-12-31 21:00 thuộc train, 2022-01-01 00:00 thì không
    s = stats_dict(compute_train_stats(boundary_features(), ["temperature"]))[("S1", "temperature")]
    assert s["n"] == 1 and s["mean"] == 4.0


def test_train_start_inclusive(spark):
    df = build([("S1", "2009-12-31 21:00", 900.0, 1), ("S1", "2010-01-01 00:00", 6.0, 1)])
    s = stats_dict(compute_train_stats(df, ["temperature"]))[("S1", "temperature")]
    assert s["n"] == 1 and s["mean"] == 6.0


def test_split_none_uses_all_years(spark):
    df = features(train=[1.0, 3.0], val=[5.0], test=[9.0])
    s = stats_dict(compute_train_stats(df, ["temperature"], split=None))[("S1", "temperature")]
    assert s["n"] == 4 and s["mean"] == pytest.approx(4.5)


def test_split_val(spark):
    df = features(train=[1.0, 3.0], val=[5.0, 7.0], test=[9.0])
    s = stats_dict(compute_train_stats(df, ["temperature"], split="val"))[("S1", "temperature")]
    assert s["n"] == 2 and s["mean"] == 6.0


def test_no_counted_points_still_has_row(spark):
    # S1 chỉ có điểm mask 0 trong train, S2 chỉ có dữ liệu val: vẫn phải có dòng cho cả hai.
    df = build(series("S1", "2015-01-01 00:00", [1000.0, 1000.0], mask=0)
               + series("S2", "2022-06-01 00:00", [8.0]))
    d = stats_dict(compute_train_stats(df, ["temperature"]))
    assert set(d) == {("S1", "temperature"), ("S2", "temperature")}
    for key in d:
        assert d[key] == {"mean": 0.0, "std": 1.0, "n": 0, "std_was_zero": True}


def test_two_stations_two_channels_independent(spark):
    df = build([("S1", "2015-01-01 00:00", 1.0, 1, 100.0, 1),
                ("S1", "2015-01-01 03:00", 3.0, 1, 300.0, 0),      # pressure bị mask
                ("S2", "2015-01-01 00:00", 10.0, 1, 5.0, 1),
                ("S2", "2015-01-01 03:00", 20.0, 1, 5.0, 1)], ("temperature", "pressure"))
    d = stats_dict(compute_train_stats(df, ["temperature", "pressure"]))
    assert len(d) == 4
    assert d[("S1", "temperature")]["mean"] == 2.0 and d[("S1", "temperature")]["n"] == 2
    assert d[("S1", "pressure")] == {"mean": 100.0, "std": 1.0, "n": 1, "std_was_zero": True}
    assert d[("S2", "temperature")]["mean"] == 15.0 and d[("S2", "temperature")]["std"] == pytest.approx(5.0)
    assert d[("S2", "pressure")] == {"mean": 5.0, "std": 1.0, "n": 2, "std_was_zero": True}


def test_only_requested_channels(spark):
    df = build([("S1", "2015-01-01 00:00", 1.0, 1, 100.0, 1)], ("temperature", "pressure"))
    d = stats_dict(compute_train_stats(df, ["pressure"]))
    assert set(d) == {("S1", "pressure")}


def test_stats_to_json_shape(spark):
    rows = compute_train_stats(features(train=[1.0, 3.0]), ["temperature"]).collect()
    out = stats_to_json(rows)
    assert out == {"S1__temperature": {"mean": 2.0, "std": 1.0, "n": 2, "std_was_zero": False}}
    assert json.loads(json.dumps(out)) == out
    v = out["S1__temperature"]
    assert type(v["mean"]) is float and type(v["std"]) is float
    assert type(v["n"]) is int and type(v["std_was_zero"]) is bool


def test_stats_to_json_pure_python():
    rows = [Row(station="S1", channel="pressure", mean=0.0, std=1.0, n=0, std_was_zero=True)]
    assert stats_to_json(rows) == {"S1__pressure": {"mean": 0.0, "std": 1.0, "n": 0, "std_was_zero": True}}
