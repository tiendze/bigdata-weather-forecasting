"""Code nhóm viết (không thuộc thuml).

Test các kênh đặc trưng: hướng gió -> sin/cos, áp suất, chọn kênh (FR-PRO-2, Phase 3 Task 4).

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_features.py -q
(máy host không có Java/pyspark nên module này tự bỏ qua).
"""
import math

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DoubleType, StringType, StructField, StructType  # noqa: E402

from bdwf.spark.clean import RULE_VARIABLES  # noqa: E402
from bdwf.spark.features import CHANNELS, add_pressure, add_wind_sincos, select_channels  # noqa: E402


def df(**columns):
    """DataFrame một cột double cho mỗi tham số (list giá trị, có thể chứa None)."""
    spark = SparkSession.getActiveSession()
    schema = StructType([StructField(n, DoubleType()) for n in columns])
    return spark.createDataFrame(list(zip(*columns.values())), schema)


def grid_row(**values):
    """Một dòng đúng dạng đầu ra `to_grid` (station, country, ts, 8 biến); biến không nêu là None."""
    spark = SparkSession.getActiveSession()
    schema = StructType([StructField("station", StringType()), StructField("country", StringType()),
                         StructField("epoch", DoubleType()),
                         *[StructField(v, DoubleType()) for v in RULE_VARIABLES]])
    row = ("S1", "VM", 1672531200.0, *[values.get(v) for v in RULE_VARIABLES])
    return (spark.createDataFrame([row], schema)
            .select("station", "country", F.timestamp_seconds("epoch").alias("ts"), *RULE_VARIABLES))


def test_wind_999_is_calm(spark):
    r = add_wind_sincos(df(wind_direction=[999.0])).first()
    assert (r["wind_dir_sin"], r["wind_dir_cos"]) == (0.0, 0.0)


def test_wind_90_degrees(spark):
    r = add_wind_sincos(df(wind_direction=[90.0])).first()
    assert r["wind_dir_sin"] == pytest.approx(1.0) and r["wind_dir_cos"] == pytest.approx(0.0, abs=1e-9)


def test_wind_0_and_270_degrees(spark):
    rows = add_wind_sincos(df(wind_direction=[0.0, 270.0])).collect()
    assert (rows[0]["wind_dir_sin"], rows[0]["wind_dir_cos"]) == (pytest.approx(0.0, abs=1e-9), pytest.approx(1.0))
    assert (rows[1]["wind_dir_sin"], rows[1]["wind_dir_cos"]) == (pytest.approx(-1.0), pytest.approx(0.0, abs=1e-9))


def test_wind_generic_angle_matches_math(spark):
    r = add_wind_sincos(df(wind_direction=[35.0])).first()
    assert r["wind_dir_sin"] == pytest.approx(math.sin(math.radians(35.0)))
    assert r["wind_dir_cos"] == pytest.approx(math.cos(math.radians(35.0)))


def test_wind_null_stays_null(spark):
    r = add_wind_sincos(df(wind_direction=[None])).first()
    assert r["wind_dir_sin"] is None and r["wind_dir_cos"] is None


def test_wind_original_column_dropped_others_kept(spark):
    out = add_wind_sincos(df(temperature=[1.0], wind_direction=[10.0]))
    assert out.columns == ["temperature", "wind_dir_sin", "wind_dir_cos"]


def test_pressure_coalesce(spark):
    rows = add_pressure(df(sea_level_pressure=[1010.0, None], altimeter=[None, 1012.0])).collect()
    assert [r["pressure"] for r in rows] == [1010.0, 1012.0]


def test_pressure_prefers_sea_level_and_null_when_both_missing(spark):
    rows = add_pressure(df(sea_level_pressure=[1010.0, None], altimeter=[1012.0, None])).collect()
    assert [r["pressure"] for r in rows] == [1010.0, None]


def test_select_channels_order(spark):
    full_df = add_pressure(add_wind_sincos(grid_row(temperature=25.0, sea_level_pressure=1010.0, wind_direction=90.0)))
    assert "altimeter" in full_df.columns                     # có cột thừa để select_channels phải loại bỏ
    assert select_channels(full_df).columns == ["station", "country", "ts", *CHANNELS]


def test_channels_are_the_eight_expected(spark):
    assert CHANNELS == ["temperature", "dew_point_temperature", "relative_humidity", "pressure",
                        "wind_speed", "wind_dir_sin", "wind_dir_cos", "visibility"]


def test_chain_values(spark):
    g = grid_row(temperature=25.0, altimeter=1012.0, wind_direction=999.0, wind_speed=0.0)
    r = select_channels(add_pressure(add_wind_sincos(g))).first()
    assert (r["pressure"], r["wind_dir_sin"], r["wind_dir_cos"], r["wind_speed"]) == (1012.0, 0.0, 0.0, 0.0)
