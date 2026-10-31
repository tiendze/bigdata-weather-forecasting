"""Code nhóm viết (không thuộc thuml).

Test lưới đầy đủ, lọc trạm theo độ phủ, nội suy khoảng ngắn và mask (FR-PRO-2, PD-7, Phase 3 Task 4).

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_fill.py -q
(máy host không có Java/pyspark nên module này tự bỏ qua).

Thời gian dựng từ epoch giây UTC (2023-01-01 00:00 UTC = 1672531200), độc lập múi giờ máy.
"""
import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DoubleType, StringType, StructField, StructType  # noqa: E402

from bdwf.spark.features import add_wind_sincos  # noqa: E402
from bdwf.spark.fill import complete_grid, filter_stations, interpolate_short_gaps, station_coverage  # noqa: E402

T0 = 1672531200          # 2023-01-01 00:00 UTC
STEP = 3 * 3600


def make(rows, value_cols=("temperature",)):
    """rows: list (station, country, bước thứ i, *giá trị) -> DataFrame station, country, ts, *value_cols."""
    spark = SparkSession.getActiveSession()
    schema = StructType([StructField("station", StringType()), StructField("country", StringType()),
                         StructField("epoch", DoubleType()), *[StructField(c, DoubleType()) for c in value_cols]])
    data = [(st, co, float(T0 + i * STEP), *vals) for st, co, i, *vals in rows]
    return (spark.createDataFrame(data, schema)
            .select("station", "country", F.timestamp_seconds("epoch").alias("ts"), *value_cols))


def s(values, station="S1", col="temperature"):
    """Chuỗi một trạm, bước 3 giờ liên tiếp từ T0, một cột `col`."""
    return make([(station, "VM", i, v) for i, v in enumerate(values)], (col,))


def ordered(g, *cols):
    """Các cột `cols` của mọi dòng, sắp theo (station, ts)."""
    return [tuple(r) for r in g.orderBy("station", "ts").select(*cols).collect()]


def series(g, col="temperature"):
    """Giá trị cột `col` theo thứ tự ts (và station)."""
    return [r[0] for r in ordered(g, col)]


def masks(g, col="temperature"):
    return [r[0] for r in ordered(g, f"mask_{col}")]


def two_stations_sparse():
    """S1 (VM) có mốc 0 và 5, S2 (VN) có mốc 3: nhiều ô lưới còn thiếu."""
    return make([("S1", "VM", 0, 1.0), ("S1", "VM", 5, 2.0), ("S2", "VN", 3, 3.0)])


def grid_with_temp(station, n, n_real):
    """Trạm `station` có n dòng liên tiếp, n_real dòng đầu có temperature, còn lại null."""
    return [(station, "VM", i, 20.0 if i < n_real else None) for i in range(n)]


# ---------- complete_grid ----------

def test_complete_grid_row_count(spark):
    g = complete_grid(two_stations_sparse(), "2023-01-01 00:00", "2023-01-02 21:00")
    assert g.count() == 2 * 16


def test_complete_grid_columns_same_as_input(spark):
    src = two_stations_sparse()
    assert complete_grid(src, "2023-01-01 00:00", "2023-01-02 21:00").columns == src.columns


def test_complete_grid_axis_is_utc_3h(spark):
    g = complete_grid(two_stations_sparse(), "2023-01-01 00:00", "2023-01-02 21:00")
    epochs = [r[0] for r in g.where("station = 'S1'").orderBy("ts").select(F.unix_timestamp("ts")).collect()]
    assert epochs == [T0 + i * STEP for i in range(16)]


def test_complete_grid_keeps_values_and_country_on_filled_rows(spark):
    g = complete_grid(two_stations_sparse(), "2023-01-01 00:00", "2023-01-02 21:00")
    rows = ordered(g, "station", "country", "temperature")
    assert len(rows) == 32
    assert {(st, co) for st, co, _ in rows} == {("S1", "VM"), ("S2", "VN")}        # không dòng nào mất country
    assert [v for st, _, v in rows if st == "S1" and v is not None] == [1.0, 2.0]
    assert [v for st, _, v in rows if st == "S2" and v is not None] == [3.0]


def test_complete_grid_drops_rows_outside_range(spark):
    src = make([("S1", "VM", -1, 9.0), ("S1", "VM", 0, 1.0), ("S1", "VM", 20, 7.0)])
    g = complete_grid(src, "2023-01-01 00:00", "2023-01-01 09:00")
    assert series(g) == [1.0, None, None, None]


def test_complete_grid_step_hours_param(spark):
    g = complete_grid(two_stations_sparse(), "2023-01-01 00:00", "2023-01-01 23:00", step_hours=1)
    assert g.where("station = 'S1'").count() == 24


# ---------- station_coverage / filter_stations ----------

def test_coverage_counts_real_temperature_only(spark):
    grid_with_8_of_10_temp = make(grid_with_temp("S1", 10, 8))
    cov = {r["station"]: r["coverage"] for r in station_coverage(grid_with_8_of_10_temp).collect()}
    assert cov["S1"] == pytest.approx(0.8)


def test_coverage_ignores_other_variables(spark):
    g = make([("S1", "VM", 0, None, 5.0), ("S1", "VM", 1, 1.0, None)], ("temperature", "wind_speed"))
    assert station_coverage(g).first()["coverage"] == pytest.approx(0.5)


def test_filter_keeps_exactly_80_percent(spark):
    grid_s1_80pct_s2_79pct = make(grid_with_temp("S1", 10, 8) + grid_with_temp("S2", 100, 79))
    kept, cov = filter_stations(grid_s1_80pct_s2_79pct, 0.8)
    assert {r["station"] for r in kept.select("station").distinct().collect()} == {"S1"}
    assert cov.filter("kept = false").count() == 1
    assert {r["station"]: r["kept"] for r in cov.collect()} == {"S1": True, "S2": False}
    assert kept.count() == 10                                   # giữ nguyên mọi dòng của trạm được giữ


def test_filter_threshold_is_inclusive_without_epsilon(spark):
    # 8/10 = 0.8 đúng ngưỡng -> giữ; 799/1000 = 0.799 ngay dưới ngưỡng -> bỏ; 800/1000 -> giữ
    g = make(grid_with_temp("S1", 10, 8) + grid_with_temp("S2", 1000, 799) + grid_with_temp("S3", 1000, 800))
    kept, cov = filter_stations(g, 0.8)
    assert {r["station"]: r["kept"] for r in cov.collect()} == {"S1": True, "S2": False, "S3": True}
    assert {r["station"] for r in kept.select("station").distinct().collect()} == {"S1", "S3"}


def test_filter_returns_coverage_for_all_stations(spark):
    g = make(grid_with_temp("S1", 10, 10) + grid_with_temp("S2", 10, 0))
    kept, cov = filter_stations(g)
    assert sorted(cov.columns) == ["coverage", "kept", "station"] and cov.count() == 2
    assert kept.columns == g.columns


# ---------- interpolate_short_gaps ----------

def test_gap_of_one_and_two_interpolated(spark):
    assert series(interpolate_short_gaps(s([1.0, None, 3.0]), ["temperature"])) == [1.0, 2.0, 3.0]
    assert series(interpolate_short_gaps(s([0.0, None, None, 3.0]), ["temperature"])) == [0.0, 1.0, 2.0, 3.0]


def test_gap_of_three_not_interpolated(spark):
    assert series(interpolate_short_gaps(s([0.0, None, None, None, 4.0]), ["temperature"])) == [0.0, None, None, None, 4.0]


def test_max_gap_param(spark):
    g = interpolate_short_gaps(s([0.0, None, None, None, 4.0]), ["temperature"], max_gap=3)
    assert series(g) == [0.0, 1.0, 2.0, 3.0, 4.0]
    assert series(interpolate_short_gaps(s([1.0, None, 3.0]), ["temperature"], max_gap=0)) == [1.0, None, 3.0]


def test_interpolated_points_have_mask_zero(spark):
    assert masks(interpolate_short_gaps(s([1.0, None, 3.0]), ["temperature"])) == [1, 0, 1]


def test_long_gap_and_edges_have_mask_zero(spark):
    g = interpolate_short_gaps(s([None, 1.0, None, None, None, 2.0, None]), ["temperature"])
    assert masks(g) == [0, 1, 0, 0, 0, 1, 0]


def test_mask_is_one_for_original_zero_value(spark):
    g = interpolate_short_gaps(s([0.0, None, 0.0]), ["temperature"])
    assert masks(g) == [1, 0, 1] and series(g) == [0.0, 0.0, 0.0]


def test_edges_not_interpolated(spark):
    assert series(interpolate_short_gaps(s([None, 1.0, None]), ["temperature"])) == [None, 1.0, None]
    assert series(interpolate_short_gaps(s([None, None, 1.0, 2.0]), ["temperature"])) == [None, None, 1.0, 2.0]


def test_all_null_station_stays_null(spark):
    g = interpolate_short_gaps(s([None, None, None]), ["temperature"])
    assert series(g) == [None, None, None] and masks(g) == [0, 0, 0]


def test_no_interpolation_across_stations(spark):
    # S1 = [1, None], S2 = [None, 3] liền kề theo thứ tự → không nội suy
    two_station_edge = make([("S1", "VM", 0, 1.0), ("S1", "VM", 1, None),
                             ("S2", "VM", 0, None), ("S2", "VM", 1, 3.0)])
    assert series(interpolate_short_gaps(two_station_edge, ["temperature"])).count(None) == 2


def test_stations_interpolated_independently(spark):
    g = make([("S1", "VM", 0, 0.0), ("S1", "VM", 1, None), ("S1", "VM", 2, 10.0),
              ("S2", "VM", 0, 100.0), ("S2", "VM", 1, None), ("S2", "VM", 2, 200.0)])
    assert ordered(interpolate_short_gaps(g, ["temperature"]), "station", "temperature") == [
        ("S1", 0.0), ("S1", 5.0), ("S1", 10.0), ("S2", 100.0), ("S2", 150.0), ("S2", 200.0)]


def test_linear_with_uneven_values(spark):
    g = interpolate_short_gaps(s([10.0, None, None, 7.0]), ["temperature"])
    assert series(g) == pytest.approx([10.0, 9.0, 8.0, 7.0])


def test_output_columns_and_order(spark):
    g = make([("S1", "VM", 0, 1.0, None), ("S1", "VM", 1, None, 2.0)], ("temperature", "wind_speed"))
    out = interpolate_short_gaps(g, ["wind_speed", "temperature"])
    assert out.columns == ["station", "country", "ts", "temperature", "wind_speed", "mask_wind_speed", "mask_temperature"]


def test_multi_column_independent(spark):
    g = make([("S1", "VM", 0, 1.0, 5.0), ("S1", "VM", 1, None, None), ("S1", "VM", 2, 3.0, None),
              ("S1", "VM", 3, 4.0, None), ("S1", "VM", 4, 5.0, None), ("S1", "VM", 5, 6.0, 8.0)],
             ("temperature", "wind_speed"))
    out = interpolate_short_gaps(g, ["temperature", "wind_speed"])
    assert series(out, "temperature") == [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]
    assert series(out, "wind_speed") == [5.0, None, None, None, None, 8.0]     # gap 4 > 2
    assert masks(out, "temperature") == [1, 0, 1, 1, 1, 1]
    assert masks(out, "wind_speed") == [1, 0, 0, 0, 0, 1]


def test_gap_length_from_timestamps_not_row_count(spark):
    # hàng vắng mặt: S1 có mốc 0 (1.0), mốc 1 (null), mốc 4 (5.0). Giữa mốc 0 và 4 thiếu 3 mốc > max_gap
    # -> không điền, dù đếm theo hàng chỉ có 1 hàng null kẹp giữa hai giá trị thật.
    g = make([("S1", "VM", 0, 1.0), ("S1", "VM", 1, None), ("S1", "VM", 4, 5.0)])
    out = interpolate_short_gaps(g, ["temperature"])
    assert series(out) == [1.0, None, 5.0] and masks(out) == [1, 0, 1]
    # đối chứng: mốc 0 và 3 (thiếu 2 mốc = max_gap) thì hàng null ở mốc 1 được điền theo thời gian
    g2 = make([("S1", "VM", 0, 0.0), ("S1", "VM", 1, None), ("S1", "VM", 3, 3.0)])
    assert series(interpolate_short_gaps(g2, ["temperature"])) == [0.0, 1.0, 3.0]


def test_calm_wind_999_has_mask_one_after_sincos(spark):
    # 999 (lặng gió) là quan trắc thật -> (0.0, 0.0) với mask 1; null kẹp giữa 999 và 90 độ được nội suy, mask 0
    g = add_wind_sincos(s([999.0, None, 90.0, 999.0], col="wind_direction"))
    out = interpolate_short_gaps(g, ["wind_dir_sin", "wind_dir_cos"])
    assert masks(out, "wind_dir_sin") == [1, 0, 1, 1] and masks(out, "wind_dir_cos") == [1, 0, 1, 1]
    assert series(out, "wind_dir_sin")[0] == 0.0 and series(out, "wind_dir_cos")[0] == 0.0
    assert series(out, "wind_dir_sin")[3] == 0.0 and series(out, "wind_dir_cos")[3] == 0.0
    # ô null giữa calm và 90 độ: nội suy tuyến tính giữa (0,0) và (1,0)
    assert series(out, "wind_dir_sin")[1] == pytest.approx(0.5)


def test_pipeline_complete_then_interpolate(spark):
    # S1 có mốc 0 và 3 (thiếu 2 mốc giữa) -> sau complete_grid + nội suy: 0, 1, 2, 3
    src = make([("S1", "VM", 0, 0.0), ("S1", "VM", 3, 3.0)])
    g = interpolate_short_gaps(complete_grid(src, "2023-01-01 00:00", "2023-01-01 09:00"), ["temperature"])
    assert series(g) == [0.0, 1.0, 2.0, 3.0] and masks(g) == [1, 0, 0, 1]
