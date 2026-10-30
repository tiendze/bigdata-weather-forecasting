"""Test đưa curated lên lưới thời gian (FR-PRO-2, Phase 3 Task 3).

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_grid.py -q
(máy host không có Java/pyspark nên module này tự bỏ qua).

Thời gian trong test độc lập múi giờ máy: đầu vào dựng từ epoch giây UTC, đầu ra đọc lại bằng
`unix_timestamp` rồi đổi sang datetime UTC có tz.
"""
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DoubleType, StringType, StructField, StructType  # noqa: E402

from bdwf.spark.clean import CURATED_COLUMNS, RULE_VARIABLES  # noqa: E402
from bdwf.spark.grid import to_grid  # noqa: E402

UTC = timezone.utc
ALIAS = {"t": "temperature", "rh": "relative_humidity", "p": "sea_level_pressure", "wd": "wind_direction"}


def dt(text):
    """"03:00" -> 2023-01-01 03:00 UTC; "2023-01-02 00:00" -> đúng ngày đó. Luôn có tz UTC."""
    if len(text) <= 5:
        text = f"2023-01-01 {text}"
    return datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=UTC)


def obs(time, station="S1", **values):
    """Một quan trắc curated: biến không nêu là None. Tên ngắn: t, rh, p, wd (hoặc tên đầy đủ)."""
    named = {ALIAS.get(k, k): v for k, v in values.items()}
    assert set(named) <= set(RULE_VARIABLES), named
    return (station, "VM", dt(time), *[named.get(v) for v in RULE_VARIABLES])


def cur(observations):
    """DataFrame curated (đủ CURATED_COLUMNS, biến double) từ các tuple của `obs`."""
    spark = SparkSession.getActiveSession()
    schema = StructType([StructField("station", StringType()), StructField("country", StringType()),
                         StructField("epoch", DoubleType()),
                         *[StructField(v, DoubleType()) for v in RULE_VARIABLES]])
    rows = [(s, c, t.timestamp(), *vals) for s, c, t, *vals in observations]
    return (spark.createDataFrame(rows, schema)
            .select("station", "country", F.year(F.timestamp_seconds("epoch")).alias("year"),
                    F.timestamp_seconds("epoch").alias("ts_utc"),
                    F.lit(21.0).alias("latitude"), F.lit(105.8).alias("longitude"), F.lit(5.0).alias("elevation"),
                    *RULE_VARIABLES)
            .select(*CURATED_COLUMNS))


def rows(g):
    """Thu kết quả lưới về list dict, `ts` là datetime UTC có tz."""
    out = g.withColumn("_e", F.unix_timestamp("ts")).collect()
    return [{**r.asDict(), "ts": datetime.fromtimestamp(r["_e"], tz=UTC)} for r in out]


def value_at(g, time, var, station="S1"):
    """Giá trị `var` tại mốc `time` của `station`; None nếu không có dòng hoặc giá trị null."""
    hits = [r for r in rows(g) if r["ts"] == dt(time) and r["station"] == station]
    assert len(hits) <= 1
    return hits[0][var] if hits else None


# Một ngày quan trắc mỗi 30 phút (00:00..23:30), temperature = số thứ tự.
many_obs_30min = [obs((dt("00:00") + timedelta(minutes=30 * i)).strftime("%Y-%m-%d %H:%M"), t=float(i))
                  for i in range(48)]


def test_output_columns(spark):
    assert to_grid(cur([obs("03:00", t=25.0)])).columns == ["station", "country", "ts", *RULE_VARIABLES]


def test_synop_exact_time_kept(spark):
    r = rows(to_grid(cur([obs("03:00", t=25.0)])))
    assert len(r) == 1 and r[0]["ts"] == dt("03:00") and r[0]["temperature"] == 25.0
    assert (r[0]["station"], r[0]["country"]) == ("S1", "VM")


def test_airport_nearest_within_30_min(spark):
    g = to_grid(cur([obs("02:50", t=1.0), obs("03:20", t=2.0)]))
    assert value_at(g, "03:00", "temperature") == 1.0


def test_tie_prefers_earlier(spark):
    assert value_at(to_grid(cur([obs("02:45", t=1.0), obs("03:15", t=2.0)])), "03:00", "temperature") == 1.0
    # đảo thứ tự dòng đầu vào không đổi kết quả
    assert value_at(to_grid(cur([obs("03:15", t=2.0), obs("02:45", t=1.0)])), "03:00", "temperature") == 1.0


def test_not_mean(spark):
    assert value_at(to_grid(cur([obs("02:50", t=10.0), obs("03:10", t=20.0)])), "03:00", "temperature") == 10.0


def test_outside_tolerance_dropped(spark):
    assert value_at(to_grid(cur([obs("02:20", t=1.0)])), "03:00", "temperature") is None


def test_exactly_at_tolerance_kept(spark):
    assert value_at(to_grid(cur([obs("02:30", t=1.0)])), "03:00", "temperature") == 1.0


def test_nearest_is_per_variable(spark):
    g = to_grid(cur([obs("03:00", t=25.0, rh=None), obs("03:10", t=None, rh=80.0)]))
    assert (value_at(g, "03:00", "temperature"), value_at(g, "03:00", "relative_humidity")) == (25.0, 80.0)


def test_nearer_null_does_not_shadow_farther_valid(spark):
    # bản ghi gần hơn (02:55) thiếu temperature -> lấy bản xa hơn (03:20), không trả null
    g = to_grid(cur([obs("02:55", t=None, rh=50.0), obs("03:20", t=7.0, rh=60.0)]))
    assert (value_at(g, "03:00", "temperature"), value_at(g, "03:00", "relative_humidity")) == (7.0, 50.0)


def test_grid_hours_multiple_of_3(spark):
    hours = {r["ts"].hour for r in rows(to_grid(cur(many_obs_30min)))}
    assert hours <= {0, 3, 6, 9, 12, 15, 18, 21}


def test_step_hours_1_for_x3(spark):
    assert {r["ts"].hour for r in rows(to_grid(cur(many_obs_30min), step_hours=1))} == set(range(24))


def test_obs_near_midnight_maps_to_next_day(spark):
    assert value_at(to_grid(cur([obs("2023-01-01 23:50", t=5.0)])), "2023-01-02 00:00", "temperature") == 5.0


def test_all_null_slot_not_emitted(spark):
    g = to_grid(cur([obs("03:00"), obs("06:00", t=1.0)]))
    assert [r["ts"] for r in rows(g)] == [dt("06:00")]


def test_stations_do_not_mix(spark):
    g = to_grid(cur([obs("02:50", station="S1", t=1.0), obs("03:05", station="S2", t=2.0, rh=40.0)]))
    assert value_at(g, "03:00", "temperature", "S1") == 1.0
    assert value_at(g, "03:00", "temperature", "S2") == 2.0
    assert value_at(g, "03:00", "relative_humidity", "S1") is None      # không mượn rh của S2
    assert len(rows(g)) == 2


def test_wind_direction_999_passes_through(spark):
    # to_grid không đụng tới giá trị; đổi 999 -> sin/cos là việc của Task 4
    assert value_at(to_grid(cur([obs("03:00", wd=999.0)])), "03:00", "wind_direction") == 999.0
