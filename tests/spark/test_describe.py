"""Code nhóm viết (không thuộc thuml).

Test thống kê mô tả dataset: `raw_profile`, `interval_profile`, `feature_profile` và các hàm phụ của
`describe_job` (FR-PRO-4, Phase 3 Task 7).

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_describe.py -q
(máy host không có Java/pyspark nên module này tự bỏ qua).
"""
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,  # noqa: E402
                               StructType, TimestampType)

from bdwf.spark.describe import BINS, feature_profile, interval_profile, raw_profile  # noqa: E402
from bdwf.spark.features import CHANNELS  # noqa: E402
from bdwf.spark.jobs import describe_job  # noqa: E402
from bdwf.spark.rules import load_rules  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
RULES = load_rules(ROOT / "config" / "ghcnh_rules.yaml")
VARIABLES = RULES["variables"]
GOOD, OTHER = "FM12", "FM99"
H = 3600
T0 = int(datetime(2015, 3, 1, tzinfo=timezone.utc).timestamp())     # 00:00 UTC, đúng mốc 3 giờ


# ---------- raw_profile ----------
RAW_COLUMNS = ["STATION", "DATE", "source_file", *[c for v in VARIABLES for c in (v, f"{v}_Report_Type")]]


def row(**over):
    """Một dòng thô (chuỗi) với mọi biến có giá trị; `over` ghi đè từng cột."""
    r = {"STATION": "VMM00048820", "DATE": "2023-05-01T03:00:00", "source_file": "a.psv"}
    for v in VARIABLES:
        r[v], r[f"{v}_Report_Type"] = "1", GOOD
    r.update(over)
    return r


def raw_rows(spark, rows):
    schema = StructType([StructField(c, StringType(), True) for c in RAW_COLUMNS])
    return spark.createDataFrame([tuple(r.get(c) for c in RAW_COLUMNS) for r in rows], schema)


def test_raw_profile_counts_duplicates_and_multi_slots(spark):
    p = raw_profile(raw_rows(spark, [row(), row(), row(temperature_Report_Type=OTHER)]), RULES)
    assert p["n_records"] == 3 and p["n_exact_duplicates"] == 1 and p["n_multi_record_slots"] == 1


def test_duplicate_ignores_source_file(spark):
    """Cặp file trùng (VMUg / VMUg_ngai-1): chỉ khác `source_file` vẫn tính là bản ghi trùng."""
    p = raw_profile(raw_rows(spark, [row(source_file="x.psv"), row(source_file="y.psv")]), RULES)
    assert p["n_records"] == 2 and p["n_exact_duplicates"] == 1 and p["n_multi_record_slots"] == 1


def test_no_duplicates(spark):
    p = raw_profile(raw_rows(spark, [row(DATE="2023-05-01T03:00:00"), row(DATE="2023-05-01T06:00:00")]), RULES)
    assert p["n_exact_duplicates"] == 0 and p["n_multi_record_slots"] == 0


def test_missing_ratio(spark):
    p = raw_profile(raw_rows(spark, [row(temperature="1"), row(temperature="", DATE="2023-05-01T06:00:00")]), RULES)
    assert p["missing_ratio"]["temperature"] == 0.5
    assert p["missing_ratio"]["visibility"] == 0.0
    assert set(p["missing_ratio"]) == set(VARIABLES)


def test_missing_ratio_counts_null_and_empty(spark):
    rows = [row(visibility=None, DATE="d1"), row(visibility="", DATE="d2"), row(visibility="9", DATE="d3"),
            row(visibility="10", DATE="d4")]
    assert raw_profile(raw_rows(spark, rows), RULES)["missing_ratio"]["visibility"] == 0.5


def test_records_per_station_year_and_stations(spark):
    rows = [row(STATION="A", DATE="2023-01-01T00:00:00"), row(STATION="A", DATE="2023-01-01T03:00:00"),
            row(STATION="A", DATE="2024-01-01T00:00:00"), row(STATION="B", DATE="2023-06-01T00:00:00")]
    p = raw_profile(raw_rows(spark, rows), RULES)
    assert p["n_stations"] == 2
    assert p["records_per_station_year"] == [{"station": "A", "year": 2023, "n": 2},
                                             {"station": "A", "year": 2024, "n": 1},
                                             {"station": "B", "year": 2023, "n": 1}]


# ---------- interval_profile ----------
def cur(spark, obs):
    """Curated tối thiểu (station, ts_utc) từ [(trạm, epoch)]."""
    schema = StructType([StructField("station", StringType()), StructField("ts", DoubleType())])
    df = spark.createDataFrame([(s, float(t)) for s, t in obs], schema)
    return df.select("station", F.timestamp_seconds("ts").alias("ts_utc"))


def test_bins_are_the_five_expected_keys():
    assert list(BINS) == ["[0,30)", "[30,60)", "[60,180)", "180", "(180,inf)"]


def test_interval_profile_synop_vs_airport(spark):
    synop = [("SYN", T0 + i * 3 * H) for i in range(8)]
    airport = [("AIR", T0 + i * 1800) for i in range(9)]
    p = interval_profile(cur(spark, synop + airport))
    assert p["by_station"]["SYN"]["share_on_3h_grid"] == 1.0
    assert p["by_station"]["SYN"]["hist"]["180"] == 7
    assert p["by_station"]["AIR"]["hist"]["[30,60)"] == 8
    assert p["by_station"]["AIR"]["share_on_3h_grid"] == pytest.approx(2 / 9)   # 00:00 và 03:00
    assert p["overall"]["hist"]["[30,60)"] == 8 and p["overall"]["hist"]["180"] == 7
    assert p["overall"]["share_on_3h_grid"] == pytest.approx((8 + 2) / 17)


def test_interval_profile_one_gap_per_bin(spark):
    """Δt = 10, 30, 120, 180, 240 phút -> mỗi bin đúng một khoảng."""
    t, times = T0, [T0]
    for dt in (10, 30, 120, 180, 240):
        t += dt * 60
        times.append(t)
    p = interval_profile(cur(spark, [("X", t) for t in times]))["by_station"]["X"]
    assert p["n_obs"] == 6
    assert p["hist"] == {"[0,30)": 1, "[30,60)": 1, "[60,180)": 1, "180": 1, "(180,inf)": 1}


def test_interval_profile_zero_gap_in_first_bin(spark):
    p = interval_profile(cur(spark, [("X", T0), ("X", T0), ("X", T0 + 3 * H)]))["by_station"]["X"]
    assert p["hist"]["[0,30)"] == 1 and p["hist"]["180"] == 1 and p["n_obs"] == 3


def test_share_on_3h_grid_half(spark):
    """00:00, 03:00 đúng mốc; 03:30, 06:30 lệch -> 0.5. Quan trắc đầu không có Δt nhưng vẫn tính trong share."""
    obs = [("X", T0), ("X", T0 + 3 * H), ("X", T0 + 3 * H + 1800), ("X", T0 + 6 * H + 1800)]
    p = interval_profile(cur(spark, obs))["by_station"]["X"]
    assert p["share_on_3h_grid"] == 0.5
    assert sum(p["hist"].values()) == 3


def test_share_on_grid_independent_of_session_timezone(spark):
    spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")     # +7: hour%3 sẽ khác nếu dùng hour()
    try:
        p = interval_profile(cur(spark, [("X", T0), ("X", T0 + 3 * H)]))["by_station"]["X"]
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
    assert p["share_on_3h_grid"] == 1.0


# ---------- feature_profile ----------
def write_grid(spark, rows, path):
    """rows: [(station, i, {kênh: (giá trị, mask)})]; kênh không nêu là quan sát đủ (1.0, 1)."""
    fields = [StructField("station", StringType()), StructField("country", StringType()),
              StructField("ts", TimestampType()),
              *[StructField(c, DoubleType()) for c in CHANNELS],
              *[StructField(f"mask_{c}", IntegerType()) for c in CHANNELS]]
    data = []
    for station, i, per in rows:
        vals = [per.get(c, (1.0, 1)) for c in CHANNELS]
        data.append((station, "VM", datetime.fromtimestamp(T0 + i * 3 * H, tz=timezone.utc),
                     *[v for v, _ in vals], *[m for _, m in vals]))
    spark.createDataFrame(data, StructType(fields)).write.mode("overwrite").parquet(str(Path(path) / "grid"))
    return str(path)


def test_feature_profile_shares(spark, tmp_path):
    rows = [("S1", 0, {"temperature": (1.0, 1)}), ("S1", 1, {"temperature": (2.0, 1)}),
            ("S1", 2, {"temperature": (3.0, 0)}),                     # nội suy: có giá trị, mask 0
            ("S1", 3, {"temperature": (None, 0)}),                    # thiếu dài: null, mask 0
            ("S2", 0, {}), ("S2", 1, {})]
    prof = feature_profile(spark, write_grid(spark, rows, tmp_path))
    by = {(r["station"], r["channel"]): r for r in prof}
    assert len(prof) == 2 * len(CHANNELS)
    t = by[("S1", "temperature")]
    assert t["n_steps"] == 4
    assert (t["share_observed"], t["share_interpolated"], t["share_missing_long"]) == (0.5, 0.25, 0.25)
    full = by[("S1", "pressure")]
    assert (full["share_observed"], full["share_interpolated"], full["share_missing_long"]) == (1.0, 0.0, 0.0)
    assert by[("S2", "temperature")]["n_steps"] == 2
    assert [r["channel"] for r in prof if r["station"] == "S1"] == list(CHANNELS)


# ---------- describe_job: dung lượng HDFS ----------
def test_parse_du():
    assert describe_job.parse_du("1234  3702  /raw/ghcnh/psv/year=2023\n") == (1234, 3702)
    assert describe_job.parse_du("42 /x\n") == (42, None)
    assert describe_job.parse_du("") is None
    assert describe_job.parse_du("du: `/x': No such file or directory") is None


def test_hdfs_size_ok_and_failures(monkeypatch):
    def fake_ok(cmd, **kw):
        return subprocess.CompletedProcess(cmd, 0, stdout="100  300  /p\n", stderr="")
    monkeypatch.setattr(describe_job.subprocess, "run", fake_ok)
    assert describe_job.hdfs_size("/p") == {"path": "/p", "bytes": 100, "bytes_with_replicas": 300, "error": None}

    def fake_fail(cmd, **kw):
        return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="du: `/p': No such file or directory")
    monkeypatch.setattr(describe_job.subprocess, "run", fake_fail)
    r = describe_job.hdfs_size("/p")
    assert r["bytes"] is None and "No such file" in r["error"]

    def fake_missing(cmd, **kw):
        raise FileNotFoundError("hdfs")
    monkeypatch.setattr(describe_job.subprocess, "run", fake_missing)
    r = describe_job.hdfs_size("/p")
    assert r["bytes"] is None and r["error"]


def test_parse_args_defaults():
    a = describe_job.parse_args(["--year-raw", "2023", "--curated", "hdfs:///curated/ghcnh",
                                 "--features", "hdfs:///features/vn_3h"])
    assert a.raw_root == "hdfs:///raw/ghcnh" and a.format == "parquet" and a.out_dir == "results/pipeline/profile"
    assert a.rules == "config/ghcnh_rules.yaml" and a.countries == ["VM"] and a.year_raw == 2023
