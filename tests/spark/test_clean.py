"""Test làm sạch GHCNh thô -> curated (FR-PRO-1, Phase 3 Task 2).

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_clean.py -q
(máy host không có Java/pyspark nên module này tự bỏ qua).
"""
import copy
import shutil
from datetime import datetime
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import StringType, StructField, StructType  # noqa: E402

from bdwf.spark.clean import CURATED_COLUMNS, RULE_VARIABLES, clean  # noqa: E402
from bdwf.spark.jobs.clean_job import run  # noqa: E402
from bdwf.spark.rules import load_rules  # noqa: E402
from bdwf.spark.schema import read_raw  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
FIX = ROOT / "tests" / "fixtures" / "ghcnh"
FIX_PSV = FIX / "GHCNh_SAMPLE_2023.psv"
FIX_PARQUET = FIX / "GHCNh_SAMPLE_2023.parquet"
RULES = load_rules(ROOT / "config" / "ghcnh_rules.yaml")

# Giá trị lấy từ quy tắc, không viết cứng.
HIGH, LOW = RULES["report_type_priority"][0], RULES["report_type_priority"][-1]
SC_HIGH, SC_LOW = RULES["source_code_priority"][0], RULES["source_code_priority"][-1]
GOOD_QC = RULES["qc_pass"]["default"][0]
BAD_QC = next(c for c in "0123456789" if c not in RULES["qc_pass"]["default"] and c != "")
OTHER = "FM99"                                    # loại bản tin không có trong danh sách ưu tiên

DEFAULT_VALUES = {"temperature": "25.0", "dew_point_temperature": "18.0", "relative_humidity": "70",
                  "sea_level_pressure": "1010.0", "altimeter": "1010.5", "wind_speed": "3.0",
                  "wind_direction": "90", "visibility": "10.0"}
_SUFFIXES = ("Quality_Code", "Report_Type", "Source_Code")
RAW_COLUMNS = (["STATION", "DATE", "LATITUDE", "LONGITUDE", "ELEVATION"]
               + [c for v in RULE_VARIABLES for c in (v, *(f"{v}_{s}" for s in _SUFFIXES))])


def row(**over):
    """Một dòng thô (dict cột -> chuỗi) với mọi biến hợp lệ; `over` ghi đè từng cột."""
    r = {"STATION": "VMM00048820", "DATE": "2023-05-01T03:00:00", "LATITUDE": "21.0", "LONGITUDE": "105.8",
         "ELEVATION": "5.0"}
    for v in RULE_VARIABLES:
        r[v] = DEFAULT_VALUES[v]
        r[f"{v}_Quality_Code"], r[f"{v}_Report_Type"], r[f"{v}_Source_Code"] = GOOD_QC, HIGH, SC_HIGH
    r.update(over)
    return r


def raw_rows(spark, rows):
    """DataFrame thô toàn string, đúng tên cột header GHCNh (như PSV)."""
    schema = StructType([StructField(c, StringType(), True) for c in RAW_COLUMNS])
    return spark.createDataFrame([tuple(r.get(c) for c in RAW_COLUMNS) for r in rows], schema)


def one(spark, rows, rules=RULES):
    return clean(raw_rows(spark, rows), rules).collect()


def test_rule_variables_match_yaml():
    assert list(RULE_VARIABLES) == RULES["variables"]


def test_output_columns(spark):
    assert clean(raw_rows(spark, [row()]), RULES).columns == CURATED_COLUMNS
    assert CURATED_COLUMNS == ["station", "country", "year", "ts_utc", "latitude", "longitude", "elevation",
                               *RULE_VARIABLES]


def test_variables_are_double(spark):
    dtypes = dict(clean(raw_rows(spark, [row()]), RULES).dtypes)
    assert all(dtypes[v] == "double" for v in RULE_VARIABLES)


def test_qc_failed_value_dropped(spark):
    (o,) = one(spark, [row(temperature="25.0", temperature_Quality_Code=BAD_QC)])
    assert o["temperature"] is None and o["dew_point_temperature"] == 18.0


def test_qc_empty_is_pass(spark):
    (o,) = one(spark, [row(temperature_Quality_Code=None)])
    assert o["temperature"] == 25.0
    (o,) = one(spark, [row(temperature_Quality_Code="")])
    assert o["temperature"] == 25.0


def test_qc_empty_not_pass_when_rule_off(spark):
    rules = copy.deepcopy(RULES)
    rules["qc_empty_is_pass"] = False
    (o,) = clean(raw_rows(spark, [row(temperature_Quality_Code=None)]), rules).collect()
    assert o["temperature"] is None


def test_bad_qc_record_does_not_block_lower_priority(spark):
    # bản ghi ưu tiên cao bị QC loại -> lấy bản ghi ưu tiên thấp còn hợp lệ
    rows = [row(temperature="30.0", temperature_Quality_Code=BAD_QC),
            row(temperature="20.0", temperature_Report_Type=LOW)]
    (o,) = one(spark, rows)
    assert o["temperature"] == 20.0


def test_priority_picks_higher_report_type(spark):
    rows = [row(temperature="20.0", temperature_Report_Type=LOW), row(temperature="21.0", temperature_Report_Type=HIGH)]
    (o,) = one(spark, rows)
    assert o["temperature"] == 21.0


def test_unlisted_report_type_ranks_last(spark):
    rows = [row(temperature="19.0", temperature_Report_Type=OTHER), row(temperature="20.0", temperature_Report_Type=LOW)]
    (o,) = one(spark, rows)
    assert o["temperature"] == 20.0


def test_source_code_breaks_report_type_tie(spark):
    rows = [row(temperature="20.0", temperature_Source_Code=SC_LOW), row(temperature="21.0", temperature_Source_Code=SC_HIGH)]
    (o,) = one(spark, rows)
    assert o["temperature"] == 21.0


def test_full_tie_takes_smallest_value(spark):
    rows = [row(temperature="22.0"), row(temperature="21.0"), row(temperature="23.0")]
    (o,) = one(spark, rows)
    assert o["temperature"] == 21.0


def test_priority_is_per_variable(spark):
    # bản ghi HIGH thiếu dew_point, bản ghi LOW có -> dew_point lấy từ LOW
    rows = [row(temperature="21.0", dew_point_temperature=None),
            row(temperature="20.0", dew_point_temperature="18.0", temperature_Report_Type=LOW,
                dew_point_temperature_Report_Type=LOW)]
    (o,) = one(spark, rows)
    assert o["temperature"] == 21.0 and o["dew_point_temperature"] == 18.0


def test_exact_duplicates_collapse(spark):
    assert clean(raw_rows(spark, [row(), row()]), RULES).count() == 1


def test_distinct_timestamps_stay_separate(spark):
    rows = [row(DATE="2023-05-01T03:00:00"), row(DATE="2023-05-01T04:00:00"), row(STATION="VMM00048821")]
    assert clean(raw_rows(spark, rows), RULES).count() == 3


def test_country_year_ts(spark):
    (o,) = one(spark, [row(STATION="VMM00048820", DATE="2023-05-01T03:00:00")])
    assert (o["country"], o["year"]) == ("VM", 2023) and o["ts_utc"] == datetime(2023, 5, 1, 3, 0)
    assert (o["station"], o["latitude"], o["longitude"], o["elevation"]) == ("VMM00048820", 21.0, 105.8, 5.0)


def test_non_numeric_becomes_null(spark):
    (o,) = one(spark, [row(temperature="abc")])
    assert o["temperature"] is None


def test_nan_and_infinity_become_null(spark):
    (o,) = one(spark, [row(temperature="NaN", dew_point_temperature="Infinity")])
    assert o["temperature"] is None and o["dew_point_temperature"] is None


def test_non_numeric_does_not_block_lower_priority(spark):
    rows = [row(temperature="abc"), row(temperature="20.0", temperature_Report_Type=LOW)]
    (o,) = one(spark, rows)
    assert o["temperature"] == 20.0


def test_wind_999_kept(spark):
    (o,) = one(spark, [row(wind_direction="999")])
    assert o["wind_direction"] == 999.0


def test_unit_scale_applied(spark):
    rules = copy.deepcopy(RULES)
    rules["unit_scale"]["wind_speed"] = 2.0
    (o,) = clean(raw_rows(spark, [row(wind_speed="3.0")]), rules).collect()
    assert o["wind_speed"] == 6.0 and o["temperature"] == 25.0


def test_mixed_dtypes_double_and_string(spark):
    # Parquet thật: 5 biến là double, wind_direction / relative_humidity / visibility là string
    df = raw_rows(spark, [row(temperature="25.5", wind_direction="999", visibility="abc")])
    for v in ("temperature", "dew_point_temperature", "sea_level_pressure", "altimeter", "wind_speed"):
        df = df.withColumn(v, F.col(v).cast("double"))
    assert dict(df.dtypes)["temperature"] == "double" and dict(df.dtypes)["wind_direction"] == "string"
    (o,) = clean(df, RULES).collect()
    assert o["temperature"] == 25.5 and o["wind_direction"] == 999.0 and o["visibility"] is None


def test_extra_raw_columns_ignored(spark):
    df = raw_rows(spark, [row()]).withColumn("source_file", F.lit("x"))
    assert clean(df, RULES).columns == CURATED_COLUMNS


def test_real_fixture_runs(spark):
    out = clean(read_raw(spark, str(FIX_PSV), "psv"), RULES)
    assert out.count() > 0 and out.select("station").distinct().count() == 1


def test_real_fixture_parquet_runs(spark):
    out = clean(read_raw(spark, str(FIX_PARQUET), "parquet"), RULES)
    assert out.count() > 0 and out.columns == CURATED_COLUMNS


@pytest.mark.parametrize("fmt", ["psv", "parquet"])
def test_read_raw_accepts_list_of_leaf_dirs(spark, tmp_path, fmt):
    src = FIX / f"GHCNh_SAMPLE_2023.{fmt}"
    dirs = []
    for y in (2023, 2024):
        d = tmp_path / f"year={y}"
        d.mkdir()
        shutil.copy(src, d / src.name)
        dirs.append(str(d))
    n_one = read_raw(spark, str(src), fmt).count()
    df = read_raw(spark, dirs, fmt)
    lower = [c.lower() for c in df.columns]
    assert len(lower) == len(set(lower))                         # không có cột trùng tên (Year vs year)
    assert df.count() == 2 * n_one


def _stage_raw(tmp_path, fmt="psv", years=(2023,)):
    for y in years:
        d = tmp_path / "raw" / fmt / f"year={y}"
        d.mkdir(parents=True)
        shutil.copy(FIX / f"GHCNh_SAMPLE_2023.{fmt}", d / f"GHCNh_SAMPLE_{y}.{fmt}")
    return str(tmp_path / "raw" / fmt)


def test_run_writes_partitions_and_reports_missing_year(spark, tmp_path):
    raw = _stage_raw(tmp_path)
    out = str(tmp_path / "curated")
    m = run(spark, raw, "psv", [2023, 2024], ["VM"], out, RULES)
    assert m["missing_years"] == [2024] and list(m["per_year"]) == [2023]
    y = m["per_year"][2023]
    assert y["rows_in"] == read_raw(spark, str(FIX_PSV), "psv").count()
    assert y["n_stations_raw"] == 1 and y["n_stations_out"] == 1 and y["rows_out_of_year"] == 0
    back = spark.read.parquet(out)
    assert back.count() == y["rows_out"] > 0
    assert (tmp_path / "curated" / "country=VM" / "year=2023").is_dir()
    assert set(CURATED_COLUMNS) - {"country", "year"} <= set(back.columns)
    assert m["totals"] == {"rows_in": y["rows_in"], "rows_out": y["rows_out"]}


def test_run_filters_country(spark, tmp_path):
    raw = _stage_raw(tmp_path)
    m = run(spark, raw, "psv", [2023], ["TH"], str(tmp_path / "curated"), RULES)
    assert m["per_year"][2023]["rows_in"] == 0 and m["per_year"][2023]["rows_out"] == 0


def test_run_keeps_other_year_partitions(spark, tmp_path):
    # ghi đè động: chạy lại một năm không được xóa phân vùng của năm / nước khác
    raw = _stage_raw(tmp_path)
    out = str(tmp_path / "curated")
    sentinel = raw_rows(spark, [row(STATION="VMM00048820", DATE="2019-05-01T03:00:00")])
    clean(sentinel, RULES).write.mode("overwrite").partitionBy("country", "year").parquet(out)
    run(spark, raw, "psv", [2023], ["VM"], out, RULES)
    run(spark, raw, "psv", [2023], ["VM"], out, RULES)           # chạy lại: vẫn đúng một bản
    assert (tmp_path / "curated" / "country=VM" / "year=2019").is_dir()
    back = spark.read.parquet(out)
    assert back.filter("year = 2019").count() == 1
    assert back.filter("year = 2023").count() == run(spark, raw, "psv", [2023], ["VM"], str(tmp_path / "c2"),
                                                     RULES)["per_year"][2023]["rows_out"]


def test_run_drops_rows_outside_directory_year(spark, tmp_path):
    # fixture có DATE năm 2023 nhưng nằm trong thư mục year=2024 -> không được ghi đè phân vùng 2023
    raw = _stage_raw(tmp_path, years=(2024,))
    m = run(spark, raw, "psv", [2024], ["VM"], str(tmp_path / "curated"), RULES)
    y = m["per_year"][2024]
    assert y["rows_out"] == 0 and y["rows_out_of_year"] > 0
    assert not (tmp_path / "curated" / "country=VM" / "year=2023").exists()
