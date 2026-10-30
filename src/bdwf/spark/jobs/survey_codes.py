"""Code nhóm viết (không thuộc thuml).

Job khảo sát mã chất lượng / loại bản tin / nguồn của 8 biến GHCNh trên dữ liệu thô thật, để chốt
quy tắc làm sạch (FR-PRO-1, Phase 3 Task 1). Với mỗi biến đếm theo bộ ba
(`<v>_Quality_Code`, `<v>_Report_Type`, `<v>_Source_Code`): số dòng, số dòng có giá trị, số giá trị
không ép được sang double, min/max; riêng `wind_direction` đếm thêm giá trị 999 và 0. Chỉ gom về
driver các bảng đếm nhỏ, không gom dòng dữ liệu. Chạy:

    spark-submit --master spark://localhost:7077 --py-files /workspace/dist/bdwf.zip \
        /workspace/src/bdwf/spark/jobs/survey_codes.py --raw-root hdfs:///raw/ghcnh --year 2023 --format parquet
"""
from __future__ import annotations

import argparse

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from bdwf.common.results import write_result
from bdwf.common.timing import Timer
from bdwf.spark.schema import read_raw
from bdwf.spark.session import get_spark

# 8 biến của config/ghcnh_rules.yaml (Task 1). Viết cứng ở đây vì YAML chưa tồn tại lúc khảo sát.
VARIABLES = ["temperature", "dew_point_temperature", "relative_humidity", "sea_level_pressure",
             "altimeter", "wind_speed", "wind_direction", "visibility"]


def _int_sum(cond: Column) -> Column:
    """Số dòng thỏa `cond`; nhóm toàn null cho 0 thay vì null."""
    return F.coalesce(F.sum(cond.cast("int")), F.lit(0))


def _survey_variable(df: DataFrame, v: str) -> list[dict]:
    val = F.col(v).cast("double")                                   # không ép được -> null (ANSI tắt)
    has_value = F.col(v).isNotNull() & (F.trim(F.col(v).cast("string")) != "")
    aggs = [
        F.count(F.lit(1)).alias("n_rows"),
        _int_sum(has_value).alias("n_value"),
        _int_sum(has_value & val.isNull()).alias("n_not_castable"),
        F.min(val).alias("min_value"),
        F.max(val).alias("max_value"),
    ]
    if v == "wind_direction":
        aggs += [_int_sum(val == 999).alias("n_999"), _int_sum(val == 0).alias("n_zero")]
    keys = [F.col(f"{v}_{s}").cast("string").alias(s.lower()) for s in ("Quality_Code", "Report_Type", "Source_Code")]
    rows = df.groupBy(*keys).agg(*aggs).orderBy(F.desc("n_rows"), "quality_code", "report_type", "source_code").collect()
    return [r.asDict() for r in rows]


def survey_codes(spark: SparkSession, raw_root: str, year: int, fmt: str) -> dict:
    """Trả về {"n_rows", "dtypes", "variables": {v: {"totals", "groups"}}, "wind_direction_by_measurement_code", "seconds"}.

    `groups` là danh sách dict, mỗi dict một bộ ba (quality_code, report_type, source_code) cùng các
    số đếm; ô trống của PSV và null của Parquet cùng thành `None`. Đếm trên dòng thô, chưa khử trùng
    (cặp file VMUg trùng nhau của Phase 2 được đếm hai lần).
    """
    df = read_raw(spark, f"{raw_root}/{fmt}/year={year}", fmt)
    with Timer() as t:
        variables = {}
        for v in VARIABLES:
            groups = _survey_variable(df, v)
            totals = {k: sum(g[k] for g in groups) for k in ("n_rows", "n_value", "n_not_castable")}
            variables[v] = {"totals": totals, "groups": groups}
        wd = F.col("wind_direction").cast("double")
        by_measurement = [r.asDict() for r in df.groupBy(F.col("wind_direction_Measurement_Code").alias("measurement_code"))
                          .agg(F.count(F.lit(1)).alias("n_rows"), _int_sum(wd == 999).alias("n_999"),
                               _int_sum(wd == 0).alias("n_zero"))
                          .orderBy(F.desc("n_rows"), "measurement_code").collect()]
    return {
        "n_rows": variables[VARIABLES[0]]["totals"]["n_rows"],
        "dtypes": {c: t for c, t in df.dtypes if c in VARIABLES},          # kiểu thật của cột giá trị (Parquet)
        "variables": variables,
        "wind_direction_by_measurement_code": by_measurement,
        "seconds": t.seconds,
    }


def main(argv: list[str] | None = None) -> dict:
    p = argparse.ArgumentParser(description="Khảo sát mã QC / loại bản tin / nguồn của GHCNh thô bằng Spark")
    p.add_argument("--raw-root", required=True, help="ví dụ hdfs:///raw/ghcnh")
    p.add_argument("--year", required=True, type=int)
    p.add_argument("--format", required=True, choices=["psv", "parquet"])
    a = p.parse_args(argv)
    spark = get_spark("p3_code_survey")
    metrics = survey_codes(spark, a.raw_root, a.year, a.format)
    config = {"cluster": "single-node", "raw_root": a.raw_root, "year": a.year, "format": a.format,
              "spark_master": spark.sparkContext.master}
    path = write_result("p3_code_survey", config, metrics)
    print(f"đã ghi {path}")
    return metrics


if __name__ == "__main__":
    main()
