"""Code nhóm viết (không thuộc thuml).

Job đọc thử dữ liệu thô GHCNh trong HDFS: đếm dòng, cột, trạm, dòng mỗi trạm và ghi file kết quả
(FR-INF-1, chuẩn bị FR-PRO-1). Chạy:

    spark-submit --master spark://localhost:7077 --py-files dist/bdwf.zip \
        src/bdwf/spark/jobs/read_check.py --raw-root hdfs:///raw/ghcnh --year 2023 --format parquet
"""
from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from bdwf.common.results import write_result
from bdwf.common.timing import Timer
from bdwf.spark.schema import read_raw
from bdwf.spark.session import get_spark


def read_check(spark: SparkSession, raw_root: str, year: int, fmt: str) -> dict:
    """Trả về {"n_rows", "n_cols", "n_stations", "rows_per_station": {station: n}, "seconds"}.

    Chỉ một bước gom về driver: kết quả `groupBy("STATION").count()` (một dòng mỗi trạm). Không
    gom dòng dữ liệu. `n_cols` tính cả cột `source_file` (PSV: số cột header + 1).
    """
    df = read_raw(spark, f"{raw_root}/{fmt}/year={year}", fmt)
    with Timer() as t:
        rows_per_station = {r["STATION"]: r["count"] for r in df.groupBy("STATION").count().collect()}
    return {
        "n_rows": sum(rows_per_station.values()),
        "n_cols": len(df.columns),
        "n_stations": len(rows_per_station),
        "rows_per_station": rows_per_station,
        "seconds": t.seconds,
    }


def main(argv: list[str] | None = None) -> dict:
    p = argparse.ArgumentParser(description="Đọc thử dữ liệu thô GHCNh bằng Spark")
    p.add_argument("--raw-root", required=True, help="ví dụ hdfs:///raw/ghcnh")
    p.add_argument("--year", required=True, type=int)
    p.add_argument("--format", required=True, choices=["psv", "parquet"])
    a = p.parse_args(argv)
    spark = get_spark("p2_read_check")
    metrics = read_check(spark, a.raw_root, a.year, a.format)
    config = {"cluster": "single-node", "raw_root": a.raw_root, "year": a.year, "format": a.format,
              "spark_master": spark.sparkContext.master}
    path = write_result("p2_read_check", config, metrics)
    print(f"đã ghi {path}")
    return metrics


if __name__ == "__main__":
    main()
