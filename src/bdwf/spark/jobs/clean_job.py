"""Code nhóm viết (không thuộc thuml).

Job làm sạch /raw/ghcnh -> /curated/ghcnh, xử lý từng năm một (FR-PRO-1). Mỗi năm đọc thư mục lá
`<raw>/year=YYYY` (không đọc gốc `<raw>`, tránh Spark suy ra thêm cột `year` trùng cột `Year` của
PSV), lọc theo mã nước, `clean`, rồi ghi `partitionBy("country", "year")` ở chế độ ghi đè động nên
chạy lại một năm không xóa các năm khác. Chạy (định dạng suy từ thành phần cuối của `--raw`, hoặc
đặt `--format`):

    spark-submit --master spark://localhost:7077 --py-files /workspace/dist/bdwf.zip \
        /workspace/src/bdwf/spark/jobs/clean_job.py --raw hdfs:///raw/ghcnh/parquet --years 2010-2025 \
        --countries VM --out hdfs:///curated/ghcnh
"""
from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bdwf.common.results import write_result
from bdwf.common.timing import Timer
from bdwf.ingest.noaa import parse_years
from bdwf.spark.clean import clean
from bdwf.spark.rules import load_rules
from bdwf.spark.schema import read_raw
from bdwf.spark.session import get_spark


def _exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def clean_year(spark: SparkSession, raw_dir: str, fmt: str, year: int, countries: list[str],
               out: str, rules: dict) -> dict:
    """Làm sạch một thư mục năm và ghi vào `out`. Chỉ gom về driver các số đếm nhỏ.

    Trả về {rows_in, n_stations_raw, rows_out, n_stations_out, rows_out_of_year, seconds}.
    `rows_in`/`n_stations_raw` đếm trên dữ liệu thô sau khi lọc nước (n_stations_raw đếm giá trị
    `STATION`, không đếm file). Năm của curated suy từ `ts_utc`; dòng có năm khác `year` của thư mục
    bị bỏ (đếm ở `rows_out_of_year`) để phân vùng năm khác không bị ghi đè nhầm.
    """
    with Timer() as t:
        raw = read_raw(spark, raw_dir, fmt).where(F.substring("STATION", 1, 2).isin(countries))
        raw_stats = raw.agg(F.count(F.lit(1)).alias("n"), F.countDistinct("STATION").alias("s")).first()
        cleaned = clean(raw, rules).cache()
        try:
            stats = cleaned.agg(
                F.sum((F.col("year") == year).cast("int")).alias("n_in"),
                F.sum((F.col("year") != year).cast("int")).alias("n_off"),
                F.countDistinct(F.when(F.col("year") == year, F.col("station"))).alias("s")).first()
            cleaned.where(F.col("year") == year).write.mode("overwrite").partitionBy("country", "year").parquet(out)
        finally:
            cleaned.unpersist()
    return {"rows_in": raw_stats["n"], "n_stations_raw": raw_stats["s"],
            "rows_out": stats["n_in"] or 0, "n_stations_out": stats["s"],
            "rows_out_of_year": stats["n_off"] or 0, "seconds": t.seconds}


def run(spark: SparkSession, raw: str, fmt: str, years: list[int], countries: list[str], out: str,
        rules: dict) -> dict:
    """Làm sạch lần lượt từng năm. Năm thiếu thư mục lá được ghi vào `missing_years`, không dừng job."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")                  # DATE là UTC, mốc không được lệch
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    per_year: dict[int, dict] = {}
    missing: list[int] = []
    for year in years:
        raw_dir = f"{raw.rstrip('/')}/year={year}"
        if not _exists(spark, raw_dir):
            missing.append(year)
            continue
        per_year[year] = clean_year(spark, raw_dir, fmt, year, countries, out, rules)
    return {"per_year": per_year, "missing_years": missing,
            "totals": {"rows_in": sum(m["rows_in"] for m in per_year.values()),
                       "rows_out": sum(m["rows_out"] for m in per_year.values())}}


def main(argv: list[str] | None = None) -> dict:
    p = argparse.ArgumentParser(description="Làm sạch GHCNh thô -> curated bằng Spark")
    p.add_argument("--raw", required=True, help="gốc dữ liệu thô theo định dạng, ví dụ hdfs:///raw/ghcnh/parquet")
    p.add_argument("--years", required=True, help="2023 | 2010-2025 | 2019,2023")
    p.add_argument("--countries", required=True, help="mã nước 2 ký tự, phân tách bằng dấu phẩy, ví dụ VM")
    p.add_argument("--out", required=True, help="ví dụ hdfs:///curated/ghcnh")
    p.add_argument("--format", choices=["psv", "parquet"], help="mặc định: thành phần cuối của --raw")
    p.add_argument("--rules", default="config/ghcnh_rules.yaml", help="tính từ thư mục làm việc của driver")
    a = p.parse_args(argv)
    fmt = a.format or a.raw.rstrip("/").rsplit("/", 1)[-1]
    if fmt not in ("psv", "parquet"):
        p.error(f"không suy ra được định dạng từ --raw {a.raw!r}; hãy đặt --format")
    years = parse_years(a.years)
    countries = [c.strip() for c in a.countries.split(",") if c.strip()]
    rules = load_rules(a.rules)
    spark = get_spark("p3_clean")
    metrics = run(spark, a.raw, fmt, years, countries, a.out, rules)
    config = {"cluster": "single-node", "raw": a.raw, "format": fmt, "years": years, "countries": countries,
              "out": a.out, "rules": a.rules, "rules_version": rules.get("version"),
              "spark_master": spark.sparkContext.master}
    path = write_result("p3_clean", config, metrics)
    print(f"đã ghi {path}")
    return metrics


if __name__ == "__main__":
    main()
