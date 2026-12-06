"""Code nhóm viết (không thuộc thuml). Job Spark tương ứng cho FR-SRV-4 và E8."""
from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, functions as F

from bdwf.mapreduce.station_year import (
    INPUT_COLUMNS, OUTPUT_COLUMNS, STATION_RE, TEMPERATURE_RE, TRIM_RE, YEAR_RE,
)
from bdwf.spark.rules import load_rules, qc_rule
from bdwf.spark.schema import read_raw
from bdwf.spark.session import get_spark


def spark_station_year_stats(spark: SparkSession, paths: str | list[str], rules: dict) -> DataFrame:
    """Tính thống kê trạm/năm. Dòng thiếu nhiệt độ vẫn được tính vào n_records."""
    clean = [F.regexp_replace(F.col(name), TRIM_RE, "") for name in INPUT_COLUMNS]
    station, year, temperature, quality = clean
    rows = (read_raw(spark, paths, "psv", check_psv_header=True)
            .select(station.alias("station"), year.alias("year"),
                    temperature.alias("_temperature_text"), F.coalesce(quality, F.lit("")).alias("_qc"))
            .where(F.col("station").rlike(STATION_RE) & F.col("year").rlike(YEAR_RE)))
    codes, empty_ok = qc_rule(rules)
    accepted = F.col("_qc").isin(codes + ([""] if empty_ok else []))
    temperature_value = F.expr("try_cast(_temperature_text AS DOUBLE)")
    valid = accepted & F.col("_temperature_text").rlike(TEMPERATURE_RE) & (F.abs(temperature_value) < float("inf"))
    stats = (rows.withColumn("_valid_temperature", F.when(valid, temperature_value))
             .groupBy("station", "year")
             .agg(F.count("*").alias("n_records"),
                  F.count("_valid_temperature").alias("n_temperature_valid"),
                  F.avg("_valid_temperature").alias("mean_temperature")))
    return (stats.withColumn("missing_ratio_temperature",
                             (F.col("n_records") - F.col("n_temperature_valid")) / F.col("n_records"))
            .select(*OUTPUT_COLUMNS))


def write_station_year_tsv(stats: DataFrame, out: str) -> None:
    """Ghi một part TSV theo thứ tự trạm/năm, để trống nhiệt độ trung bình thiếu."""
    fields = [F.coalesce(F.col(name).cast("string"), F.lit("")) for name in OUTPUT_COLUMNS]
    (stats.repartition(1).sortWithinPartitions("station", "year")
     .select(F.concat_ws("\t", *fields).alias("value")).write.text(out))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", action="append", required=True, help="đường dẫn PSV, có thể lặp")
    parser.add_argument("--out", required=True, help="thư mục TSV chưa tồn tại")
    parser.add_argument("--rules", default="config/ghcnh_rules.yaml")
    args = parser.parse_args(argv)
    spark = get_spark("bdwf-e8-station-year")
    try:
        write_station_year_tsv(spark_station_year_stats(spark, args.input, load_rules(args.rules)), args.out)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
