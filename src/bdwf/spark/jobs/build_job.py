"""Code nhóm viết (không thuộc thuml).

Job dựng tập đặc trưng 3 giờ từ /curated/ghcnh (FR-PRO-2, FR-PRO-3). `--scope vn` dùng khoảng mặc định
2010-01-01 00:00 .. 2025-12-31 21:00; `global`/`region` bắt buộc `--start/--end` (độ phủ tính trên khoảng
này nên phải là giai đoạn đã ingest thật). Chạy:

    spark-submit --master spark://localhost:7077 --py-files /workspace/dist/bdwf.zip \
        /workspace/src/bdwf/spark/jobs/build_job.py --scope vn --curated hdfs:///curated/ghcnh \
        --out hdfs:///features/vn_3h
"""
from __future__ import annotations

import argparse
import json
import statistics

from bdwf.common.results import write_result
from bdwf.common.timing import Timer
from bdwf.spark.build_dataset import build_dataset
from bdwf.spark.rules import load_rules
from bdwf.spark.session import get_spark

VN_START, VN_END = "2010-01-01 00:00", "2025-12-31 21:00"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Dựng tập đặc trưng 3 giờ từ curated bằng Spark")
    p.add_argument("--scope", required=True, choices=["vn", "global", "region"])
    p.add_argument("--curated", required=True, help="ví dụ hdfs:///curated/ghcnh")
    p.add_argument("--out", required=True, help="ví dụ hdfs:///features/vn_3h")
    p.add_argument("--countries", help="mã nước phân tách bằng dấu phẩy; chỉ dùng với --scope region")
    p.add_argument("--start", help=f"UTC 'YYYY-MM-DD HH:MM'; mặc định (chỉ scope vn) {VN_START}")
    p.add_argument("--end", help=f"UTC 'YYYY-MM-DD HH:MM'; mặc định (chỉ scope vn) {VN_END}")
    p.add_argument("--min-coverage", type=float, default=0.8)
    p.add_argument("--max-gap", type=int, default=2)
    p.add_argument("--rules", default="config/ghcnh_rules.yaml", help="tính từ thư mục làm việc của driver")
    a = p.parse_args(argv)
    if a.scope == "vn":
        a.start, a.end = a.start or VN_START, a.end or VN_END
    elif not (a.start and a.end):
        p.error(f"--scope {a.scope} bắt buộc có --start và --end")
    a.countries = [c.strip() for c in a.countries.split(",") if c.strip()] if a.countries else None
    if a.scope == "region" and not a.countries:
        p.error("--scope region bắt buộc có --countries")
    return a


def main(argv: list[str] | None = None) -> dict:
    a = parse_args(argv)
    rules = load_rules(a.rules)
    spark = get_spark("p3_build")
    with Timer() as t:
        meta = build_dataset(spark, a.curated, a.out, a.scope, rules, countries=a.countries, start=a.start,
                             end=a.end, min_coverage=a.min_coverage, max_gap=a.max_gap)
    config = {"cluster": "single-node", "scope": a.scope, "curated": a.curated, "out": a.out,
              "countries": meta["countries"], "start": a.start, "end": a.end,
              "min_coverage": a.min_coverage, "max_gap": a.max_gap, "rules": a.rules,
              "rules_version": rules.get("version"), "spark_master": spark.sparkContext.master}
    # coverage.json (một file nhỏ, mọi trạm kể cả trạm bị loại) đọc lại bằng Spark để chạy được cả với hdfs://.
    cov = json.loads(spark.read.text(f"{a.out.rstrip('/')}/coverage.json", wholetext=True).first()["value"])
    kept_cov = sorted(v["coverage"] for v in cov.values() if v["kept"])
    metrics = {"out_path": a.out, "n_stations_kept": len(meta["stations"]),
               "n_stations_dropped": sum(1 for v in cov.values() if not v["kept"]),
               "coverage_kept": {"min": kept_cov[0], "median": statistics.median(kept_cov), "max": kept_cov[-1]},
               "coverage": cov, "stations": meta["stations"], "n_steps": meta["n_steps"],
               "n_columns": len(meta["columns"]), "stats_fallback_stations": meta["stats_fallback_stations"],
               "seconds": t.seconds}
    path = write_result("p3_build", config, metrics)
    print(f"đã ghi {path}")
    return metrics


if __name__ == "__main__":
    main()
