"""Code nhóm viết (không thuộc thuml).

Job dựng tập đặc trưng từ /curated/ghcnh (FR-PRO-2, FR-PRO-3). Bước lưới mặc định là 3 giờ. `--scope vn` dùng khoảng mặc định
2010-01-01 00:00 .. 2025-12-31 21:00; `global`/`region` bắt buộc `--start/--end` (độ phủ tính trên khoảng
này nên phải là giai đoạn đã ingest thật). Chạy:

    spark-submit --master spark://localhost:7077 --py-files /workspace/dist/bdwf.zip \
        /workspace/src/bdwf/spark/jobs/build_job.py --scope vn --curated hdfs:///curated/ghcnh \
        --out hdfs:///features/vn_3h
"""
from __future__ import annotations

import argparse
import statistics

from bdwf.common.results import write_result
from bdwf.common.splits import contiguous_splits
from bdwf.common.timing import Timer
from bdwf.spark.build_dataset import build_dataset
from bdwf.spark.rules import load_rules
from bdwf.spark.session import get_spark

VN_START, VN_END = "2010-01-01 00:00", "2025-12-31 21:00"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Dựng tập đặc trưng từ curated bằng Spark")
    p.add_argument("--scope", required=True, choices=["vn", "global", "region"])
    p.add_argument("--curated", required=True, help="ví dụ hdfs:///curated/ghcnh")
    p.add_argument("--out", required=True, help="ví dụ hdfs:///features/vn_3h")
    p.add_argument("--countries", help="mã nước phân tách bằng dấu phẩy; chỉ dùng với --scope region")
    p.add_argument("--start", help=f"UTC 'YYYY-MM-DD HH:MM'; mặc định (chỉ scope vn) {VN_START}")
    p.add_argument("--end", help=f"UTC 'YYYY-MM-DD HH:MM'; mặc định (chỉ scope vn) {VN_END}")
    p.add_argument("--train-end", help="Mốc cuối train (UTC), dùng cùng --val-end")
    p.add_argument("--val-end", help="Mốc cuối validation (UTC), test từ mốc tiếp theo đến --end")
    p.add_argument("--step-hours", type=int, choices=(1, 3), default=3, help="số giờ giữa hai mốc lưới")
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
    if (a.train_end is None) != (a.val_end is None):
        p.error("Cần truyền cả --train-end và --val-end để chia dữ liệu theo mốc riêng")
    a.splits = None
    if a.train_end is not None:
        try:
            a.splits = contiguous_splits(a.start, a.end, a.train_end, a.val_end, a.step_hours)
        except ValueError as exc:
            p.error(str(exc))
    return a


def main(argv: list[str] | None = None) -> dict:
    a = parse_args(argv)
    rules = load_rules(a.rules)
    spark = get_spark("p3_build")
    report: dict = {}
    with Timer() as t:
        meta = build_dataset(spark, a.curated, a.out, a.scope, rules, countries=a.countries, start=a.start,
                             end=a.end, step_hours=a.step_hours, min_coverage=a.min_coverage,
                             max_gap=a.max_gap, report=report, splits=a.splits)
    config = {"cluster": "single-node", "scope": a.scope, "curated": a.curated, "out": a.out,
              "countries": meta["countries"], "start": a.start, "end": a.end, "step_hours": a.step_hours,
              "min_coverage": a.min_coverage, "max_gap": a.max_gap, "rules": a.rules,
              "rules_version": rules.get("version"), "spark_master": spark.sparkContext.master,
              "splits": meta["splits"]}
    if not spark.sparkContext.master.startswith("local"):   # build trên cụm: nhãn cụm suy từ executor thật, không ghi cứng
        from bdwf.experiments.e1_formats import cluster_label, spark_node_config

        node_config = spark_node_config(spark)             # sau job: executor đã đăng ký
        config |= {"cluster": cluster_label(node_config["spark_master"], node_config["executors"]),
                   "executor_hosts": sorted({e["host"] for e in node_config["executors"]}),
                   "node_config": node_config}
    cov = {r["station"]: r for r in report["coverage"]}
    kept_cov = sorted(r["coverage"] for r in cov.values() if r["kept"])
    metrics = {"out_path": a.out, "rows_in": report["rows_in"], "rows_out": report["rows_out"],
               "n_stations_kept": len(meta["stations"]),
               "n_stations_dropped": sum(1 for v in cov.values() if not v["kept"]),
               "coverage_kept": {"min": kept_cov[0], "median": statistics.median(kept_cov), "max": kept_cov[-1]},
               "coverage": report["coverage"], "stations": meta["stations"], "n_steps": meta["n_steps"],
               "n_columns": len(meta["columns"]), "stats_fallback_stations": meta["stats_fallback_stations"],
               "seconds": t.seconds}
    path = write_result("p3_build", config, metrics)
    print(f"đã ghi {path}")
    return metrics


if __name__ == "__main__":
    main()
