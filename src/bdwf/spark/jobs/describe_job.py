"""Code nhóm viết (không thuộc thuml).

Job thống kê mô tả dataset (FR-PRO-4): hồ sơ dữ liệu thô của một năm, phân phối Δt giữa hai quan trắc
trên /curated, độ phủ đặc trưng theo trạm x kênh trên /features, và dung lượng các vùng trên HDFS. Ghi
`results/pipeline/profile/runs/*.json` (qua `write_result`) cùng `raw_profile.json`, `interval_profile.json`,
`feature_profile.csv` vào `--out-dir` (đường dẫn cục bộ, tính từ thư mục làm việc của driver; trong
container dùng `docker exec -w /workspace`). Đọc dữ liệu thô qua thư mục lá `year=YYYY`. Chạy:

    spark-submit --master spark://localhost:7077 --py-files /workspace/dist/bdwf.zip \
        /workspace/src/bdwf/spark/jobs/describe_job.py --year-raw 2023 \
        --curated hdfs:///curated/ghcnh --features hdfs:///features/vn_3h
"""
from __future__ import annotations

import argparse
import csv
import json
import subprocess
from pathlib import Path

from pyspark.sql import functions as F

from bdwf.common.results import write_result
from bdwf.common.timing import Timer
from bdwf.spark.describe import feature_profile, interval_profile, raw_profile
from bdwf.spark.rules import load_rules
from bdwf.spark.schema import read_raw
from bdwf.spark.session import get_spark

FEATURE_CSV_COLUMNS = ["station", "channel", "n_steps", "share_observed", "share_interpolated", "share_missing_long"]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Thống kê mô tả dataset GHCNh/Việt Nam bằng Spark")
    p.add_argument("--year-raw", type=int, required=True, help="năm dữ liệu thô để lập hồ sơ, ví dụ 2023")
    p.add_argument("--curated", required=True, help="ví dụ hdfs:///curated/ghcnh")
    p.add_argument("--features", required=True, help="ví dụ hdfs:///features/vn_3h")
    p.add_argument("--raw-root", default="hdfs:///raw/ghcnh", help="chứa psv/year=YYYY và parquet/year=YYYY")
    p.add_argument("--format", choices=["psv", "parquet"], default="parquet", help="định dạng đọc để lập hồ sơ thô")
    p.add_argument("--countries", default="VM", help="mã nước của curated dùng cho hồ sơ Δt, phân tách bằng dấu phẩy")
    p.add_argument("--rules", default="config/ghcnh_rules.yaml", help="tính từ thư mục làm việc của driver")
    p.add_argument("--out-dir", default="results/pipeline/profile", help="nơi ghi JSON/CSV nhỏ (cục bộ)")
    a = p.parse_args(argv)
    a.countries = [c.strip() for c in a.countries.split(",") if c.strip()]
    return a


def parse_du(text: str) -> tuple[int, int | None] | None:
    """Đọc dòng đầu của `hdfs dfs -du -s`: `<bytes> [<bytes_có_bản_sao>] <đường dẫn>`. Không đọc được thì None."""
    parts = text.split()
    if not parts or not parts[0].isdigit():
        return None
    second = int(parts[1]) if len(parts) >= 3 and parts[1].isdigit() else None
    return int(parts[0]), second


def hdfs_size(path: str) -> dict:
    """Dung lượng một vùng bằng `hdfs dfs -du -s`; lỗi thì ghi bytes = None kèm chuỗi lỗi, không dừng job."""
    out = {"path": path, "bytes": None, "bytes_with_replicas": None, "error": None}
    try:
        r = subprocess.run(["hdfs", "dfs", "-du", "-s", path], capture_output=True, text=True, timeout=120)
    except (OSError, subprocess.SubprocessError) as e:
        out["error"] = f"{type(e).__name__}: {e}"
        return out
    parsed = parse_du(r.stdout) if r.returncode == 0 else None
    if parsed is None:
        out["error"] = (r.stderr or r.stdout).strip()[:500] or f"hdfs dfs -du thoát với mã {r.returncode}"
    else:
        out["bytes"], out["bytes_with_replicas"] = parsed
    return out


def main(argv: list[str] | None = None) -> dict:
    a = parse_args(argv)
    rules = load_rules(a.rules)
    spark = get_spark("p3_describe")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    root = a.raw_root.rstrip("/")
    with Timer() as t:
        raw = read_raw(spark, f"{root}/{a.format}/year={a.year_raw}", a.format)
        raw_p = raw_profile(raw, rules)
        cur = spark.read.parquet(a.curated).where(F.col("country").isin(a.countries)).select("station", "ts_utc")
        interval_p = interval_profile(cur)
        feat = feature_profile(spark, a.features)
        sizes = {"raw_psv": hdfs_size(f"{root}/psv/year={a.year_raw}"),
                 "raw_parquet": hdfs_size(f"{root}/parquet/year={a.year_raw}"),
                 "curated": hdfs_size(a.curated), "features": hdfs_size(a.features)}

    out = Path(a.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "raw_profile.json").write_text(json.dumps(raw_p, ensure_ascii=False, indent=2), encoding="utf-8")
    (out / "interval_profile.json").write_text(json.dumps(interval_p, ensure_ascii=False, indent=2), encoding="utf-8")
    with (out / "feature_profile.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FEATURE_CSV_COLUMNS)
        w.writeheader()
        w.writerows(feat)

    config = {"cluster": "single-node", "year_raw": a.year_raw, "raw_root": a.raw_root, "format": a.format,
              "curated": a.curated, "features": a.features, "countries": a.countries, "rules": a.rules,
              "rules_version": rules.get("version"), "out_dir": a.out_dir, "spark_master": spark.sparkContext.master}
    metrics = {"raw_profile": raw_p, "interval_profile": interval_p, "n_feature_rows": len(feat),
               "feature_profile_csv": str(out / "feature_profile.csv"), "sizes": sizes, "seconds": t.seconds}
    path = write_result("p3_describe", config, metrics)
    print(f"đã ghi {path}")
    return metrics


if __name__ == "__main__":
    main()
