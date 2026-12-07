"""Code nhóm viết (không thuộc thuml).

Job làm sạch /raw/ghcnh -> /curated/ghcnh, xử lý từng năm một (FR-PRO-1). Mỗi năm đọc thư mục lá
`<raw>/year=YYYY` (không đọc gốc `<raw>`, tránh Spark suy ra thêm cột `year` trùng cột `Year` của
PSV), lọc theo mã nước, `clean`, rồi ghi `partitionBy("country", "year")` ở chế độ ghi đè động nên
chạy lại một năm không xóa các năm khác. Chạy (định dạng suy từ thành phần cuối của `--raw`, hoặc
đặt `--format`):

    spark-submit --master spark://localhost:7077 --py-files /workspace/dist/bdwf.zip \
        /workspace/src/bdwf/spark/jobs/clean_job.py --raw hdfs:///raw/ghcnh/parquet --years 2010-2025 \
        --countries VM --out hdfs:///curated/ghcnh

Tập con toàn cầu cho E5 (FR-SRV-2, G6): `--level N` đọc đúng các file PSV của mức thang E2 (`ladder_N_node-*.csv`,
một năm duy nhất, đóng gói một-file-một-partition) thay cho thư mục năm; `--countries ALL` không lọc nước. Hai
chế độ này BẮT BUỘC ghi ra gốc riêng (vd. `hdfs:///curated/ghcnh_global2023`): ghi đè động vào
`/curated/ghcnh` sẽ thay `country=VM/year=2023` đang nuôi `/features/vn_3h`, nên `--out` kết thúc bằng
`/curated/ghcnh` bị từ chối trước khi tạo phiên Spark.

`--manifest-in` đọc đúng các file đã ingest theo từng năm, dùng cho tập con X3. Ghi kết quả vào gốc curated riêng.
"""
from __future__ import annotations

import argparse
import csv
import re
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bdwf.common.results import write_result
from bdwf.common.timing import Timer
from bdwf.ingest.noaa import parse_key, parse_years
from bdwf.spark.clean import clean
from bdwf.spark.rules import load_rules
from bdwf.spark.schema import read_raw
from bdwf.spark.session import get_spark


def _exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def clean_year(spark: SparkSession, raw_dir: str | list[str], fmt: str, year: int, countries: list[str] | None,
               out: str, rules: dict) -> dict:
    """Làm sạch một thư mục năm và ghi vào `out`. Chỉ gom về driver các số đếm nhỏ.

    Trả về {rows_in, n_stations_raw, rows_out, n_stations_out, rows_out_of_year, seconds}.
    `raw_dir`: thư mục năm hoặc danh sách file (mức thang E2); `countries` None = không lọc nước.
    `rows_in`/`n_stations_raw` đếm trên dữ liệu thô sau khi lọc nước (n_stations_raw đếm giá trị
    `STATION`, không đếm file). Năm của curated suy từ `ts_utc`; dòng có năm khác `year` của thư mục
    bị bỏ (đếm ở `rows_out_of_year`) để phân vùng năm khác không bị ghi đè nhầm.
    """
    with Timer() as t:
        raw = read_raw(spark, raw_dir, fmt)
        if countries is not None:
            raw = raw.where(F.substring("STATION", 1, 2).isin(countries))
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


def run(spark: SparkSession, raw: str | None, fmt: str, years: list[int], countries: list[str] | None, out: str,
        rules: dict, files: list[str] | None = None, *, manifest_files: dict[int, list[str]] | None = None) -> dict:
    """Làm sạch lần lượt từng năm. Năm thiếu thư mục lá được ghi vào `missing_years`, không dừng job.

    `files` (đường dẫn file của một mức thang E2): đọc đúng các file này cho năm duy nhất trong `years`, bỏ qua
    `raw` và không kiểm thư mục năm. `manifest_files` chọn danh sách file đã ingest cho từng năm.
    """
    spark.conf.set("spark.sql.session.timeZone", "UTC")                  # DATE là UTC, mốc không được lệch
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    per_year: dict[int, dict] = {}
    missing: list[int] = []
    if files is not None:
        (year,) = years
        manifest_files = {year: files}
    for year in years:
        if manifest_files is None:
            source = f"{raw.rstrip('/')}/year={year}"
            if not _exists(spark, source):
                missing.append(year)
                continue
        else:
            source = manifest_files[year]
        per_year[year] = clean_year(spark, source, fmt, year, countries, out, rules)
    return {"per_year": per_year, "missing_years": missing,
            "totals": {"rows_in": sum(m["rows_in"] for m in per_year.values()),
                       "rows_out": sum(m["rows_out"] for m in per_year.values())}}


def _is_shared_curated_root(out: str) -> bool:
    """`--out` trỏ vào gốc curated dùng chung (`.../curated/ghcnh`, có thể có `/` cuối hoặc `//` thừa)."""
    return re.sub(r"/{2,}", "/", out.strip()).rstrip("/").endswith("/curated/ghcnh")


def _manifest_files(path: Path, years: list[int], fmt: str) -> dict[int, list[str]]:
    paths: dict[int, list[str]] = {year: [] for year in years}
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if not {"key", "hdfs_path", "status"}.issubset(reader.fieldnames or []):
            raise ValueError(f"Manifest {path} cần các cột key, hdfs_path, status")
        for row in reader:
            entry = parse_key(row["key"] or "", 0)
            if entry.year not in paths:
                continue
            if row["status"] not in {"downloaded", "skipped"}:
                raise ValueError(f"Manifest {path}: {entry.key} có trạng thái {row['status']!r}")
            hdfs_path = (row["hdfs_path"] or "").strip()
            if entry.fmt != fmt or hdfs_path.rsplit("/", 1)[-1] != entry.key.rsplit("/", 1)[-1]:
                raise ValueError(f"Manifest {path}: {entry.key} không khớp --format {fmt} hoặc hdfs_path")
            paths[entry.year].append(hdfs_path)
    missing = [str(year) for year, files in paths.items() if not files]
    if missing:
        raise ValueError(f"Manifest {path} thiếu tệp đã ingest cho năm {', '.join(missing)}")
    return {year: list(dict.fromkeys(files)) for year, files in paths.items()}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Làm sạch GHCNh thô -> curated bằng Spark")
    p.add_argument("--raw", help="gốc dữ liệu thô theo định dạng, ví dụ hdfs:///raw/ghcnh/parquet (bắt buộc khi không có --level)")
    p.add_argument("--years", required=True, help="2023 | 2010-2025 | 2019,2023")
    p.add_argument("--countries", required=True,
                   help="mã nước 2 ký tự, phân tách bằng dấu phẩy, ví dụ VM; ALL = không lọc nước")
    p.add_argument("--out", required=True, help="ví dụ hdfs:///curated/ghcnh; với ALL/--level: hdfs:///curated/ghcnh_global2023")
    p.add_argument("--format", choices=["psv", "parquet"], help="mặc định: thành phần cuối của --raw")
    p.add_argument("--level", type=int, help="mức thang E2 (1/5/20/80): đọc file của manifest thay cho thư mục năm; "
                                             "chỉ một năm, định dạng psv")
    p.add_argument("--manifest-in", type=Path, help="manifest sau ingest để chọn file theo năm, mặc định Parquet")
    p.add_argument("--manifests-dir", default="results/cluster/manifests", help="chứa ladder_<level>_node-*.csv (chỉ với --level)")
    p.add_argument("--rules", default="config/ghcnh_rules.yaml", help="tính từ thư mục làm việc của driver")
    a = p.parse_args(argv)
    names = [c.strip() for c in a.countries.split(",") if c.strip()]
    if "ALL" in names and names != ["ALL"]:
        p.error("--countries ALL không đi cùng mã nước khác")
    a.countries = None if names == ["ALL"] else names
    if a.manifest_in is not None:
        if a.raw is not None or a.level is not None:
            p.error("--manifest-in không dùng cùng --raw hoặc --level")
        a.format = a.format or "parquet"
    elif a.level is None:
        if not a.raw:
            p.error("thiếu --raw (hoặc dùng --level hay --manifest-in)")
        a.format = a.format or a.raw.rstrip("/").rsplit("/", 1)[-1]
        if a.format not in ("psv", "parquet"):
            p.error(f"không suy ra được định dạng từ --raw {a.raw!r}; hãy đặt --format")
    else:
        if a.format not in (None, "psv"):
            p.error("--level chỉ có file PSV (thang E2); bỏ --format hoặc đặt psv")
        a.format = "psv"
    a.years = parse_years(a.years)
    if a.level is not None and len(a.years) != 1:
        p.error(f"--level cần đúng một năm trong --years, nhận {a.years}")
    if (a.countries is None or a.level is not None or a.manifest_in is not None) and _is_shared_curated_root(a.out):
        p.error(f"--out {a.out!r} là gốc curated dùng chung: ghi đè động sẽ thay country=VM/year=2023 của "
                "/features/vn_3h. Với --countries ALL, --level hoặc --manifest-in hãy ghi ra gốc curated riêng")
    return a


def main(argv: list[str] | None = None) -> dict:
    a = parse_args(argv)
    rules = load_rules(a.rules)
    files, extra = None, {}
    manifest_files = None
    if a.level is not None:
        from bdwf.experiments.e2_job import apply_packing, level_files        # chỉ đường --level cần (kéo theo psutil)

        lf = level_files(a.level, a.manifests_dir)
        files = [f.hdfs_path for f in lf]                  # đường dẫn trần: fs.defaultFS của phiên quyết định HDFS hay cục bộ
        extra = {"level": a.level, "n_files": len(lf), "total_bytes": sum(f.size_bytes for f in lf),
                 "manifests_dir": str(a.manifests_dir), "packing": "one-file"}
    elif a.manifest_in is not None:
        try:
            manifest_files = _manifest_files(a.manifest_in, a.years, a.format)
        except (OSError, ValueError, csv.Error) as exc:
            raise SystemExit(f"Lỗi --manifest-in: {exc}") from exc
        extra = {"manifest_in": str(a.manifest_in), "n_files": sum(map(len, manifest_files.values()))}
    spark = get_spark("p3_clean")
    if files is not None:
        apply_packing(spark, "one-file")                   # nhiều file PSV nhỏ: gói mặc định làm hỏng locality (Phase 5)
    metrics = run(spark, a.raw, a.format, a.years, a.countries, a.out, rules, files, manifest_files=manifest_files)
    config = {"cluster": "single-node", "raw": a.raw, "format": a.format, "years": a.years,
              "countries": a.countries if a.countries is not None else "ALL",
              "out": a.out, "rules": a.rules, "rules_version": rules.get("version"),
              "spark_master": spark.sparkContext.master, **extra}
    manifest_on_cluster = manifest_files is not None and not config["spark_master"].startswith("local")
    if a.level is not None or a.countries is None or manifest_on_cluster:
        from bdwf.experiments.e1_formats import cluster_label, spark_node_config

        node_config = spark_node_config(spark)             # sau job: executor đã đăng ký
        config |= {"cluster": cluster_label(node_config["spark_master"], node_config["executors"]),
                   "executor_hosts": sorted({e["host"] for e in node_config["executors"]}),
                   "node_config": node_config}
    path = write_result("p3_clean", config, metrics)
    print(f"đã ghi {path}")
    return metrics


if __name__ == "__main__":
    main()
