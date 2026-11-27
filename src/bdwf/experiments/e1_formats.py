"""Code nhóm viết (không thuộc thuml).

E1: so sánh PSV và Parquet gốc của NOAA GHCNh trên cùng tập trạm/năm: dung lượng trên HDFS, thời gian đọc toàn bộ
và thời gian một truy vấn lọc (E1). Chạy trong container có Spark (cụm 3 node), ví dụ:

    python -m bdwf.experiments.e1_formats --psv-manifest results/manifests/ladder_1_node-1.csv ... \\
        --parquet-manifest results/manifests/e1_parquet_1_node-1.csv ... --network-json results/E1/network.json

Chỉ truyền DANH SÁCH FILE (từ manifest), không truyền thư mục `year=YYYY` vì thư mục đó chứa cả dữ liệu thang E2/E3.
Pyspark và `bdwf.spark` import trễ để phần còn lại (manifest, bảng tóm tắt) chạy được không cần Spark.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

from bdwf.common.results import write_result
from bdwf.common.timing import Timer
from bdwf.experiments.runner import run_repeated
from bdwf.ingest.manifest import read_manifest

SUMMARY_COLUMNS = ["result_file", "timestamp_utc", "git_commit", "git_dirty", "metric",
                   "first_run", "mean", "std", "n_measured"]
ORDER = ["full_read psv", "full_read parquet", "filter_query psv", "filter_query parquet"]
MEASUREMENT = (
    "bytes = tổng FileSystem.getContentSummary(path).getLength() trên danh sách file (giá trị `hdfs dfs -du`, "
    "không tính nhân bản), không đo thời gian. full_read = read_raw rồi MỘT action agg(count(*), "
    "sum(xxhash64(mọi cột dữ liệu trừ source_file))) để ép giải mã mọi cột ở cả hai định dạng (count() trần "
    "thì Parquet trả lời bằng metadata). filter_query = select STATION, DATE, temperature where STATION bắt đầu "
    "bằng tiền tố, MỘT action agg(count(*), count(temperature), sum(cast(temperature as double))). Chỉ thời gian "
    "của action được tính (liệt kê file và đọc header/footer của read_raw nằm ngoài). Không collect dữ liệu."
)


def hadoop_bytes(spark, paths: str | list[str]) -> int:
    """Tổng dung lượng (byte) các đường dẫn bằng `getContentSummary` của Hadoop: chạy được trên file:// (test)
    và hdfs:// (cụm). Đường dẫn không scheme dùng fs.defaultFS của phiên Spark."""
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    total = 0
    for p in ([paths] if isinstance(paths, str) else paths):
        path = jvm.org.apache.hadoop.fs.Path(p)
        total += path.getFileSystem(conf).getContentSummary(path).getLength()
    return int(total)


def e1_run(spark, psv_path: str | list[str], parquet_path: str | list[str], station_prefix: str = "VM") -> dict:
    """Một lần đo E1. Thứ tự cố định: PSV đọc toàn bộ, Parquet đọc toàn bộ, PSV lọc, Parquet lọc (xem `ORDER`).

    Trả về bytes_*, full_read_s_*, filter_query_s_*, n_rows_* (đếm ở lần đọc toàn bộ), cùng kết quả truy vấn lọc để
    đối chiếu hai định dạng: filter_n_rows_*, filter_n_temp_* (số dòng temperature khác null),
    filter_temp_sum_* (tổng temperature ép double). Chỉ một dòng tổng hợp mỗi action được gom về driver.
    """
    from pyspark.sql import functions as F

    from bdwf.spark.schema import read_raw

    out: dict = {"bytes_psv": hadoop_bytes(spark, psv_path), "bytes_parquet": hadoop_bytes(spark, parquet_path)}
    dfs = {"psv": read_raw(spark, psv_path, "psv"), "parquet": read_raw(spark, parquet_path, "parquet")}

    def full(df):
        cols = [F.col(f"`{c}`") for c in df.columns if c != "source_file"]
        # ép decimal để sum không tràn long (Spark ANSI báo lỗi khi tràn)
        return df.agg(F.count(F.lit(1)).alias("n"), F.sum(F.xxhash64(*cols).cast("decimal(38,0)")).alias("h"))

    def filt(df):
        sel = df.select("STATION", "DATE", "temperature").where(F.col("STATION").startswith(station_prefix))
        return sel.agg(F.count(F.lit(1)).alias("n"), F.count("temperature").alias("n_temp"),
                       F.sum(F.col("temperature").cast("double")).alias("temp_sum"))

    for fmt in ("psv", "parquet"):
        with Timer() as t:
            row = full(dfs[fmt]).first()
        out[f"full_read_s_{fmt}"], out[f"n_rows_{fmt}"] = t.seconds, int(row["n"])
    for fmt in ("psv", "parquet"):
        with Timer() as t:
            row = filt(dfs[fmt]).first()
        out[f"filter_query_s_{fmt}"] = t.seconds
        out[f"filter_n_rows_{fmt}"], out[f"filter_n_temp_{fmt}"] = int(row["n"]), int(row["n_temp"])
        out[f"filter_temp_sum_{fmt}"] = float(row["temp_sum"] or 0.0)
    return out


def paths_from_manifests(manifests: list[Path], root: str = "hdfs://") -> tuple[list[str], int]:
    """Cột `hdfs_path` của các manifest -> (đường dẫn đầy đủ `root + hdfs_path`, tổng `size_bytes` của manifest).
    Key trùng giữa các manifest chỉ tính một lần (giữ thứ tự xuất hiện). Tổng size dùng để đối chiếu với `hadoop_bytes`."""
    paths: list[str] = []
    seen: set[str] = set()
    size = 0
    for m in manifests:
        with open(m, encoding="utf-8", newline="") as fh:
            for r in csv.DictReader(fh):
                if r["key"] not in seen:
                    seen.add(r["key"])
                    paths.append(root + r["hdfs_path"])
                    size += int(r["size_bytes"])
    return paths, size


def stations_from_manifests(manifests: list[Path]) -> set[str]:
    return {f.station for m in manifests for f in read_manifest(m)}


def summary_rows(records: list[tuple[str, dict]]) -> list[dict]:
    """[(tên file JSON, nội dung)] -> một dòng mỗi (file, metric) từ `metrics.summary` (first_run, mean, std, n_measured)."""
    rows = []
    for name, rec in records:
        for metric, s in rec.get("metrics", {}).get("summary", {}).items():
            rows.append({"result_file": name, "timestamp_utc": rec.get("timestamp_utc"),
                         "git_commit": rec.get("git_commit"), "git_dirty": rec.get("git_dirty"), "metric": metric,
                         "first_run": s["first_run"], "mean": s["mean"], "std": s["std"], "n_measured": s["n_measured"]})
    return rows


def write_summary_csv(results_dir: str | Path = "results") -> Path:
    """Dựng lại `<results_dir>/E1/summary.csv` từ mọi `<results_dir>/E1/*.json` (sắp theo tên file)."""
    d = Path(results_dir) / "E1"
    records = [(p.name, json.loads(p.read_text(encoding="utf-8"))) for p in sorted(d.glob("*.json"))]
    out = d / "summary.csv"
    with open(out, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=SUMMARY_COLUMNS)
        w.writeheader()
        w.writerows(summary_rows(records))
    return out


def main(argv: list[str] | None = None) -> dict:
    ap = argparse.ArgumentParser(description="E1: PSV vs Parquet (dung lượng, đọc toàn bộ, truy vấn lọc)")
    ap.add_argument("--psv-manifest", action="append", required=True, type=Path, metavar="CSV")
    ap.add_argument("--parquet-manifest", action="append", required=True, type=Path, metavar="CSV")
    ap.add_argument("--station-prefix", default="VM")
    ap.add_argument("--n-measured", type=int, default=3, help="số lần đo sau lần đầu (>= 3)")
    ap.add_argument("--network-json", type=Path, help="output của infra/scripts/check-network.ps1, nhúng nguyên vào config")
    ap.add_argument("--out-dir", type=Path, default=Path("results"))
    a = ap.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")

    try:
        psv_paths, psv_manifest_bytes = paths_from_manifests(a.psv_manifest)
        pq_paths, pq_manifest_bytes = paths_from_manifests(a.parquet_manifest)
        psv_st, pq_st = stations_from_manifests(a.psv_manifest), stations_from_manifests(a.parquet_manifest)
        network = json.loads(a.network_json.read_text(encoding="utf-8")) if a.network_json else None
    except (OSError, KeyError, ValueError) as e:
        ap.error(f"không đọc được manifest/network-json: {e!r}")
    if psv_st != pq_st:
        ap.error(f"tập trạm hai định dạng khác nhau, sửa manifest rồi đo lại. Chỉ có PSV: {sorted(psv_st - pq_st)}; "
                 f"chỉ có Parquet: {sorted(pq_st - psv_st)}")
    if a.n_measured < 3:
        ap.error("--n-measured phải >= 3")

    from bdwf.spark.session import get_spark

    spark = get_spark("e1_formats")
    result = run_repeated(lambda: e1_run(spark, psv_paths, pq_paths, a.station_prefix), a.n_measured)

    first = result["first_run"]["metrics"]
    cross = {}
    for fmt, expected in (("psv", psv_manifest_bytes), ("parquet", pq_manifest_bytes)):
        cross[fmt] = {"manifest_bytes": expected, "measured_bytes": first[f"bytes_{fmt}"],
                      "match": expected == first[f"bytes_{fmt}"]}
        if not cross[fmt]["match"]:
            print(f"CẢNH BÁO: {fmt} tổng size manifest {expected} khác dung lượng đo {first[f'bytes_{fmt}']}")
    config = {
        "cluster": "3-node-tailscale", "spark_master": spark.sparkContext.master,
        "n_files_psv": len(psv_paths), "n_files_parquet": len(pq_paths),
        "stations_equal": True, "n_stations": len(psv_st), "station_prefix": a.station_prefix,
        "n_measured": a.n_measured, "psv_manifests": [str(m) for m in a.psv_manifest],
        "parquet_manifests": [str(m) for m in a.parquet_manifest],
        "order_within_run": ORDER, "measurement": MEASUREMENT, "network": network,
    }
    path = write_result("E1", config, {**result, "bytes_crosscheck": cross}, out_dir=a.out_dir)
    print(f"đã ghi {path}")
    print(f"đã dựng {write_summary_csv(a.out_dir)}")
    return result


if __name__ == "__main__":
    main()
