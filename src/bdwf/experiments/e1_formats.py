"""Code nhóm viết (không thuộc thuml).

E1: so sánh PSV và Parquet gốc của NOAA GHCNh trên cùng tập trạm/năm: dung lượng trên HDFS, thời gian đọc toàn bộ
và thời gian một truy vấn lọc (E1). Chạy trong container có Spark (cụm 3 node), ví dụ:

    python -m bdwf.experiments.e1_formats --psv-manifest results/cluster/manifests/ladder_1_node-1.csv ... \\
        --parquet-manifest results/cluster/manifests/e1_parquet_1_node-1.csv ... --network-json results/benchmarks/E1/network.json

Chỉ truyền DANH SÁCH FILE (từ manifest), không truyền thư mục `year=YYYY` vì thư mục đó chứa cả dữ liệu thang E2/E3.
Pyspark và `bdwf.spark` import trễ để phần còn lại (manifest, bảng tóm tắt) chạy được không cần Spark.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

from bdwf.common.results import result_directory, result_files, write_result
from bdwf.common.timing import Timer
from bdwf.experiments.runner import run_repeated
from bdwf.ingest.manifest import read_manifest

SUMMARY_COLUMNS = ["result_file", "timestamp_utc", "git_commit", "git_dirty", "metric",
                   "first_run", "mean", "std", "n_measured"]
ORDER = ["full_read psv", "full_read parquet", "filter_query psv", "filter_query parquet"]
MEASUREMENT = (
    "bytes = tổng FileSystem.getContentSummary(path).getLength() trên danh sách file (giá trị `hdfs dfs -du`, "
    "không tính nhân bản), không đo thời gian. full_read = read_raw rồi MỘT action agg(count(*), "
    "bit_xor(xxhash64(mọi cột dữ liệu trừ source_file))) để ép giải mã mọi cột ở cả hai định dạng (count() trần "
    "thì Parquet trả lời bằng metadata). filter_query = select STATION, DATE, temperature where STATION bắt đầu "
    "bằng tiền tố, MỘT action agg(count(*), count(DATE), count(temperature), sum(cast(temperature as double))); "
    "count(DATE) để ColumnPruning không bỏ cột DATE (kiểm bằng ReadSchema trong test). Chỉ thời gian "
    "của action được tính (liệt kê file và đọc header/footer của read_raw nằm ngoài). Không collect dữ liệu."
)
NETWORK_WARNING = ("CẢNH BÁO: thiếu điều kiện mạng (không có --network-json), kết quả sẽ ghi network=null. "
                   "Chạy infra/scripts/check-network.ps1 rồi truyền --network-json.")
TEMP_SUM_REL_TOL = 1e-9
# cấu hình Spark đáng ghi cho thí nghiệm hệ thống (tiền tố hoặc tên đầy đủ)
_CONF_PREFIXES = ("spark.executor.", "spark.driver.", "spark.cores.max", "spark.default.parallelism", "spark.master",
                  "spark.sql.files.", "spark.locality.")
# giá trị hiệu lực (runtime SQL conf, kể cả mặc định); ghi đè giá trị cùng tên lấy từ SparkConf
_SQL_CONFS = ("spark.sql.codegen.maxFields", "spark.sql.parquet.enableVectorizedReader",
              "spark.sql.files.maxPartitionBytes", "spark.sql.files.openCostInBytes")


# giá trị hiệu lực khi KHÔNG đặt (mặc định của Spark); None = không giới hạn (standalone: executor lấy mọi core của
# worker, cores.max = mọi core của cụm). Chỉ để ghi lại, không đổi cấu hình chạy.
_EFFECTIVE_CONFS = {"spark.executor.memory": "1g", "spark.executor.cores": None, "spark.driver.memory": "1g",
                    "spark.cores.max": None, "spark.locality.wait": "3s"}


def hadoop_bytes(spark, paths: str | list[str]) -> int:
    """Tổng dung lượng (byte) các đường dẫn bằng `getContentSummary` của Hadoop: chạy được trên file:// (test)
    và hdfs:// (cụm). Đường dẫn không scheme dùng fs.defaultFS của phiên Spark."""
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    total = 0
    for p in ([paths] if isinstance(paths, str) else paths):
        path = jvm.org.apache.hadoop.fs.Path(p)
        total += path.getFileSystem(conf).getContentSummary(path).getLength()
    return int(total)


def full_read_query(df):
    """Truy vấn "đọc toàn bộ": count(*) và bit_xor(xxhash64(mọi cột dữ liệu trừ source_file)). Hash mọi cột nên Spark
    không cắt được cột nào (kiểm bằng ReadSchema trong test); bit_xor không tràn. Cùng biểu thức cho cả hai định dạng."""
    from pyspark.sql import functions as F

    cols = ", ".join(f"`{c}`" for c in df.columns if c != "source_file")
    return df.agg(F.count(F.lit(1)).alias("n"), F.expr(f"bit_xor(xxhash64({cols}))").alias("h"))


def filter_query(df, station_prefix: str):
    """Truy vấn lọc: STATION, DATE, temperature với STATION bắt đầu bằng `station_prefix`. count(DATE) buộc Spark đọc
    cột DATE (nếu không ColumnPruning bỏ nó khỏi ReadSchema)."""
    from pyspark.sql import functions as F

    sel = df.select("STATION", "DATE", "temperature").where(F.col("STATION").startswith(station_prefix))
    return sel.agg(F.count(F.lit(1)).alias("n"), F.count("DATE").alias("n_date"),
                   F.count("temperature").alias("n_temp"),
                   F.sum(F.col("temperature").cast("double")).alias("temp_sum"))


def e1_run(spark, psv_path: str | list[str], parquet_path: str | list[str], station_prefix: str = "VM") -> dict:
    """Một lần đo E1. Thứ tự cố định: PSV đọc toàn bộ, Parquet đọc toàn bộ, PSV lọc, Parquet lọc (xem `ORDER`).

    Trả về bytes_*, full_read_s_*, filter_query_s_*, n_rows_* (đếm ở lần đọc toàn bộ), cùng kết quả truy vấn lọc để
    đối chiếu hai định dạng: filter_n_rows_*, filter_n_date_* và filter_n_temp_* (số dòng khác null),
    filter_temp_sum_* (tổng temperature ép double). Chỉ một dòng tổng hợp mỗi action được gom về driver.
    """
    from bdwf.spark.schema import read_raw

    out: dict = {"bytes_psv": hadoop_bytes(spark, psv_path), "bytes_parquet": hadoop_bytes(spark, parquet_path)}
    dfs = {"psv": read_raw(spark, psv_path, "psv"), "parquet": read_raw(spark, parquet_path, "parquet")}
    for fmt in ("psv", "parquet"):
        with Timer() as t:
            row = full_read_query(dfs[fmt]).first()
        out[f"full_read_s_{fmt}"], out[f"n_rows_{fmt}"] = t.seconds, int(row["n"])
    for fmt in ("psv", "parquet"):
        with Timer() as t:
            row = filter_query(dfs[fmt], station_prefix).first()
        out[f"filter_query_s_{fmt}"] = t.seconds
        out[f"filter_n_rows_{fmt}"], out[f"filter_n_temp_{fmt}"] = int(row["n"]), int(row["n_temp"])
        out[f"filter_n_date_{fmt}"] = int(row["n_date"])
        out[f"filter_temp_sum_{fmt}"] = float(row["temp_sum"] or 0.0)
    return out


def formats_disagreements(m: dict) -> list[str]:
    """Các chỗ hai định dạng cho kết quả khác nhau trong một lần đo (rỗng = khớp). Số đếm phải bằng nhau tuyệt đối;
    tổng temperature cho phép lệch tương đối `TEMP_SUM_REL_TOL` (thứ tự cộng số thực khác nhau)."""
    out = [f"{k}: psv={m[f'{k}_psv']} parquet={m[f'{k}_parquet']}"
           for k in ("n_rows", "filter_n_rows", "filter_n_date", "filter_n_temp") if m[f"{k}_psv"] != m[f"{k}_parquet"]]
    a, b = m["filter_temp_sum_psv"], m["filter_temp_sum_parquet"]
    if abs(a - b) > TEMP_SUM_REL_TOL * max(abs(a), abs(b)):
        out.append(f"filter_temp_sum: psv={a} parquet={b}")
    return out


def spark_node_config(spark) -> dict:
    """Cấu hình để ghi kèm kết quả: master, các conf Spark liên quan (`spark_conf`: chỉ cái đặt tường minh),
    `spark_effective_conf` (giá trị hiệu lực của memory/cores/locality.wait, ghi rõ `source` = set/default),
    defaultParallelism, driver và danh sách executor
    (host, port, bộ nhớ lưu trữ on-heap). Executor lấy từ statusTracker nên chỉ gồm executor ĐÃ đăng ký lúc gọi
    (gọi sau khi chạy job); mục của driver (khớp BlockManagerId của driver) bị loại khỏi `executors`."""
    sc = spark.sparkContext
    conf = {k: v for k, v in sc.getConf().getAll() if k.startswith(_CONF_PREFIXES)}
    for k in _SQL_CONFS:
        try:
            conf[k] = spark.conf.get(k)
        except Exception:  # noqa: BLE001 - conf không tồn tại ở bản Spark này
            conf[k] = None
    bm = spark._jvm.org.apache.spark.SparkEnv.get().blockManager().blockManagerId()
    driver = {"host": bm.host(), "port": int(bm.port())}
    executors = []
    for e in sc._jsc.sc().statusTracker().getExecutorInfos():
        if (e.host(), int(e.port())) != (driver["host"], driver["port"]):
            executors.append({"host": e.host(), "port": int(e.port()),
                              "total_on_heap_storage_memory": int(e.totalOnHeapStorageMemory())})
    sc_conf = sc.getConf()
    effective = {}
    for k, default in _EFFECTIVE_CONFS.items():
        v = sc_conf.get(k)
        effective[k] = {"value": default, "source": "default"} if v is None else {"value": v, "source": "set"}
    return {"spark_master": sc.master, "spark_conf": conf, "spark_effective_conf": effective,
            "default_parallelism": sc.defaultParallelism, "driver": driver, "executors": executors}


def cluster_label(master: str, executors: list[dict]) -> str:
    """Nhãn cụm suy ra từ số host executor khác nhau, không đặt cứng: "local" cho master local, "3-node-tailscale"
    chỉ khi đúng 3 host khác nhau, còn lại "<n>-node" (hoặc "no-executors"). Host thật nằm trong config để kiểm."""
    if master.startswith("local"):
        return "local"
    n = len({e["host"] for e in executors})
    return "no-executors" if n == 0 else "3-node-tailscale" if n == 3 else f"{n}-node"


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
    """Dựng lại `<results_dir>/benchmarks/E1/summary.csv` từ các bản ghi E1 (sắp theo tên).
    Chỉ nhận JSON là dict có `experiment == "E1"`; file khác (network.json, danh sách, JSON hỏng) bị bỏ qua."""
    d = result_directory(results_dir, "E1")
    records = []
    for p in result_files(results_dir, "E1"):
        try:
            rec = json.loads(p.read_text(encoding="utf-8"))
        except ValueError:
            continue
        if isinstance(rec, dict) and rec.get("experiment") == "E1":
            records.append((p.name, rec))
    out = d / "summary.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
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

    if a.network_json is None:
        print(NETWORK_WARNING)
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

    node_config = spark_node_config(spark)      # sau khi chạy job: executor đã đăng ký
    label = cluster_label(node_config["spark_master"], node_config["executors"])
    print(f"cụm: {label} ({len({e['host'] for e in node_config['executors']})} host executor)")
    disagree = [f"lần {i}: {d}" for i, r in enumerate([result["first_run"], *result["runs"]])
                for d in formats_disagreements(r["metrics"])]
    for d in disagree:
        print(f"CẢNH BÁO: hai định dạng cho kết quả khác nhau, {d}")
    first = result["first_run"]["metrics"]
    cross = {}
    for fmt, expected in (("psv", psv_manifest_bytes), ("parquet", pq_manifest_bytes)):
        cross[fmt] = {"manifest_bytes": expected, "measured_bytes": first[f"bytes_{fmt}"],
                      "match": expected == first[f"bytes_{fmt}"]}
        if not cross[fmt]["match"]:
            print(f"CẢNH BÁO: {fmt} tổng size manifest {expected} khác dung lượng đo {first[f'bytes_{fmt}']}")
    config = {
        "cluster": label, "spark_master": node_config["spark_master"], "node_config": node_config,
        "n_files_psv": len(psv_paths), "n_files_parquet": len(pq_paths),
        "stations_equal": True, "n_stations": len(psv_st), "station_prefix": a.station_prefix,
        "n_measured": a.n_measured, "psv_manifests": [str(m) for m in a.psv_manifest],
        "parquet_manifests": [str(m) for m in a.parquet_manifest],
        "order_within_run": ORDER, "measurement": MEASUREMENT, "network": network,
    }
    metrics = {**result, "bytes_crosscheck": cross, "formats_agree": not disagree, "formats_disagreements": disagree}
    path = write_result("E1", config, metrics, out_dir=a.out_dir)
    print(f"đã ghi {path}")
    print(f"đã dựng {write_summary_csv(a.out_dir)}")
    return result


if __name__ == "__main__":
    main()
