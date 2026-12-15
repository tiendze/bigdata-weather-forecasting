"""E5b đo suy luận Main Proposed trên cùng cửa sổ mạng bằng Python và Spark."""
from __future__ import annotations

import argparse
import json
import shutil
import statistics
import sys
from pathlib import Path
from uuid import uuid4

import numpy as np
import pandas as pd

from bdwf.common.channels import CHANNELS
from bdwf.common.results import write_result
from bdwf.common.splits import split_index_range
from bdwf.common.timing import Timer
from bdwf.ml.windows import window_starts

LOOKBACK, HORIZON, STEP_HOURS = 96, 8, 3
N_STATIONS, N_WINDOWS = 22, 5841
N_PARTITIONS, CPU_THREADS = 48, 2
TOLERANCE = 1e-4


def validate_inputs(meta: dict, cfg: dict, stats: dict) -> list[str]:
    """Thứ tự token lấy từ checkpoint, với cùng bản dữ liệu và thống kê train."""
    stations = cfg["stations"]
    columns = [f"{station}__{channel}" for station in stations for channel in CHANNELS]
    if (cfg["model"] != "itransformer" or cfg.get("role") != "P-V5"
            or cfg.get("factorized") is not True or cfg.get("variant") != "position"
            or len(stations) != N_STATIONS or len(set(stations)) != N_STATIONS
            or cfg["channels"] != list(CHANNELS) or cfg["columns"] != columns
            or cfg["n_channels"] != len(columns) or (cfg["lookback"], cfg["horizon"]) != (LOOKBACK, HORIZON)):
        raise ValueError("E5b cần Main Proposed P-V5, 22 trạm × 8 kênh, look-back 96 và horizon 8 bước")
    if (not meta.get("git_commit") or cfg.get("data_meta_commit") != meta["git_commit"]
            or meta.get("scope") != "vn" or meta["step_hours"] != STEP_HOURS
            or set(stations) != set(meta["stations"]) or meta["channels"] != list(CHANNELS)):
        raise ValueError("Checkpoint và tập đặc trưng không cùng phiên bản, danh sách trạm hoặc kênh")
    for key in ("mean", "std"):
        values = np.array([stats[column][key] for column in columns], dtype=np.float32)
        if (not np.isfinite(values).all() or (key == "std" and (values <= 0).any())
                or not np.array_equal(values, np.array(cfg[key], dtype=np.float32))):
            raise ValueError(f"Thống kê {key} của checkpoint khác tập đặc trưng hoặc không hợp lệ")
    return stations


def input_grid(grid, stations: list[str], first: pd.Timestamp, last: pd.Timestamp, step_hours: int):
    from pyspark.sql import functions as F

    start = F.lit(first.isoformat(sep=" ")).cast("timestamp")
    end = F.lit(last.isoformat(sep=" ")).cast("timestamp")
    grid = grid.filter(F.col("station").isin(stations) & F.col("ts").between(start, end))
    step = step_hours * 3600
    expected = int((last - first).total_seconds()) // step + 1
    off_grid = (F.col("ts").cast("double") - start.cast("double")) % step != 0
    counts = grid.groupBy("station").agg(F.count("*").alias("rows"),
                                        F.countDistinct("ts").alias("unique_times"),
                                        F.count(F.when(off_grid, 1)).alias("off_grid")).collect()
    complete = {r.station for r in counts if r.rows == r.unique_times == expected and not r.off_grid}
    if complete != set(stations):
        raise ValueError(f"Lưới đầu vào thiếu, trùng hoặc lệch mốc thời gian ở {sorted(set(stations) - complete)}")
    return grid


def assemble_network_windows(windows, stations: list[str], lookback: int):
    """Cùng t_start: (S,L,K) -> (L,S,K) -> x phẳng cho predict_windows."""
    from pyspark.sql import functions as F

    station_order = F.create_map(*[literal for i, station in enumerate(stations)
                                  for literal in (F.lit(station), F.lit(i))])
    parts = windows.groupBy("t_start").agg(
        F.sort_array(F.collect_list(F.struct(station_order[F.col("station")].alias("idx"), "x"))).alias("parts"))
    k = len(CHANNELS)
    times = F.sequence(F.lit(0), F.lit(lookback - 1))
    values = F.flatten(F.transform(times, lambda t: F.flatten(
        F.transform("parts", lambda part: F.slice(part.x, t * k + 1, k)))))
    indices = F.transform("parts", lambda part: part.idx)
    lengths_ok = F.forall("parts", lambda part: F.size(part.x) == lookback * k)
    complete = (indices == F.array(*[F.lit(i) for i in range(len(stations))])) & lengths_ok
    error = F.raise_error("Cửa sổ E5b thiếu trạm, trùng trạm hoặc sai chiều dài").cast("array<float>")
    return parts.select(F.lit("network").alias("station"), "t_start",
                        F.when(complete, values).otherwise(error).alias("x"))


def prepare(spark, args) -> None:
    import torch

    from bdwf.ingest.hdfs import HdfsCli
    from bdwf.spark.jobs.predict_job import meta_time_axis, read_json
    from bdwf.spark.predict import forward_array, load_model
    from bdwf.spark.windows import make_windows

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark._jsc.hadoopConfiguration().set("dfs.replication", "1")
    features, root = args.features.rstrip("/"), args.hdfs_root.rstrip("/")
    meta, stats = [read_json(spark, f"{features}/{name}.json") for name in ("meta", "stats")]
    cfg = json.loads((args.model / "config.json").read_text(encoding="utf-8"))
    stations = validate_inputs(meta, cfg, stats)
    axis = meta_time_axis(meta)
    starts = window_starts(len(axis), LOOKBACK, HORIZON, split_index_range(axis, "test", meta.get("splits")))
    if len(starts) != N_WINDOWS:
        raise ValueError(f"Tập test có {len(starts)} cửa sổ, E5b cần {N_WINDOWS}")

    local_model = args.session / "model"
    args.session.mkdir(parents=True, exist_ok=False)
    local_model.mkdir()
    for name in ("config.json", "model.ts"):
        shutil.copy2(args.model / name, local_model / name)

    torch.set_num_threads(CPU_THREADS)
    module, _ = load_model(local_model)
    width = cfg["n_channels"]
    probe = np.zeros((args.batch_size + 1, LOOKBACK * width), dtype=np.float32)
    forecast = forward_array(module, probe, LOOKBACK, width, args.batch_size)
    if forecast.shape != (len(probe), HORIZON * width) or not np.isfinite(forecast).all():
        raise ValueError("Checkpoint P-V5 không trả dự báo hữu hạn đúng kích thước trên CPU")

    model, windows_path = f"{root}/model", f"{root}/windows"
    grid = input_grid(spark.read.parquet(f"{features}/grid"), stations, axis[starts[0]],
                      axis[starts[-1] + LOOKBACK - 1], STEP_HOURS)
    windows = assemble_network_windows(make_windows(grid, stats, LOOKBACK, HORIZON), stations, LOOKBACK)
    hdfs = HdfsCli()
    for name in ("config.json", "model.ts"):
        hdfs.put(local_model / name, f"{model}/{name}", replication=1)
    windows.repartition(N_PARTITIONS, "t_start").write.mode("error").parquet(windows_path)
    hdfs.get(windows_path, args.session / "windows")

    workload = {"hdfs_root": root, "features": features, "windows": windows_path, "model": model,
                "role": cfg["role"], "model_run_id": cfg["run_id"], "model_code_commit": cfg.get("code_commit"),
                "data_meta_commit": meta["git_commit"], "stations": stations, "channels": list(CHANNELS),
                "columns": cfg["columns"], "lookback": LOOKBACK, "horizon": HORIZON, "step_hours": STEP_HOURS,
                "split": "test", "first_epoch": int(axis[starts[0]].value // 10**9), "n_windows": len(starts),
                "batch_size": args.batch_size, "cpu_threads": CPU_THREADS, "partitions": N_PARTITIONS}
    manifest = args.session / "workload.json"
    with manifest.open("x", encoding="utf-8") as stream:
        json.dump(workload, stream, ensure_ascii=False, indent=2)
    print(f"Đã chuẩn bị {N_WINDOWS} cửa sổ mạng: {manifest}")


def read_local_predictions(path: Path, workload: dict) -> np.ndarray:
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    table = pq.read_table(path, columns=["t_start", "y"])
    times = table["t_start"].cast(pa.timestamp("s", tz="UTC")).cast(pa.int64()).to_numpy()
    order = np.argsort(times)
    step = workload["step_hours"] * 3600
    expected = workload["first_epoch"] + np.arange(workload["n_windows"]) * step
    width = workload["horizon"] * len(workload["columns"])
    values = table["y"].combine_chunks()
    if not np.array_equal(times[order], expected) or not np.all(pc.list_value_length(values).to_numpy() == width):
        raise ValueError("Single Python có mốc thiếu/trùng hoặc sai kích thước dự báo")
    matrix = pc.list_flatten(values).to_numpy().reshape(len(order), width)
    if not np.isfinite(matrix).all():
        raise ValueError("Single Python có dự báo NaN/Inf")
    return matrix[order]


def compare_spark(predictions, reference, workload: dict) -> float:
    from pyspark.sql import functions as F

    joined = predictions.select("t_start", F.col("y").alias("actual")).join(
        reference.select("t_start", F.col("y").alias("expected")), "t_start", "full")
    width = workload["horizon"] * len(workload["columns"])
    invalid = (F.col("actual").isNull() | F.col("expected").isNull() | (F.size("actual") != width)
               | F.exists("actual", lambda v: v.isNull() | F.isnan(v) | (F.abs(v) == float("inf"))))
    differences = F.zip_with("actual", "expected", lambda a, b: F.abs(a.cast("double") - b.cast("double")))
    row = joined.agg(F.count("*").alias("rows"), F.count(F.when(invalid, 1)).alias("invalid"),
                     F.max(F.array_max(differences)).alias("max_abs_diff")).first()
    if row.rows != workload["n_windows"] or row.invalid or row.max_abs_diff is None:
        raise ValueError("Đầu ra Spark có mốc thiếu/trùng hoặc sai kích thước so với Single Python")
    return checked_difference(row.max_abs_diff)


def checked_difference(value: float) -> float:
    if not np.isfinite(value) or value > TOLERANCE:
        raise ValueError(f"Độ lệch dự báo {value:.6g} vượt dung sai {TOLERANCE:g}")
    return float(value)


def save_measurements(workload: dict, config: dict, runs: list[dict], baseline_seconds: float | None = None) -> Path:
    times = [r["execution_seconds"] for r in runs]
    rates = [workload["n_windows"] / seconds for seconds in times]
    for record, rate in zip(runs, rates):
        record["network_windows_per_s"] = rate
    mean = statistics.mean(times)
    speedup = baseline_seconds / mean if baseline_seconds is not None else 1.0
    summary = {"n_measured": len(runs), "execution_seconds": mean,
               "execution_seconds_std": statistics.stdev(times) if len(times) > 1 else None,
               "network_windows_per_s": statistics.mean(rates), "speedup_vs_single": speedup,
               "max_abs_diff": max(r["max_abs_diff"] for r in runs)}
    path = write_result("E5b", {"workload": workload, "tolerance": TOLERANCE, **config},
                        {"runs": runs, "summary": summary})
    print(f"Đã ghi {path}", flush=True)
    print(f'{mean:.3f} giây, {summary["network_windows_per_s"]:.2f} cửa sổ mạng/giây, speedup {speedup:.3f}×')
    return path


def run_single(args, workload: dict) -> None:
    from bdwf.experiments.e5_single import single_process_predict
    from bdwf.ingest.hdfs import HdfsCli

    run_id = uuid4().hex
    output_root = args.session / "predictions" / run_id
    runs, reference = [], None
    for i in range(1, args.repeats + 1):
        output = output_root / f"run-{i}.parquet"
        print(f"E5b Single Python, lượt {i}/{args.repeats}: {output}", flush=True)
        with Timer() as timer:
            single_process_predict(args.session / "windows", args.session / "model", workload["batch_size"],
                                   out_path=output, num_threads=workload["cpu_threads"])
        values = read_local_predictions(output, workload)
        if reference is None:
            reference = values
        difference = checked_difference(np.abs(values - reference).max())
        runs.append({"execution_seconds": timer.seconds, "max_abs_diff": difference, "output": str(output)})

    reference_path = f'{workload["hdfs_root"]}/reference/{run_id}.parquet'
    HdfsCli().put(output_root / "run-1.parquet", reference_path, replication=1)
    record = save_measurements(workload, {"engine": "single", "n_workers": 0, "reference": reference_path}, runs)
    pointer = args.session / f"baseline-{run_id}.txt"
    pointer.write_text(str(record.resolve()), encoding="utf-8")
    pointer.replace(args.session / "baseline.txt")


def run_spark(spark, args, workload: dict) -> None:
    from bdwf.experiments import e3_scaling as e3
    from bdwf.experiments.e1_formats import spark_node_config
    from bdwf.experiments.e2_job import apply_packing
    from bdwf.spark.predict import predict_windows

    baseline_file = Path((args.session / "baseline.txt").read_text(encoding="utf-8"))
    baseline = json.loads(baseline_file.read_text(encoding="utf-8"))
    if baseline["config"]["engine"] != "single" or baseline["config"]["workload"] != workload:
        raise ValueError("Cần kết quả Single Python của chính workload E5b này")
    baseline_seconds = baseline["metrics"]["summary"]["execution_seconds"]

    sc = spark.sparkContext
    if not sc.master.startswith("spark://"):
        raise ValueError(f"E5b cần Spark Standalone, nhận {sc.master!r}")
    if int(sc.getConf().get("spark.task.cpus", "1")) != workload["cpu_threads"]:
        raise ValueError(f'Thiết lập spark.task.cpus={workload["cpu_threads"]} để khớp với Single Python')
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    sc._jsc.hadoopConfiguration().set("dfs.replication", "1")
    apply_packing(spark, "one-file")
    workers = e3.parse_workers(args.workers)
    master_ui = e3.master_ui_url(sc.master, args.master_ui)

    def master_problem(_):
        try:
            return e3.master_workers_problem(e3._http_json(master_ui), workers)
        except (OSError, ValueError) as exc:
            return f"Không đọc được Spark Master UI: {exc}"

    before = e3.wait_for_workers(spark, workers, args.wait_s, extra_check=master_problem)
    reference = spark.read.parquet(baseline["config"]["reference"])
    windows = spark.read.parquet(workload["windows"])
    n_tasks = windows.rdd.getNumPartitions()
    if n_tasks < len(workers):
        raise ValueError(f"Chỉ có {n_tasks} partition đọc cho {len(workers)} worker")
    output_root = f'{workload["hdfs_root"]}/predictions/{uuid4().hex}'
    runs, outputs = [], None
    for i in range(1, args.repeats + 1):
        output = f"{output_root}/run-{i}"
        print(f"E5b Spark {','.join(workers)}, lượt {i}/{args.repeats}: {output}", flush=True)
        with Timer() as timer:
            if outputs is None:
                outputs = predict_windows(windows, workload["model"], workload["batch_size"])
            outputs.write.mode("error").parquet(output)
        problem = e3.check_workers(spark_node_config(spark)["executors"], workers) or master_problem(None)
        if problem:
            raise e3.WorkerMismatch(problem)
        difference = compare_spark(spark.read.parquet(output), reference, workload)
        runs.append({"execution_seconds": timer.seconds, "max_abs_diff": difference, "output": output})

    config = {"engine": "spark", "workers": workers, "n_workers": len(workers), "spark_app_id": sc.applicationId,
              "n_inference_partitions": n_tasks, "baseline_result": str(baseline_file.relative_to(Path.cwd())),
              "reference": baseline["config"]["reference"], **before}
    save_measurements(workload, config, runs, baseline_seconds)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="E5b · Distributed Multi-station Inference")
    commands = parser.add_subparsers(dest="command", required=True)
    prep = commands.add_parser("prepare", help="Dựng một bộ cửa sổ mạng dùng chung cho cả hai engine")
    prep.add_argument("--session", type=Path, required=True)
    prep.add_argument("--hdfs-root", required=True)
    prep.add_argument("--model", type=Path, required=True, help="Checkpoint P-V5 đã xuất TorchScript")
    prep.add_argument("--features", default="hdfs:///features/vn_3h")
    prep.add_argument("--batch-size", type=int, default=16)
    for engine in ("single", "spark"):
        run = commands.add_parser(engine)
        run.add_argument("--session", type=Path, required=True)
        run.add_argument("--repeats", type=int, default=3)
        if engine == "spark":
            run.add_argument("--workers", required=True)
            run.add_argument("--master-ui")
            run.add_argument("--wait-s", type=float, default=90.0)
    args = parser.parse_args(argv)

    if args.command == "prepare":
        if args.batch_size < 1 or any(not p.startswith("hdfs://") for p in (args.features, args.hdfs_root)):
            parser.error("Cần batch-size dương và URI HDFS cho features, hdfs-root")
    elif args.repeats < 1:
        parser.error("Cần repeats dương")

    try:
        if args.command != "prepare":
            workload = json.loads((args.session / "workload.json").read_text(encoding="utf-8"))
        if args.command == "single":
            run_single(args, workload)
            return

        from bdwf.spark.session import get_spark

        spark = get_spark(f"e5b_{args.command}")
        try:
            if args.command == "prepare":
                prepare(spark, args)
            else:
                run_spark(spark, args, workload)
        finally:
            spark.stop()
    except (KeyError, OSError, ValueError, RuntimeError) as exc:
        parser.exit(1, f"E5b: {exc}\n")


if __name__ == "__main__":
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    main()
