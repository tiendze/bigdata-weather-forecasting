"""E8: đối chiếu thống kê trạm/năm và đo MapReduce trên YARN với Spark."""
from __future__ import annotations

import argparse
import csv
import json
import math
import re
import subprocess
from itertools import count
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from bdwf.common.results import write_result
from bdwf.common.timing import Timer
from bdwf.experiments.plots import _pyplot, _save
from bdwf.experiments.runner import run_repeated


ENGINES = ("mapreduce", "spark")
TOLERANCE = 1e-9
# None: không truyền --master, dùng spark.master trong spark-defaults.conf của cụm. Trên cụm 3 máy master chỉ
# lắng nghe ở hostname Tailscale, nên spark://localhost:7077 bị từ chối kết nối.
DEFAULT_SPARK_MASTER = None
MANIFESTS = (Path("results/cluster/manifests"), Path("results/manifests"))
RESULT_SUBDIR = Path("benchmarks/E8")
DEFAULT_PACKAGE = "dist/bdwf.zip"
Row = tuple[int, int, float, float | None]


def _read_rows(directory: str | Path) -> dict[tuple[str, str], Row]:
    paths = sorted(Path(directory).glob("part-*"))
    if not paths:
        raise FileNotFoundError(f"Không có tệp part-* trong {directory}")
    rows = {}
    for path in paths:
        with path.open(encoding="utf-8", newline="") as stream:
            for number, line in enumerate(stream, 1):
                location = f"{path}:{number}"
                try:
                    station, year, total, valid, ratio, mean = line.rstrip("\r\n").split("\t")
                    values = int(total), int(valid), float(ratio), float(mean) if mean else None
                    if not station or not year.isdecimal() or any(
                        value is not None and not math.isfinite(value) for value in values[2:]
                    ):
                        raise ValueError
                except ValueError as exc:
                    raise ValueError(f"TSV không hợp lệ tại {location}") from exc
                key = station, year
                if key in rows:
                    raise ValueError(f"Khóa trạm/năm trùng {key} tại {location}")
                rows[key] = values
    return rows


def compare_outputs(mr_tsv_dir: str | Path, spark_tsv_dir: str | Path) -> dict:
    """So sánh part TSV theo khóa trạm/năm, với sai số tuyệt đối tối đa 1e-9."""
    mr, spark = _read_rows(mr_tsv_dir), _read_rows(spark_tsv_dir)
    missing = mr.keys() ^ spark.keys()
    different_rows = len(missing)
    first_difference = min(missing, default=None)
    max_abs_error = 0.0
    for key in mr.keys() & spark.keys():
        left, right = mr[key], spark[key]
        errors = [abs(a - b) for a, b in zip(left[2:], right[2:]) if a is not None and b is not None]
        error = max(errors, default=0.0)
        max_abs_error = max(max_abs_error, error)
        missing_mean_differs = (left[3] is None) != (right[3] is None)
        if left[:2] != right[:2] or missing_mean_differs or error > TOLERANCE:
            different_rows += 1
            first_difference = key if first_difference is None else min(first_difference, key)
    return {"mapreduce_rows": len(mr), "spark_rows": len(spark), "different_rows": different_rows,
            "max_abs_error": max_abs_error, "first_difference": list(first_difference) if first_difference else None}


def _run_command(command: list[str], **kwargs) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(command, check=True, text=True, encoding="utf-8", errors="replace",
                              stderr=subprocess.PIPE, **kwargs)
    except subprocess.CalledProcessError as exc:
        log = "\n".join(output for output in (exc.stdout, exc.stderr) if output)
        tail = "\n".join(log.splitlines()[-25:])
        raise RuntimeError(f"{command[0]} thất bại (mã {exc.returncode}).\n{tail}") from exc


def _level_inputs(level: int | str, manifests_dir: str | Path | None) -> tuple[list[str], int]:
    from bdwf.experiments.e2_job import level_files

    if manifests_dir is None:
        pattern = f"ladder_{int(level)}_node-*.csv"
        manifests_dir = next((path for path in MANIFESTS if any(path.glob(pattern))), MANIFESTS[0])
    files = level_files(int(level), manifests_dir)
    if not files or any(not entry.hdfs_path for entry in files):
        raise ValueError(f"Manifest E2 mức {level} thiếu đường dẫn đầu vào")
    return [entry.hdfs_path for entry in files], sum(entry.size_bytes for entry in files)


def e8_run(level: int | str, engine: str, *, output: str | None = None,
           inputs: list[str] | None = None, manifests_dir: str | Path | None = None,
           spark_master: str | None = DEFAULT_SPARK_MASTER, package: str = DEFAULT_PACKAGE) -> dict:
    """Đo từ lúc gửi job đến khi job hoàn tất, gồm cả thời gian ghi đầu ra."""
    if engine not in ENGINES:
        raise ValueError(f"Engine E8 không hợp lệ: {engine}")
    if inputs is None:
        inputs, _ = _level_inputs(level, manifests_dir)
    if output is None:
        output = f"hdfs:///tmp/bdwf-e8/{uuid4().hex}/level-{int(level)}/{engine}"
    if engine == "mapreduce":
        command = ["bash", "src/bdwf/mapreduce/run_streaming.sh", output, *inputs]
    else:
        command = ["spark-submit"]
        if spark_master:
            command.extend(["--master", spark_master])
        command.extend(["--py-files", package, "src/bdwf/spark/jobs/station_year_stats.py", "--out", output])
        for path in inputs:
            command.extend(["--input", path])
    with Timer() as timer:
        completed = _run_command(command, stdout=subprocess.PIPE)
    result = {"seconds": timer.seconds, "output": output}
    if engine == "mapreduce":
        log = f"{completed.stdout}\n{completed.stderr}"
        for task in ("map", "reduce"):
            match = re.search(rf"Total time spent by all {task} tasks \(ms\)\s*=\s*(\d+)", log)
            if match is None:
                raise ValueError(f"Thiếu bộ đếm thời gian {task} trong log MapReduce. Đầu ra: {output}")
            result[f"{task}_task_ms"] = int(match.group(1))
    return result


def run_level(level: int, *, out_root: str, manifests_dir: str | Path | None = None,
              results_dir: str | Path = "results", spark_master: str | None = DEFAULT_SPARK_MASTER,
              package: str = DEFAULT_PACKAGE, repeats: int = 3) -> Path:
    inputs, input_bytes = _level_inputs(level, manifests_dir)
    prefix = f"{out_root.rstrip('/')}/{uuid4().hex}/level-{level}"
    iterations = count(1)

    def run_pair() -> dict:
        iteration = next(iterations)
        outputs = {}
        for engine in ENGINES:
            output = f"{prefix}/{iteration}/{engine}"
            print(f"E8 mức {level}, lượt {iteration}/{repeats + 1}, {engine}: {output}", flush=True)
            outputs[engine] = e8_run(level, engine, output=output, inputs=inputs,
                                     spark_master=spark_master, package=package)

        with TemporaryDirectory(prefix="bdwf-e8-") as local:
            for engine, result in outputs.items():
                directory = Path(local) / engine
                directory.mkdir()
                with (directory / "part-00000").open("w", encoding="utf-8", newline="") as stream:
                    _run_command(["hdfs", "dfs", "-cat", f"{result['output']}/part-*"], stdout=stream)
            comparison = compare_outputs(Path(local) / "mapreduce", Path(local) / "spark")
        if comparison["different_rows"] or not comparison["mapreduce_rows"]:
            raise ValueError(f"E8 mức {level}, lượt {iteration}: {comparison['different_rows']} dòng khác, "
                             f"{comparison['mapreduce_rows']} dòng MapReduce. "
                             f"Khóa khác đầu tiên: {comparison['first_difference']}. Đầu ra: {prefix}/{iteration}")
        return {"mapreduce_seconds": outputs["mapreduce"]["seconds"], "spark_seconds": outputs["spark"]["seconds"],
                "map_task_ms": outputs["mapreduce"]["map_task_ms"],
                "reduce_task_ms": outputs["mapreduce"]["reduce_task_ms"], "comparison": comparison}

    metrics = run_repeated(run_pair, repeats)
    config = {"level": level, "input_files": len(inputs), "input_bytes": input_bytes, "inputs": inputs,
              "spark_master": spark_master or "spark-defaults.conf", "spark_package": package, "output_prefix": prefix,
              "tolerance": TOLERANCE}
    record = write_result("E8", config, metrics, result_dir=Path(results_dir) / RESULT_SUBDIR)
    write_summary_csv(results_dir)
    return record


def write_summary_csv(results_dir: str | Path = "results") -> Path:
    directory = Path(results_dir) / RESULT_SUBDIR
    rows = []
    for path in sorted(directory.glob("*.json")):
        record = json.loads(path.read_text(encoding="utf-8"))
        config = record["config"]
        for engine in ENGINES:
            stats = record["metrics"]["summary"][f"{engine}_seconds"]
            rows.append({"record": path.name, "level": config["level"], "input_bytes": config["input_bytes"],
                         "engine": engine, "warmup_seconds": stats["first_run"], "mean_seconds": stats["mean"],
                         "std_seconds": stats["std"], "n_measured": stats["n_measured"]})
    target = directory / "summary.csv"
    target.parent.mkdir(parents=True, exist_ok=True)
    fields = ["record", "level", "input_bytes", "engine", "warmup_seconds", "mean_seconds", "std_seconds", "n_measured"]
    with target.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(sorted(rows, key=lambda row: (row["level"], row["record"], row["engine"])))
    return target


def plot_summary(results_dir: str | Path = "results") -> Path:
    """Vẽ lần đo gần nhất của mỗi mức, với độ lệch chuẩn của các lượt đo."""
    table = Path(results_dir) / RESULT_SUBDIR / "summary.csv"
    with table.open(encoding="utf-8", newline="") as stream:
        latest = {(int(row["level"]), row["engine"]): row for row in csv.DictReader(stream)}
    if not latest:
        raise ValueError("Chưa có bản ghi E8 để vẽ")
    levels = sorted({level for level, _ in latest})
    fig, axes = _pyplot().subplots(figsize=(7, 4))
    for engine, offset in zip(ENGINES, (-0.2, 0.2)):
        rows = [latest[level, engine] for level in levels]
        axes.bar([index + offset for index in range(len(levels))], [float(row["mean_seconds"]) for row in rows],
                 yerr=[float(row["std_seconds"]) for row in rows], width=0.4, capsize=3, label=engine)
    axes.set_xticks(range(len(levels)), labels=[str(level) for level in levels])
    axes.set(xlabel="Mức dữ liệu E2", ylabel="Thời gian (giây)", title="E8 — MapReduce và Spark")
    axes.legend()
    output = Path(results_dir) / "figures/e8.png"
    _save(fig, output)
    return output


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="action", required=True)
    compare = subparsers.add_parser("compare", help="đối chiếu hai thư mục TSV cục bộ")
    compare.add_argument("mapreduce_dir")
    compare.add_argument("spark_dir")
    run = subparsers.add_parser("run", help="gửi các job E8 lên cụm")
    run.add_argument("--level", type=int, choices=(1, 5, 20, 80), action="append", required=True)
    run.add_argument("--out-root", required=True, help="thư mục HDFS chứa các lượt chạy")
    run.add_argument("--manifests-dir", help="thư mục manifest E2, mặc định dò bố cục hiện tại và cũ")
    run.add_argument("--results-dir", default="results")
    run.add_argument("--spark-master", default=DEFAULT_SPARK_MASTER,
                     help="mặc định theo spark.master trong spark-defaults.conf")
    run.add_argument("--spark-package", default=DEFAULT_PACKAGE)
    run.add_argument("--repeats", default=3, type=int)
    plot = subparsers.add_parser("plot", help="tạo CSV và biểu đồ từ các bản ghi hiện có")
    plot.add_argument("--results-dir", default="results")
    args = parser.parse_args(argv)
    try:
        if args.action == "compare":
            result = compare_outputs(args.mapreduce_dir, args.spark_dir)
            print(json.dumps(result, ensure_ascii=False))
            return int(bool(result["different_rows"]))
        if args.action == "run":
            if args.repeats < 3:
                parser.error("--repeats phải từ 3 trở lên")
            if not args.out_root.startswith("hdfs://"):
                parser.error("--out-root phải là đường dẫn hdfs://...")
            if not Path(args.spark_package).is_file():
                parser.error(f"Thiếu {args.spark_package}. Chạy bash infra/scripts/package_py.sh trước.")
            for level in dict.fromkeys(args.level):
                print(run_level(level, out_root=args.out_root, manifests_dir=args.manifests_dir,
                                results_dir=args.results_dir, spark_master=args.spark_master,
                                package=args.spark_package, repeats=args.repeats))
        else:
            print(write_summary_csv(args.results_dir))
            print(plot_summary(args.results_dir))
    except (OSError, RuntimeError, ValueError) as exc:
        parser.exit(1, f"E8: {exc}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
