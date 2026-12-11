"""Build a small replay archive from recorded BDWF outputs."""

import json
import re
from datetime import timedelta, timezone
from pathlib import Path
from statistics import median

import pyarrow.parquet as parquet


ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
RUN = ROOT / "logs/stream/stream_p7t3_r1"
GRID = ROOT / "data/vn_3h_grid"
STATIONS = ("VMI0000VVNB", "VMI0000VVTS", "VMI0000VVPB")


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def cluster_snapshot():
    report = (RESULTS / "cluster/env/cluster_hdfs_report_20261120.txt").read_text(encoding="utf-8")
    storage = dict(re.findall(r"^(Configured Capacity|DFS Used|DFS Remaining|Live datanodes):? \(?(\d+)", report, re.M))
    master = read_json(RESULTS / "cluster/env/cluster_spark_master_20261120.json")
    monitor = read_json(RESULTS / "benchmarks/E3/monitor/20261129T110542Z_a5ccab6.json")
    e3 = read_json(RESULTS / "benchmarks/E3" / monitor["result_file"])["config"]
    workers = {worker["host"].split(".")[0]: worker for worker in master["workers"]
               if worker["state"] == "ALIVE"}
    nodes = []
    for node, host in zip(e3["workers"], e3["worker_hosts"], strict=True):
        worker = workers[host]
        sample = monitor["nodes"][node]["first_run"]
        nodes.append(dict(node=node, cores=worker["cores"], memory=worker["memory"], state=worker["state"],
                          cpu=sample["cpu_pct_mean"], ram=sample["mem_used_gb_max"]))
    return {
        "hdfs": {"nodes": int(storage["Live datanodes"]), "used": int(storage["DFS Used"]),
                 "total": int(storage["Configured Capacity"]), "free": int(storage["DFS Remaining"])},
        "nodes": nodes,
    }


def batch_runs():
    folder = RESULTS / "benchmarks/E5"
    runs = []
    for name in ("20261201T145201Z_d183d69", "20261201T145435Z_d183d69", "20261201T145909Z_d183d69"):
        record = read_json(folder / f"{name}.json")
        config, summary = record["config"], record["metrics"]["summary"]
        assert config["engine"] == "spark" and config["n_nodes"] == 3 and record["metrics"]["status"] == "ok"
        runs.append({"id": name, "stations": config["n_stations"], "workers": config["workers"],
                     "model": config["model"], "windows": config["n_windows"],
                     "seconds": summary["job_seconds"]["mean"], "throughput": summary["windows_per_s"]["mean"],
                     "measured": summary["job_seconds"]["n_measured"], "output": config["pred_path"]})
    return runs


def stream_replay():
    stats = read_json(ROOT / "data/vn_3h_stats.json")
    forecasts = parquet.read_table(RUN / "predictions").to_pylist()
    forecasts = sorted((r for r in forecasts if not r["warmup"]), key=lambda r: r["ts_last"])
    actual = parquet.read_table(GRID, columns=["station", "ts", "temperature"],
                                filters=[("station", "in", STATIONS),
                                         ("mask_temperature", "=", 1),
                                         ("ts", ">", forecasts[0]["ts_last"]),
                                         ("ts", "<=", forecasts[-1]["ts_last"] + timedelta(hours=3))])
    temperatures = {(r["station"], r["ts"]): r["temperature"] for r in actual.to_pylist()}
    series = {}
    for station in STATIONS:
        station_stats = stats[f"{station}__temperature"]
        points = []
        for row in forecasts:
            if row["station"] != station:
                continue
            target = row["ts_last"] + timedelta(hours=3)
            observed = temperatures.get((station, target))
            points.append({"utc": target.replace(tzinfo=timezone.utc).isoformat(),
                           "actual": round(observed, 2) if observed is not None else None,
                           "predicted": round(row["y"][0] * station_stats["std"] + station_stats["mean"], 2),
                           "latency": round(row["processed_at"] - row["sent_at"], 3), "batch": row["batch_id"]})
        assert len(points) > 8 and len({point["utc"] for point in points}) == len(points)
        series[station] = points
    progress = [json.loads(line) for line in (RUN / "progress.jsonl").read_text(encoding="utf-8").splitlines()]
    return {"run": RUN.name, "series": series,
            "latencyMedian": round(median(r["processed_at"] - r["sent_at"] for r in forecasts), 2),
            "inputRows": sum(batch["numInputRows"] for batch in progress)}


if __name__ == "__main__":
    archive = dict(cluster=cluster_snapshot(), batch=batch_runs(), stream=stream_replay())
    path = Path(__file__).parent / "src/archive.json"
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(archive, allow_nan=False, ensure_ascii=False, separators=(",", ":")) + "\n",
                    encoding="utf-8")
    print(path)
