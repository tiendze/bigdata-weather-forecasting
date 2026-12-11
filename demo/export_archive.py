"""Export small, attributed snapshots from existing BDWF records for offline demos."""

import csv
from datetime import datetime
import json
from pathlib import Path
import re

from forecast_data import ROOT, read_json, stream_replay


RESULTS = ROOT / "results"
BENCH = RESULTS / "benchmarks"
ENV = RESULTS / "cluster/env"


def csv_rows(path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        return list(csv.DictReader(source))


def station_data():
    meta = read_json(ROOT / "data/vn_3h/meta.json")
    stations = set(meta["stations"])
    records = {}
    for row in csv_rows(ROOT / "data/ghcnh-station-list.csv"):
        if row["GHCN_ID"] not in stations or row["ISO_CODE"] != "VN":
            continue
        elevation = float(row["ELEVATION"]) if row["ELEVATION"] else None
        item = {"id": row["GHCN_ID"], "name": row["NAME"].strip(), "lat": float(row["LATITUDE"]),
                "lon": float(row["LONGITUDE"]), "elevation": elevation if elevation is not None and elevation > -999 else None}
        if records.setdefault(item["id"], item) != item:
            raise ValueError(f"Conflicting station metadata: {item['id']}")
    if set(records) != stations:
        raise ValueError(f"Missing station metadata: {sorted(stations - records.keys())}")
    return list(records.values()), meta


def hdfs_snapshot(report):
    header = report.split("Live datanodes", 1)[0]
    storage = dict(re.findall(r"^(Configured Capacity|DFS Used|DFS Remaining): (\d+)", header, re.M))
    nodes = re.search(r"^Live datanodes \((\d+)\):", report, re.M)
    return {"nodes": int(nodes[1]), "used": int(storage["DFS Used"]), "total": int(storage["Configured Capacity"]),
            "free": int(storage["DFS Remaining"]), "at": "2026-11-20", "source": "results/cluster/env/cluster_hdfs_report_20261120.txt"}


def compose_services(filename):
    text = (ROOT / "infra/compose" / filename).read_text(encoding="utf-8")
    services = text.split("\nservices:", 1)[1].split("\nvolumes:", 1)[0]
    entries = list(re.finditer(r"^  ([a-z][a-z-]*):\s*$", services, re.M))
    return [{"name": entry[1], "profile": profile[1] if (profile := re.search(r'profiles: \["([^"]+)"\]',
             services[entry.end():entries[i + 1].start() if i + 1 < len(entries) else len(services)])) else None}
            for i, entry in enumerate(entries)]


def cluster_snapshot():
    hdfs = hdfs_snapshot((ENV / "cluster_hdfs_report_20261120.txt").read_text(encoding="utf-8"))
    master = read_json(ENV / "cluster_spark_master_20261120.json")
    monitor_path = BENCH / "E3/monitor/20261129T110542Z_a5ccab6.json"
    monitor = read_json(monitor_path)
    e3 = read_json(BENCH / "E3" / monitor["result_file"])
    workers = {worker["host"].split(".")[0]: worker for worker in master["workers"] if worker["state"] == "ALIVE"}
    placement = read_json(RESULTS / "cluster/ingest_placement/20261127T072012Z_fda2b08.json")
    nodes = []
    for node, host in zip(e3["config"]["workers"], e3["config"]["worker_hosts"], strict=True):
        worker = workers[host]
        measure = monitor["nodes"][node]["first_run"]
        assigned = placement["metrics"]["nodes"][node]
        assert assigned["planned_files"] == assigned["on_planned_node_size_match"]
        nodes.append({"id": node, "hostname": worker["host"], "cores": worker["cores"], "state": worker["state"],
                      "workerMemoryMiB": worker["memory"], "cpu": measure["cpu_pct_mean"], "ram": measure["mem_used_gb_max"],
                      "netRxMB": measure["net_recv_mb"], "netTxMB": measure["net_sent_mb"],
                      "files": assigned["planned_files"], "bytes": assigned["planned_bytes"],
                      "services": compose_services("node1.yaml" if node == "node-1" else "worker.yaml")})
    trace_path = ROOT / "logs/monitor/e3_node-2.csv"
    first = e3["metrics"]["first_run"]
    start = datetime.fromisoformat(first["start_utc"].replace("Z", "+00:00"))
    end = datetime.fromisoformat(first["end_utc"].replace("Z", "+00:00"))
    trace = []
    if trace_path.is_file():
        for row in csv_rows(trace_path):
            at = datetime.fromisoformat(row["ts_utc"].replace("Z", "+00:00"))
            if start <= at <= end:
                trace.append({"at": row["ts_utc"], "cpu": float(row["cpu_pct"]), "ram": float(row["mem_used_gb"])})
    return {"hdfs": hdfs, "nodes": nodes, "workerAt": "2026-11-20",
            "workerSource": "results/cluster/env/cluster_spark_master_20261120.json",
            "monitorAt": e3["timestamp_utc"], "monitorSource": monitor_path.relative_to(ROOT).as_posix(),
            "trace": trace, "traceSource": trace_path.relative_to(ROOT).as_posix(),
            "storage": {"source": "results/cluster/ingest_placement/20261127T072012Z_fda2b08.json",
                        "at": placement["timestamp_utc"], "path": placement["config"]["hdfs_path"], "replication": 1,
                        "bytes": sum(node["bytes"] for node in nodes), "files": sum(node["files"] for node in nodes)}}


def batch_runs():
    folder = BENCH / "E5"
    runs = []
    reference = []
    prepares = {path.name: read_json(path)["config"] for path in (folder / "prepare").glob("*.json")}
    for row in csv_rows(folder / "summary.csv"):
        if row["used_in_break_even"] != "True" or row["status"] != "ok":
            continue
        common = {"id": row["result_file"], "model": row["model"], "stations": int(row["n_stations"]),
                  "throughput": float(row["windows_per_s_mean"])}
        record = read_json(folder / row["result_file"])
        config, metrics = record["config"], record["metrics"]
        prepare = prepares.get(Path(config["prepare_file"]).name) if config.get("prepare_file") else None
        if prepare is None or prepare["out"] != config["hdfs_windows"]:
            continue
        # Compare the same model and prepared workload. Storage/execution engines differ by design in E5.
        workload = [prepare["features"], config["prepare_station_sha1"], config["last_n"], config["n_windows"],
                    config["batch_size"], prepare["lookback"], prepare["horizon"]]
        common["workload"] = "|".join(map(str, workload)) if config["prepare_station_sha1"] else None
        if row["engine"] == "single":
            reference.append({**common, "at": record["timestamp_utc"]})
            continue
        history_path = folder / "history" / f"{config['spark_app_id']}.json"
        history = read_json(history_path) if history_path.is_file() else {}
        totals = {item["host"].split(".")[0]: item for item in history.get("by_host", [])}
        executor_counts = {}
        for executor in history.get("executors", []):
            if executor["id"] != "driver":
                host = executor["host"].split(".")[0]
                executor_counts[host] = executor_counts.get(host, 0) + 1
        last = metrics["runs"][-1]
        runs.append({**common, "at": record["timestamp_utc"], "nodeCount": config["n_nodes"],
                     "workers": [{"id": node, "host": host, "tasks": totals.get(host, {}).get("totalTasks"),
                                  "executors": executor_counts.get(host)} for node, host in zip(config["workers"], config["worker_hosts"], strict=True)],
                     "windows": config["n_windows"], "partitions": config["n_tasks"], "files": config["n_files"],
                     "batch": config["batch_size"], "lookback": prepare["lookback"], "horizon": prepare["horizon"],
                     "meanSeconds": metrics["summary"]["job_seconds"]["mean"], "measured": metrics["summary"]["job_seconds"]["n_measured"],
                     "replay": {"seconds": last["metrics"]["job_seconds"], "windows": last["metrics"]["n_windows"],
                                "throughput": last["metrics"]["windows_per_s"], "start": last["start_utc"], "end": last["end_utc"]},
                     "app": config["spark_app_id"], "input": config["hdfs_windows"], "output": config["pred_path"],
                     "historyAt": history.get("fetched_utc")})
    return {"spark": runs, "single": reference}


def highlights():
    e7 = [row for row in csv_rows(BENCH / "E7/summary.csv") if row["engine"] == "stream" and row["kept_up_all"] == "True"]
    stream = max(e7, key=lambda row: int(row["speedup"]))
    e8 = {r["engine"]: float(r["mean_seconds"]) for r in csv_rows(BENCH / "E8/summary.csv") if r["level"] == "5"}
    x3 = csv_rows(BENCH / "X3/summary.csv")
    max_x3 = max(x3, key=lambda row: int(row["n_tokens"]))
    comparison = csv_rows(RESULTS / "models/vietnam/summary/model_comparison.csv")
    horizons = sorted({int(row["horizon_days"]) for row in comparison})
    winners = [min((row for row in comparison if int(row["horizon_days"]) == h), key=lambda row: float(row["mse_norm"]))
               for h in horizons]
    return {"e7": {"rate": float(stream["throughput_msg_s_mean"]), "p95": float(stream["latency_p95_s_mean"]),
                   "speedup": int(stream["speedup"])}, "e8": {**e8, "ratio": e8["mapreduce"] / e8["spark"]},
            "x3": {"tokens": int(max_x3["n_tokens"]), "stations": int(max_x3["n_stations"]), "horizon": int(max_x3["horizon"])},
            "models": len({row["model"] for row in comparison}),
            "winners": [{key: row[key] for key in ("model", "horizon_days", "mse_norm")} for row in winners]}


if __name__ == "__main__":
    stations, meta = station_data()
    archive = {"cluster": cluster_snapshot(), "batch": batch_runs(), "highlights": highlights(),
               "stations": stations, "dataset": {"tokens": len(meta["columns"]), "steps": meta["n_steps"],
                                                 "hours": meta["step_hours"], "from": meta["start"], "to": meta["end"]}}
    stream = stream_replay(ROOT / "logs/stream/stream_p7t3_r1")
    for name, data in (("archive.json", archive), ("recorded-stream.json", stream)):
        path = Path(__file__).parent / "src" / name
        path.write_text(json.dumps(data, allow_nan=False, ensure_ascii=False, separators=(",", ":")) + "\n",
                        encoding="utf-8")
        print(path)
