"""Read bounded, local copies of the forecast sinks for the dashboard."""

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import median
import json
import math


ROOT = Path(__file__).resolve().parents[1]
GRID = ROOT / "data/vn_3h_grid"
STATS = ROOT / "data/vn_3h_stats.json"
CHANNELS = ("temperature", "dew_point_temperature", "relative_humidity", "pressure", "wind_speed",
            "wind_dir_sin", "wind_dir_cos", "visibility")
VISIBLE_CHANNELS = tuple(channel for channel in CHANNELS if not channel.startswith("wind_dir_"))
STEP = timedelta(hours=3)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def as_utc(value):
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def epoch_utc(value):
    return as_utc(datetime.fromtimestamp(value, timezone.utc))


def physical(value, stats):
    value = value * stats["std"] + stats["mean"] if stats else value
    return round(value, 3) if math.isfinite(value) else None


def parquet_rows(path, columns, latest_files=None):
    import pyarrow.parquet as parquet

    if path.is_file():
        parts = [path]
    else:
        parts = sorted(path.glob("part-*.parquet"), key=lambda file: file.stat().st_mtime, reverse=True)
    return [row for part in parts[:latest_files] for row in parquet.read_table(part, columns=columns).to_pylist()]


def stream_replay(run, stats_path=STATS, grid=GRID, *, station=None, limit=60, latest_files=None):
    import pyarrow.parquet as parquet

    stats = read_json(stats_path)
    columns = ["station", "ts_last", "horizon", "y", "sent_at", "processed_at", "batch_id", "warmup"]
    forecasts = [row for row in parquet_rows(run / "predictions", columns, latest_files) if not row["warmup"]]
    by_station = defaultdict(dict)
    for row in sorted(forecasts, key=lambda item: item["processed_at"]):
        if station is None or row["station"] == station:
            by_station[row["station"]][row["ts_last"]] = row
    selected = [row for rows in by_station.values() for _, row in sorted(rows.items())[-limit:]]
    progress = read_progress(run / "progress.jsonl")
    started_file = run / "started.json"
    started = read_json(started_file).get("started_at_utc") if started_file.is_file() else None
    actual = {}
    if selected and grid.exists():
        grid_columns = ["station", "ts", *VISIBLE_CHANNELS, *(f"mask_{key}" for key in VISIBLE_CHANNELS)]
        earliest = min(row["ts_last"] for row in selected) + STEP
        latest = max(row["ts_last"] for row in selected) + STEP
        rows = parquet.read_table(grid, columns=grid_columns, filters=[
            ("station", "in", list(by_station)), ("ts", ">=", earliest), ("ts", "<=", latest),
        ]).to_pylist()
        actual = {(row["station"], row["ts"]): row for row in rows}

    series = defaultdict(list)
    latencies = defaultdict(list)
    for row in forecasts:
        latencies[row["batch_id"]].append(row["processed_at"] - row["sent_at"])
    for row in selected:
        key = row["station"]
        target = row["ts_last"] + STEP
        observed = actual.get((key, target), {})
        values = {}
        for channel in VISIBLE_CHANNELS:
            stat = stats.get(f"{key}__{channel}")
            value = observed.get(channel)
            values[channel] = [
                round(value, 3) if value is not None and observed[f"mask_{channel}"] and math.isfinite(value) else None,
                physical(row["y"][CHANNELS.index(channel)], stat) if stat else None,
            ]
        series[key].append({"target": as_utc(target), "observation": as_utc(row["ts_last"]),
                            "sent": epoch_utc(row["sent_at"]), "processed": epoch_utc(row["processed_at"]),
                            "latency": round(row["processed_at"] - row["sent_at"], 3),
                            "batch": row["batch_id"], "values": values})
    batches = []
    for item in progress:
        samples = latencies[item["batchId"]]
        batches.append({"id": item["batchId"], "time": item["timestamp"], "records": item["numInputRows"],
                        "rate": item["processedRowsPerSecond"], "durationMs": item.get("durationMs", {}).get("triggerExecution"),
                        "forecasts": len(samples) if latest_files is None else None,
                        "latency": median(samples) if samples and latest_files is None else None})
    return {"run": run.name, "series": series, "batches": batches, "startedAt": started,
            "recordedAt": epoch_utc(max(row["processed_at"] for row in forecasts)) if forecasts else None,
            "partialForecasts": latest_files is not None}


def read_progress(path):
    if not path.is_file():
        return []
    # The writer may still be appending a line when this snapshot is read.
    content = path.read_bytes()
    complete_lines = content.splitlines() if content.endswith(b"\n") else content.splitlines()[:-1]
    return [json.loads(line) for line in complete_lines[-200:] if line.strip()]


def batch_sample(path, lookback, stats_path=None):
    stats = read_json(stats_path) if stats_path else {}
    rows = parquet_rows(path, ["station", "t_start", "horizon", "y"], latest_files=1)
    data = defaultdict(dict)
    for row in rows[:1500]:
        station = row["station"]
        origin = row["t_start"] + STEP * (lookback - 1)
        steps = []
        for index in range(row["horizon"]):
            values = {channel: physical(row["y"][index * len(CHANNELS) + CHANNELS.index(channel)],
                                        stats.get(f"{station}__{channel}")) for channel in VISIBLE_CHANNELS}
            steps.append({"target": as_utc(origin + STEP * (index + 1)), "values": values})
        if len(data[station]) < 8:
            data[station][as_utc(origin)] = {"steps": steps, "physical": [key for key in VISIBLE_CHANNELS
                                                                      if f"{station}__{key}" in stats]}
        if len(data) >= 8:
            break
    return {"series": data}
