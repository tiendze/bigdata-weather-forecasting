"""Tổng hợp kết quả Spatial iTransformer và kiểm tra điều kiện đối chứng trên tập VN."""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
from statistics import mean

from bdwf.common.channels import CHANNELS
from bdwf.common.splits import HORIZONS_VN, LOOKBACK, SPLITS, STEP_HOURS


Record = tuple[Path, dict]
Pair = tuple[Record, Record]
_VARIANTS = {"P-V2": "position", "P-V3": "distance"}
_MATCH_FIELDS = ("data_meta_commit", "horizon", "lookback", "seed", "stations", "n_stations", "train")


def _read(path: Path) -> Record:
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(record, dict):
            raise ValueError("bản ghi phải là object JSON")
    except (OSError, ValueError) as exc:
        raise ValueError(f"Không đọc được bản ghi {path}: {exc}") from exc
    return path, record


def _legacy_index(results_dir: Path, kind: str, models: set[str]) -> dict[tuple[str, int], Record]:
    index = results_dir / "models/vietnam/summary" / f"{kind}.csv"
    records = {}
    with index.open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            model = row["model"]
            if model not in models:
                continue
            horizon = int(row["horizon"])
            source = row["result_file"].strip()
            if not source:
                raise ValueError(f"Chỉ mục {index} thiếu đường dẫn cho {model}, horizon {horizon}")
            path = Path(source)
            if not path.is_absolute():
                path = results_dir / (Path(*path.parts[1:]) if path.parts[0] == "results" else path)
            p, record = _read(path)
            key = (model, horizon)
            experiment = "vn_accuracy" if kind == "accuracy" else "E4"
            record_key = (record["config"]["model"], record["config"]["horizon"])
            if key in records or record_key != key or record["experiment"] != experiment:
                raise ValueError(f"Chỉ mục {index} trùng hoặc trỏ sai bản ghi: {p}")
            records[key] = (p, record)
    return records


def _pair(accuracy: Record, cost: Record) -> Pair:
    ap, a = accuracy
    cp, c = cost
    if a["config"] != c["config"] or a["metrics"]["n_points"] != c["metrics"]["n_points"]:
        raise ValueError(f"Bản ghi accuracy và cost không khớp: {ap}, {cp}")
    return accuracy, cost


def _spatial_runs(directory: Path) -> dict[tuple[str, int], list[Pair]]:
    indexed = {}
    for kind in ("accuracy", "cost"):
        by_id = {}
        for path in sorted((directory / kind).glob("*.json")):
            p, record = _read(path)
            config = record["config"]
            model, run_id = config["model"], config["run_id"]
            if (not run_id or run_id in by_id or model not in _VARIANTS
                    or config["variant"] != _VARIANTS[model] or record["experiment"] != f"vn_spatial_{kind}"):
                raise ValueError(f"Bản ghi Spatial sai loại hoặc trùng run_id: {p}")
            by_id[run_id] = (p, record)
        indexed[kind] = by_id
    grouped: dict[tuple[str, int], list[Pair]] = {}
    for run_id in indexed["accuracy"].keys() & indexed["cost"].keys():
        pair = _pair(indexed["accuracy"][run_id], indexed["cost"][run_id])
        cfg = pair[0][1]["config"]
        grouped.setdefault((cfg["model"], cfg["horizon"]), []).append(pair)
    return grouped


def _check_protocol(candidate: Pair, baseline: Pair, *, spatial: bool) -> None:
    path, actual = candidate[0]
    _, expected = baseline[0]
    cfg, base = actual["config"], expected["config"]
    differences = [key for key in _MATCH_FIELDS if cfg[key] != base[key]]
    if actual["metrics"]["n_points"] != expected["metrics"]["n_points"]:
        differences.append("n_points")
    if spatial:
        columns = base.get("columns", [f"{station}__{channel}" for station in base["stations"] for channel in CHANNELS])
        splits = base.get("splits", {name: list(bounds) for name, bounds in SPLITS.items()})
        for key, value in (("columns", columns), ("splits", splits), ("hparams", base["hparams"]), ("network", base["network"])):
            if cfg.get(key) != value:
                differences.append(key)
    if differences:
        raise ValueError(f"{path} lệch điều kiện đối chứng: {', '.join(differences)}")


def _latest_compatible(candidates: list[Pair], baseline: Pair, key: tuple[str, int]) -> Pair:
    if not candidates:
        raise ValueError(f"Thiếu cặp bản ghi Spatial cho {key[0]}, horizon {key[1]}")
    ordered = sorted(candidates, key=lambda pair: (pair[1][1]["timestamp_utc"], pair[1][0].as_posix()), reverse=True)
    problems = []
    for pair in ordered:
        try:
            _check_protocol(pair, baseline, spatial=True)
        except ValueError as exc:
            problems.append(str(exc))
        else:
            return pair
    raise ValueError(f"Không có lượt phù hợp cho {key}: {problems[0]}")


def _runtime_signature(record: dict) -> tuple:
    env, metrics = record["env"], record["metrics"]
    return (env.get("gpu"), env.get("packages", {}).get("torch"), metrics.get("device"), metrics.get("batch_size"))


def _row(model: str, pair: Pair, baseline: Pair) -> dict:
    ((ap, a), (cp, c)) = pair
    base_a, base_c = baseline[0][1], baseline[1][1]
    cfg, metrics, cost = a["config"], a["metrics"], c["metrics"]
    bm, bc = base_a["metrics"], base_c["metrics"]
    rmse = metrics["per_variable"]["temperature"]["rmse_phys"]
    base_rmse = bm["per_variable"]["temperature"]["rmse_phys"]
    speed = _runtime_signature(c)
    comparable = all(value is not None for value in speed) and speed == _runtime_signature(base_c)
    unrecorded = [field for field in ("columns", "splits") if field not in base_a["config"]]
    protocol_note = ("P-V1 lacks " + ", ".join(unrecorded) + "; compared using VN pipeline defaults") if unrecorded else ""
    return {
        "model": model, "horizon": cfg["horizon"], "horizon_days": cfg["horizon"] * STEP_HOURS // 24,
        "seed": cfg["seed"], "n_stations": cfg["n_stations"], "n_points": metrics["n_points"],
        "mse_norm": metrics["mse_norm"], "mse_delta_pct": 100 * (metrics["mse_norm"] / bm["mse_norm"] - 1),
        "temperature_rmse_c": rmse, "temperature_rmse_delta_c": rmse - base_rmse,
        "n_params": cost["n_params"], "epochs_run": cost["epochs_run"],
        "sec_per_epoch_mean": mean(cost["sec_per_epoch"]), "train_seconds_total": cost["train_seconds_total"],
        "wall_seconds_total": cost.get("wall_seconds_total"), "peak_gpu_mem_mb": cost["peak_gpu_mem_mb"],
        "network_windows_per_s": cost["network_windows_per_s"], "gpu": speed[0], "torch": speed[1],
        "device": speed[2], "batch_size": speed[3], "speed_comparable": str(comparable).lower(),
        "throughput_delta_pct": 100 * (cost["network_windows_per_s"] / bc["network_windows_per_s"] - 1) if comparable else "",
        "data_meta_commit": cfg["data_meta_commit"], "git_commit": a["git_commit"],
        "baseline_metadata_note": protocol_note, "accuracy_file": ap.as_posix(), "cost_file": cp.as_posix(),
    }


def write_summary(results_dir: Path, *, include_baselines: bool = False) -> Path:
    """Ghi ma trận Spatial hoàn chỉnh, tùy chọn thêm A và B để dùng trong báo cáo."""
    results_dir = Path(results_dir)
    directory = results_dir / "models/vietnam/spatial"
    models = {"A", "B", "P"} if include_baselines else {"P"}
    acc = _legacy_index(results_dir, "accuracy", models)
    cost = _legacy_index(results_dir, "cost", models)
    spatial = _spatial_runs(directory / "runs")

    def legacy(model: str, horizon: int) -> Pair:
        key = (model, horizon)
        if key not in acc or key not in cost:
            raise ValueError(f"Thiếu cặp kết quả cũ cho {model}, horizon {horizon}")
        return _pair(acc[key], cost[key])

    rows = []
    for horizon in HORIZONS_VN:
        base = legacy("P", horizon)
        cfg = base[0][1]["config"]
        if cfg["lookback"] != LOOKBACK or cfg["seed"] != 2021:
            raise ValueError(f"Đối chứng P-V1 horizon {horizon} không dùng look-back {LOOKBACK}, seed 2021")
        if include_baselines:
            for model in ("A", "B"):
                pair = legacy(model, horizon)
                _check_protocol(pair, base, spatial=False)
                rows.append(_row(model, pair, base))
        rows.append(_row("P-V1", base, base))
        for model in _VARIANTS:
            key = (model, horizon)
            rows.append(_row(model, _latest_compatible(spatial.get(key, []), base, key), base))

    target = directory / ("comparison.csv" if include_baselines else "summary.csv")
    with target.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", type=Path, default=Path("results"))
    parser.add_argument("--include-baselines", action="store_true", help="thêm A và B vào comparison.csv")
    args = parser.parse_args(argv)
    try:
        path = write_summary(args.results_dir, include_baselines=args.include_baselines)
    except (OSError, ValueError, KeyError) as exc:
        parser.exit(1, f"Spatial VN: {exc}\n")
    print(f"Đã ghi {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
