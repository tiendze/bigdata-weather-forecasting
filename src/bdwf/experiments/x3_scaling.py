"""Đo độ chính xác và chi phí khi tăng số trạm trên tập X3 lưới 1 giờ."""
from __future__ import annotations

import argparse
import csv
import json
from collections.abc import Sequence
from pathlib import Path
from statistics import mean
from tempfile import TemporaryDirectory
from uuid import uuid4

from bdwf.common.results import result_files, write_result
from bdwf.experiments.plots import _pyplot, _save


_X3 = Path("benchmarks/X3")


def token_ladder(n_available: int) -> list[int]:
    """Các mức số trạm tăng dần, kết thúc bằng toàn bộ số trạm có sẵn."""
    if n_available < 1:
        raise ValueError("Cần ít nhất một trạm")
    levels = [level for level in (6, 12) if level < n_available]
    level = 25
    while level < n_available:
        levels.append(level)
        level *= 2
    return [*levels, n_available]


def _read(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def make_run_plan(data: Path, models: Sequence[str], levels: Sequence[int] | None = None) -> list[dict]:
    from bdwf.ml.vn_data import rank_stations

    meta = _read(data / "meta.json")
    if meta.get("scope") != "region" or meta.get("step_hours") != 1:
        raise ValueError("X3 cần tập vùng có lưới 1 giờ")
    ranked = rank_stations(_read(data / "coverage.json"))
    if set(ranked) != set(meta["stations"]) or len(ranked) != len(meta["stations"]):
        raise ValueError("Danh sách trạm giữ lại trong coverage.json không khớp meta.json")
    selected = list(levels) if levels is not None else token_ladder(len(ranked))
    if not selected or selected != sorted(set(selected)) or selected[0] < 1 or selected[-1] > len(ranked):
        raise ValueError(f"--levels phải tăng dần và nằm trong 1–{len(ranked)}")
    return [{"model": model, "n_stations": n, "n_tokens": n * len(meta["channels"]),
             "stations": ranked[:n], "score_stations": ranked[:selected[0]],
             "data_meta_commit": meta["git_commit"], "splits": meta.get("splits")}
            for n in selected for model in dict.fromkeys(models)]


def _train(plan: list[dict], args: argparse.Namespace) -> str:
    import torch

    from bdwf.ml.run_vn import main as train

    if args.device == "cuda" and not torch.cuda.is_available():
        raise ValueError("CUDA chưa sẵn sàng để chạy X3")
    session = uuid4().hex
    directory = args.results_dir / _X3 / "runs"
    print(f"Phiên X3: {session}", flush=True)
    for item in plan:
        config = {**item, "session": session, "data": str(args.data), "horizon": args.horizon,
                  "lookback": 96, "seed": args.seed, "epochs_cap": args.epochs, "device": args.device}
        print(f"{item['model']}: {item['n_stations']} trạm, {item['n_tokens']} token", flush=True)
        with TemporaryDirectory(prefix="bdwf-x3-") as work:
            cmd = ["--model", item["model"], "--data", str(args.data), "--stations", str(item["n_stations"]),
                   "--score-stations", str(len(item["score_stations"])), "--horizon", str(args.horizon),
                   "--lookback", "96", "--seed", str(args.seed), "--device", args.device,
                   "--out", str(args.checkpoints / session), "--results-dir", work]
            if args.epochs is not None:
                cmd.extend(["--epochs", str(args.epochs)])
            try:
                accuracy = _read(train(cmd))
            except torch.cuda.OutOfMemoryError as exc:
                if args.device != "cuda":
                    raise
                metrics = {"oom": True, "error": str(exc)}
            else:
                (cost_path,) = result_files(work, "E4")
                cost = _read(cost_path)
                if (accuracy["config"] != cost["config"] or accuracy["config"]["score_stations"] != item["score_stations"]
                        or accuracy["metrics"]["n_points"] != cost["metrics"]["n_points"]):
                    raise ValueError("Bản ghi train X3 không khớp nhóm trạm chấm điểm")
                if item.get("splits") is not None and accuracy["config"]["splits"] != item["splits"]:
                    raise ValueError("Bản ghi train X3 không khớp mốc chia dữ liệu")
                metrics = {**cost["metrics"], **accuracy["metrics"], "oom": False}
                config["train"] = accuracy["config"]["train"]
        if metrics["oom"]:
            torch.cuda.empty_cache()
        path = write_result("X3", config, metrics, result_dir=directory)
        print(f"Đã ghi {path}", flush=True)
    return session


def write_summary(results_dir: Path, session: str | None = None) -> Path:
    directory = results_dir / _X3
    records = [(path, _read(path)) for path in sorted((directory / "runs").glob("*.json"))]
    if not records:
        raise ValueError("Chưa có bản ghi chạy X3")
    session = session or max(records, key=lambda item: item[1]["timestamp_utc"])[1]["config"]["session"]
    records = [(path, r) for path, r in records if r["config"]["session"] == session]
    if not records:
        raise ValueError(f"Không tìm thấy phiên X3 {session}")
    fields = ("score_stations", "data_meta_commit", "seed", "horizon", "lookback", "splits")
    expected = records[0][1]["config"]
    keys = {(r["config"]["n_stations"], r["config"]["model"]) for _, r in records}
    if len(keys) != len(records) or any(r["config"].get(name) != expected.get(name) for _, r in records for name in fields):
        raise ValueError("Phiên X3 chứa cấu hình trùng hoặc khác điều kiện chấm điểm")
    points = {r["metrics"]["n_points"] for _, r in records if not r["metrics"]["oom"]}
    if len(points) > 1:
        raise ValueError("n_points không khớp giữa các lượt X3 dù dùng cùng trạm chấm điểm")

    rows = []
    for source, r in sorted(records, key=lambda item: (item[1]["config"]["n_stations"], item[1]["config"]["model"])):
        cfg, metrics = r["config"], r["metrics"]
        epochs = metrics.get("sec_per_epoch")
        rows.append({"session": session, "model": cfg["model"], "n_stations": cfg["n_stations"],
                     "n_tokens": cfg["n_tokens"], "n_score_stations": len(cfg["score_stations"]),
                     "horizon": cfg["horizon"], "seed": cfg["seed"], "oom": str(metrics["oom"]).lower(),
                     "mse_norm": metrics.get("mse_norm"), "n_points": metrics.get("n_points"),
                     "sec_per_epoch_mean": mean(epochs) if epochs else None,
                     "peak_gpu_mem_mb": metrics.get("peak_gpu_mem_mb"),
                     "network_windows_per_s": metrics.get("network_windows_per_s"), "result_file": source.as_posix()})
    path = directory / "summary.csv"
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    return path


def plot_summary(results_dir: Path, session: str | None = None) -> tuple[Path, Path]:
    with write_summary(results_dir, session).open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    plt = _pyplot()
    fig_acc, accuracy = plt.subplots(figsize=(7, 4))
    fig_cost, cost = plt.subplots(1, 3, figsize=(13, 4))
    metrics = [(accuracy, "mse_norm", "MSE chuẩn hóa trên nhóm trạm chung"),
               (cost[0], "sec_per_epoch_mean", "Giây mỗi epoch"), (cost[1], "peak_gpu_mem_mb", "Bộ nhớ GPU đỉnh (MB)"),
               (cost[2], "network_windows_per_s", "Cửa sổ mạng / giây")]
    for axis, field, title in metrics:
        for name in dict.fromkeys(row["model"] for row in rows):
            observed = [(int(r["n_tokens"]), float(r[field])) for r in rows if r["model"] == name and r[field]]
            if observed:
                axis.plot(*zip(*observed), marker="o", label=name)
        oom = sorted({int(r["n_tokens"]) for r in rows if r["oom"] == "true"})
        if oom:
            axis.scatter(oom, [0.04] * len(oom), transform=axis.get_xaxis_transform(), marker="x", color="red", label="OOM")
        if axis.get_legend_handles_labels()[0]:
            axis.legend()
        axis.set(xlabel="Số token", title=title)
    paths = results_dir / "figures/x3_accuracy.png", results_dir / "figures/x3_cost.png"
    _save(fig_acc, paths[0])
    _save(fig_cost, paths[1])
    return paths


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="huấn luyện các mức X3 trên một máy")
    run.add_argument("--data", type=Path, required=True)
    run.add_argument("--models", nargs="+", choices=("P", "A", "B"), default=["P"])
    run.add_argument("--levels", nargs="+", type=int)
    run.add_argument("--horizon", type=int, choices=(24, 48, 120, 168), default=24)
    run.add_argument("--seed", type=int, default=2021)
    run.add_argument("--epochs", type=int)
    run.add_argument("--device", choices=("cuda", "cpu"), default="cuda")
    run.add_argument("--checkpoints", type=Path, default=Path("checkpoints/x3"))
    plot = commands.add_parser("plot", help="tạo bảng CSV và hình từ bản ghi đã có")
    plot.add_argument("--session")
    for command in (run, plot):
        command.add_argument("--results-dir", type=Path, default=Path("results"))
    args = parser.parse_args(argv)
    try:
        if args.command == "run":
            plan = make_run_plan(args.data, tuple(args.models), args.levels)
            session = _train(plan, args)
            print(write_summary(args.results_dir, session))
        else:
            print(*plot_summary(args.results_dir, args.session), sep="\n")
    except (ValueError, OSError) as exc:
        parser.exit(1, f"X3: {exc}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
