"""Code nhóm viết (không thuộc thuml).

CLI huấn luyện + chấm điểm Baseline A / B / Proposed trên tập Việt Nam (FR-ML-3..7, E4):

    python -m bdwf.ml.run_vn --model {A,B,P} --horizon H [--lookback 96] [--data data/vn_3h]
        [--stations all|N] [--out checkpoints] [--epochs E] [--device cuda|cpu] [--save-preds]

A = iTransformer theo trạm, B = DLinear theo trạm (StationWindowDataset); P = iTransformer gộp trạm
(WideWindowDataset). Cả ba chấm test bằng `score()` trên bố cục wide, cùng mask, cùng z-score.
Ghi hai file kết quả: `vn_accuracy` (độ chính xác) và `E4` (chi phí), và export CPU
(`model.ts`, `state_dict.pt`, `config.json`) vào `<out>/<role>_h<H>_l<L>/` (xem export.py).
"""
from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from pathlib import Path

import numpy as np
import torch

from bdwf.common.splits import LOOKBACK
from bdwf.common.results import write_result
from bdwf.common.timing import Timer
from bdwf.ml.evaluate import score, station_to_wide
from bdwf.ml.export import export_checkpoint
from bdwf.ml.models import build_model, load_config
from bdwf.ml.train import TrainConfig, measure_inference, predict, set_seed, train
from bdwf.ml.vn_data import (StationWindowDataset, WideWindowDataset, load_vn_arrays,
                             top_stations_by_coverage)

# vai trò -> (mô hình TSLib, Dataset)
ROLES = {"A": ("itransformer", StationWindowDataset),
         "B": ("dlinear", StationWindowDataset),
         "P": ("itransformer", WideWindowDataset)}


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="bdwf.ml.run_vn", description=__doc__.splitlines()[2])
    p.add_argument("--model", choices=sorted(ROLES), required=True)
    p.add_argument("--horizon", type=int, required=True)
    p.add_argument("--lookback", type=int, default=LOOKBACK)
    p.add_argument("--data", default="data/vn_3h")
    p.add_argument("--stations", default="all", help="all hoặc N: N trạm có coverage cao nhất")
    p.add_argument("--out", default="checkpoints")
    p.add_argument("--epochs", type=int, default=None, help="mặc định theo config/vn_models.yaml")
    p.add_argument("--device", default="cuda", choices=["cuda", "cpu"])
    p.add_argument("--save-preds", action="store_true")
    p.add_argument("--results-dir", default="results")
    p.add_argument("--seed", type=int, default=None, help="mặc định theo config/vn_models.yaml (2021)")
    p.add_argument("--num-workers", type=int, default=None,
                   help="số worker DataLoader, không ảnh hưởng kết quả; mặc định theo config/vn_models.yaml")
    return p


def main(argv: list[str] | None = None) -> Path:
    """Chạy một cấu hình; trả về đường dẫn file kết quả `vn_accuracy`."""
    args = _parser().parse_args(argv)
    cfg_all = load_config()
    tcfg = cfg_all["train"]["params"]
    net, ds_cls = ROLES[args.model]
    hparams = cfg_all[net]["params"]

    data_dir = Path(args.data)
    meta = json.loads((data_dir / "meta.json").read_text(encoding="utf-8"))
    stations = None
    if args.stations != "all":
        stations = top_stations_by_coverage(data_dir / "coverage.json", int(args.stations))
    arr = load_vn_arrays(data_dir, stations)
    n_stations, n_ch = len(arr.stations), len(arr.channels)

    L, H = args.lookback, args.horizon
    train_ds, val_ds, test_ds = (ds_cls(arr, s, L, H) for s in ("train", "val", "test"))
    n_channels = len(arr.columns) if args.model == "P" else n_ch

    train_cfg = TrainConfig(
        epochs=args.epochs if args.epochs is not None else tcfg["epochs"], lr=tcfg["lr"],
        batch_size=tcfg["batch_size"], patience=tcfg["patience"],
        seed=args.seed if args.seed is not None else tcfg["seed"], device=args.device,
        num_workers=args.num_workers if args.num_workers is not None else tcfg["num_workers"])

    set_seed(train_cfg.seed)
    model = build_model(net, n_channels, L, H, hparams)
    with Timer() as t_train:
        res = train(model, train_ds, val_ds, train_cfg)

    # Tên chuẩn `<role>_h<H>_l<L>` (Task 5/6 và bố cục HDFS dựa vào) chỉ cho lần chạy chuẩn
    # (--stations all, seed 2021); lần chạy khác thêm hậu tố để không ghi đè.
    run_name = f"{args.model}_h{H}_l{L}"
    if args.stations != "all":
        run_name += f"_s{args.stations}"
    if train_cfg.seed != tcfg["seed"]:
        run_name += f"_seed{train_cfg.seed}"
    run_dir = Path(args.out) / run_name
    run_dir.mkdir(parents=True, exist_ok=True)
    ckpt = run_dir / "best_state.pt"
    torch.save(res.best_state, ckpt)

    pred, y, m = predict(model, test_ds, train_cfg.batch_size, args.device)
    if args.model != "P":  # A/B: (N·S, H, K) -> wide (N, H, S·K)
        pred, y, m = (station_to_wide(a, n_stations) for a in (pred, y, m))
    sc = score(pred, y, m, arr.mean, arr.std, arr.columns)
    if args.save_preds:
        np.savez_compressed(run_dir / "test_preds.npz", pred=pred, target=y, mask=m)

    config = {"model": args.model, "network": net, "horizon": H, "lookback": L, "seed": train_cfg.seed,
              "stations": arr.stations, "n_stations": n_stations, "data_dir": str(data_dir),
              "data_meta_commit": meta["git_commit"], "hparams": hparams, "train": asdict(train_cfg),
              "device": args.device, "stations_arg": args.stations}
    notes = f"checkpoint: {ckpt.as_posix()}"
    acc_path = write_result(
        "vn_accuracy", config,
        {"mse_norm": sc["mse_norm"], "mae_norm": sc["mae_norm"], "n_points": sc["n_points"],
         "per_variable": sc["per_variable"], "best_val_loss": res.best_val_loss,
         "epochs_run": res.epochs_run,
         "epoch_history": res.history, "best_epoch": res.best_epoch},
        out_dir=args.results_dir, notes=notes)

    inf = measure_inference(model, test_ds, train_cfg.batch_size, args.device)
    write_result(
        "E4", config,
        {"n_params": res.n_params, "sec_per_epoch": res.sec_per_epoch, "epochs_run": res.epochs_run,
         "train_seconds_total": sum(res.sec_per_epoch), "wall_seconds_total": t_train.seconds,
         "n_points": sc["n_points"], "n_train_samples": len(train_ds), "peak_gpu_mem_mb": res.peak_gpu_mem_mb,
         "latency_ms_per_batch": inf["latency_ms_per_batch"], "samples_per_s": inf["samples_per_s"],
         "network_windows_per_s": inf["samples_per_s"] / (n_stations if args.model != "P" else 1),
         "device": inf["device"], "batch_size": inf["batch_size"]},
        out_dir=args.results_dir, notes=notes)
    # Export CPU (FR-ML-9) chạy SAU khi đã ghi kết quả, để export lỗi không làm mất lần huấn luyện.
    # Từ trọng số tốt nhất (train() đã nạp lại best_state vào model): một batch test thật làm ví dụ trace.
    example = torch.stack([test_ds[i][0] for i in range(min(2, len(test_ds)))])
    export_checkpoint(model, {
        "model": net, "role": args.model, "n_channels": n_channels, "lookback": L, "horizon": H,
        "hparams": hparams, "channels": arr.channels, "columns": arr.columns, "stations": arr.stations,
        "mean": arr.mean.tolist(), "std": arr.std.tolist(), "data_meta_commit": meta["git_commit"],
        "seed": train_cfg.seed}, run_dir, example)
    return acc_path


if __name__ == "__main__":
    main()
