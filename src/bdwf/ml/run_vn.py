"""Code nhóm viết (không thuộc thuml).

CLI huấn luyện + chấm điểm Baseline A / B / Proposed trên tập Việt Nam (FR-ML-3..7, E4):

    python -m bdwf.ml.run_vn --model {A,B,P} --horizon H [--lookback 96] [--data data/vn_3h]
        [--stations all|N] [--out checkpoints] [--epochs E] [--device cuda|cpu] [--save-preds]

A = iTransformer theo trạm, B = DLinear theo trạm (StationWindowDataset); P = iTransformer gộp trạm
(WideWindowDataset). Cả ba chấm test bằng `score()` trên bố cục wide, cùng mask, cùng z-score.
Ghi hai file kết quả: `vn_accuracy` (độ chính xác) và `E4` (chi phí), và export CPU
(`model.ts`, `state_dict.pt`, `config.json`) vào `<out>/<role>_h<H>_l<L>/` (xem export.py).

Với `--model P`, thêm `--spatial position|distance --station-metadata <CSV NOAA>` để chạy P-V2 hoặc P-V3.
Hai bản này ghi JSON dưới `models/vietnam/spatial/runs/` trong thư mục kết quả.
"""
from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from pathlib import Path
from uuid import uuid4

import numpy as np
import torch

from bdwf.common import splits
from bdwf.common.results import write_result
from bdwf.common.timing import Timer
from bdwf.ml.evaluate import score, station_to_wide
from bdwf.ml.export import export_checkpoint
from bdwf.ml.models import build_model, load_config
from bdwf.ml.spatial_metadata import load_spatial_metadata
from bdwf.ml.spatial_models import attach_spatial
from bdwf.ml.train import TrainConfig, measure_inference, predict, set_seed, train
from bdwf.ml.vn_data import (StationWindowDataset, WideWindowDataset, load_vn_arrays,
                             top_stations_by_coverage)

# vai trò -> (mô hình TSLib, Dataset)
ROLES = {"A": ("itransformer", StationWindowDataset),
         "B": ("dlinear", StationWindowDataset),
         "P": ("itransformer", WideWindowDataset)}
SPATIAL_ROLES = {"position": "P-V2", "distance": "P-V3"}


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="bdwf.ml.run_vn", description=__doc__.splitlines()[2])
    p.add_argument("--model", choices=sorted(ROLES), required=True)
    p.add_argument("--spatial", choices=SPATIAL_ROLES, help="chế độ thử nghiệm không gian của Proposed")
    p.add_argument("--station-metadata", type=Path, help="CSV danh sách trạm NOAA GHCNh, dùng với --spatial")
    p.add_argument("--horizon", type=int, required=True)
    p.add_argument("--lookback", type=int, default=splits.LOOKBACK)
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
    """Chạy một cấu hình và trả về đường dẫn JSON độ chính xác."""
    parser = _parser()
    args = parser.parse_args(argv)
    if args.spatial:
        if args.model != "P":
            parser.error("--spatial chỉ dùng với --model P")
        if args.station_metadata is None:
            parser.error("--spatial cần --station-metadata")
        if not args.station_metadata.is_file():
            parser.error(f"Không tìm thấy --station-metadata: {args.station_metadata}")
    elif args.station_metadata is not None:
        parser.error("--station-metadata cần --spatial")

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
    spatial = None
    role = args.model
    spatial_results = None
    run_id = None
    if args.spatial:
        try:
            spatial = load_spatial_metadata(args.station_metadata, arr.columns)
        except (OSError, ValueError) as exc:
            parser.error(f"--station-metadata: {exc}")
        role = SPATIAL_ROLES[args.spatial]
        run_id = uuid4().hex
        spatial_results = Path(args.results_dir) / "models/vietnam/spatial/runs"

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
    if spatial is not None:
        attach_spatial(model, spatial, args.spatial)
    with Timer() as t_train:
        res = train(model, train_ds, val_ds, train_cfg)

    # Tên chuẩn `<role>_h<H>_l<L>` (Task 5/6 và bố cục HDFS dựa vào) chỉ cho lần chạy chuẩn
    # (--stations all, seed 2021); lần chạy khác thêm hậu tố để không ghi đè.
    run_name = f"{role}_h{H}_l{L}"
    if args.stations != "all":
        run_name += f"_s{args.stations}"
    if train_cfg.seed != tcfg["seed"]:
        run_name += f"_seed{train_cfg.seed}"
    if run_id is not None:
        run_name += f"_{run_id}"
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

    config = {"model": role, "network": net, "horizon": H, "lookback": L, "seed": train_cfg.seed,
              "stations": arr.stations, "n_stations": n_stations, "data_dir": str(data_dir),
              "data_meta_commit": meta["git_commit"], "hparams": hparams, "train": asdict(train_cfg),
              "device": args.device, "stations_arg": args.stations}
    spatial_config = {}
    if spatial is not None:
        spatial_config = {"variant": args.spatial, "run_id": run_id, "metadata_source": "NOAA GHCNh station list",
                          "metadata_sha256": spatial.source_sha256}
        config.update(spatial_config, columns=arr.columns, splits=splits.SPLITS)
    notes = f"checkpoint: {ckpt.as_posix()}"
    acc_path = write_result(
        "vn_spatial_accuracy" if spatial is not None else "vn_accuracy", config,
        {"mse_norm": sc["mse_norm"], "mae_norm": sc["mae_norm"], "n_points": sc["n_points"],
         "per_variable": sc["per_variable"], "best_val_loss": res.best_val_loss,
         "epochs_run": res.epochs_run,
         "epoch_history": res.history, "best_epoch": res.best_epoch},
        out_dir=args.results_dir, notes=notes,
        result_dir=spatial_results / "accuracy" if spatial_results is not None else None)

    inf = measure_inference(model, test_ds, train_cfg.batch_size, args.device)
    write_result(
        "vn_spatial_cost" if spatial is not None else "E4", config,
        {"n_params": res.n_params, "sec_per_epoch": res.sec_per_epoch, "epochs_run": res.epochs_run,
         "train_seconds_total": sum(res.sec_per_epoch), "wall_seconds_total": t_train.seconds,
         "n_points": sc["n_points"], "n_train_samples": len(train_ds), "peak_gpu_mem_mb": res.peak_gpu_mem_mb,
         "latency_ms_per_batch": inf["latency_ms_per_batch"], "samples_per_s": inf["samples_per_s"],
         "network_windows_per_s": inf["samples_per_s"] / (n_stations if args.model != "P" else 1),
         "device": inf["device"], "batch_size": inf["batch_size"]},
        out_dir=args.results_dir, notes=notes,
        result_dir=spatial_results / "cost" if spatial_results is not None else None)
    # Export CPU (FR-ML-9) chạy SAU khi đã ghi kết quả, để export lỗi không làm mất lần huấn luyện.
    # Từ trọng số tốt nhất (train() đã nạp lại best_state vào model): một batch test thật làm ví dụ trace.
    example = torch.stack([test_ds[i][0] for i in range(min(2, len(test_ds)))])
    checkpoint_config = {
        "model": net, "role": role, "n_channels": n_channels, "lookback": L, "horizon": H,
        "hparams": hparams, "channels": arr.channels, "columns": arr.columns, "stations": arr.stations,
        "mean": arr.mean.tolist(), "std": arr.std.tolist(), "data_meta_commit": meta["git_commit"],
        "seed": train_cfg.seed, **spatial_config}
    if spatial is not None:
        checkpoint_config["spatial_metadata"] = {
            "token_to_station": spatial.token_to_station.tolist(),
            "position_features": spatial.position_features.tolist(),
            "distance_bins": spatial.distance_bins.tolist(),
        }
    export_checkpoint(model, checkpoint_config, run_dir, example)
    return acc_path


if __name__ == "__main__":
    main()
