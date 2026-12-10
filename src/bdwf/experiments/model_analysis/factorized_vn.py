"""Tạo bảng so sánh P-V1/P-V4 hoặc P-V4/P-V5 trong một phiên trên tập Việt Nam."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
from pathlib import Path
from statistics import mean
from uuid import uuid4

from bdwf.common.results import FACTORIZED_RESULTS
from bdwf.common.splits import HORIZONS_VN, LOOKBACK

DATA_FILES = ("meta.json", "stats.json", "coverage.json", "wide_values.parquet", "wide_mask.parquet")
HORIZONS_BY_MODE = {"smoke": HORIZONS_VN[:1], "full": HORIZONS_VN}
MODELS = ("P-V1", "P-V4")
_MATCH_FIELDS = ("columns", "splits", "data_meta_commit", "lookback", "train", "hparams", "network", "device")


def dataset_fingerprint(data_dir: Path) -> str:
    """Băm năm file xuất, đọc từng khối để không nạp cả Parquet vào RAM."""
    combined = hashlib.sha256()
    for name in sorted(DATA_FILES):
        digest = hashlib.sha256()
        with (Path(data_dir) / name).open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        combined.update(f"{name}:{digest.hexdigest()}\n".encode("utf-8"))
    return combined.hexdigest()


def session_directory(results_dir: Path, session_id: str) -> Path:
    if not re.fullmatch(r"[0-9a-f]{32}", session_id):
        raise ValueError("session_id phải có 32 ký tự hex viết thường")
    return Path(results_dir) / FACTORIZED_RESULTS / "sessions" / session_id


def comparison_models(metadata_sha256: str | None) -> tuple[str, str]:
    """Phiên có SHA-256 của CSV trạm so P-V4 với P-V5."""
    if metadata_sha256 is None:
        return MODELS
    if not isinstance(metadata_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", metadata_sha256):
        raise ValueError("metadata_sha256 phải có 64 ký tự hex viết thường")
    return "P-V4", "P-V5"


def start_session(results_dir: Path, mode: str, seed: int, dataset_sha256: str, *,
                  metadata_sha256: str | None = None) -> str:
    if mode not in HORIZONS_BY_MODE:
        raise ValueError("mode phải là smoke hoặc full")
    if not re.fullmatch(r"[0-9a-f]{64}", dataset_sha256):
        raise ValueError("dataset_sha256 phải có 64 ký tự hex viết thường")
    comparison_models(metadata_sha256)
    session_id = uuid4().hex
    root = session_directory(results_dir, session_id)
    root.mkdir(parents=True, exist_ok=False)
    manifest = {"session_id": session_id, "mode": mode, "seed": seed, "dataset_sha256": dataset_sha256}
    if metadata_sha256 is not None:
        manifest["metadata_sha256"] = metadata_sha256
    (root / "session.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return session_id


def _index(directory: Path) -> dict[str, dict]:
    records = {}
    for path in sorted(directory.glob("*.json")):
        result = json.loads(path.read_text(encoding="utf-8"))
        run_id = result["config"]["run_id"]
        if run_id in records:
            raise ValueError(f"Trùng run_id {run_id} trong {directory.name}")
        records[run_id] = result
    return records


def _runtime(record: dict) -> tuple:
    env = record["env"]
    return (record["git_commit"], record["git_dirty"], env["hostname"], env["gpu"], env["packages"].get("torch"))


def _summary_rows(root: Path, session_id: str) -> list[dict]:
    session = json.loads((root / "session.json").read_text(encoding="utf-8"))
    if session["session_id"] != session_id or session["mode"] not in HORIZONS_BY_MODE:
        raise ValueError("session.json sai session_id hoặc mode")
    horizons = HORIZONS_BY_MODE[session["mode"]]
    metadata_sha256 = session.get("metadata_sha256")
    models = comparison_models(metadata_sha256)
    expected = {(model, horizon) for model in models for horizon in horizons}

    accuracies, costs = (_index(root / "runs" / kind) for kind in ("accuracy", "cost"))
    if accuracies.keys() != costs.keys():
        raise ValueError("Thiếu bản ghi độ chính xác hoặc chi phí để ghép theo run_id")

    rows = {}
    reference_config, reference_runtime = None, None
    points = {}
    for run_id, accuracy in accuracies.items():
        cost = costs[run_id]
        cfg = accuracy["config"]
        acc_metrics, cost_metrics = accuracy["metrics"], cost["metrics"]
        model, horizon = cfg["model"], cfg["horizon"]
        key = (model, horizon)
        if key not in expected or key in rows:
            raise ValueError(f"Lượt chạy trùng hoặc ngoài ma trận phiên: {key}")
        if cfg != cost["config"] or _runtime(accuracy) != _runtime(cost):
            raise ValueError(f"Bản ghi độ chính xác và chi phí có cấu hình khác nhau: {run_id}")
        for field in ("session_id", "dataset_sha256", "seed"):
            if cfg[field] != session[field]:
                raise ValueError(f"{key} không khớp {field} trong session.json")
        if model == "P-V5":
            if cfg.get("metadata_sha256") != metadata_sha256:
                raise ValueError(f"{key} không khớp metadata_sha256 trong session.json")
            if cfg.get("variant") != "position" or cfg.get("factorized") is not True:
                raise ValueError(f"{key} cần variant=position và factorized=true")
        if cfg["lookback"] != LOOKBACK:
            raise ValueError(f"{key} phải dùng lookback={LOOKBACK}")
        if session["mode"] == "smoke" and cfg["train"]["epochs"] != 1:
            raise ValueError("Chế độ smoke cần đúng 1 epoch")

        if reference_config is None:
            reference_config, reference_runtime = cfg, _runtime(accuracy)
        for field in _MATCH_FIELDS:
            if cfg[field] != reference_config[field]:
                raise ValueError(f"{key} khác {field} so với các lượt còn lại")
        if _runtime(accuracy) != reference_runtime:
            raise ValueError(f"{key} khác phiên bản mã hoặc môi trường đo")

        n_points = acc_metrics["n_points"]
        if n_points <= 0 or n_points != cost_metrics["n_points"] or n_points != points.setdefault(horizon, n_points):
            raise ValueError(f"{key} thiếu điểm chấm hoặc không khớp n_points")
        rows[key] = {
            "session_id": session_id, "mode": session["mode"], "run_id": run_id,
            "model": model, "horizon": horizon, "horizon_days": horizon * 3 // 24, "seed": cfg["seed"],
            "dataset_sha256": cfg["dataset_sha256"], "n_points": n_points, "mse_norm": acc_metrics["mse_norm"],
            "temperature_rmse": acc_metrics["per_variable"]["temperature"]["rmse_phys"],
            "n_params": cost_metrics["n_params"], "epochs_run": len(cost_metrics["sec_per_epoch"]),
            "sec_per_epoch_mean": mean(cost_metrics["sec_per_epoch"]),
            "peak_gpu_mem_mb": cost_metrics["peak_gpu_mem_mb"],
            "network_windows_per_s": cost_metrics["network_windows_per_s"],
            "inference_batch_size": cost_metrics["batch_size"],
        }

    missing = expected - rows.keys()
    if missing:
        raise ValueError(f"Phiên {session['mode']} thiếu lượt chạy: {sorted(missing)}")

    extra_params = 0 if metadata_sha256 is None else 4 * reference_config["hparams"].get("d_model", 512)
    for horizon in horizons:
        reference, candidate = (rows[(model, horizon)] for model in models)
        if candidate["n_params"] != reference["n_params"] + extra_params:
            raise ValueError(f"{models[0]} và {models[1]} chênh lệch n_params sai ở horizon {horizon}")
        if candidate["inference_batch_size"] != reference["inference_batch_size"]:
            raise ValueError(f"{models[0]} và {models[1]} khác inference_batch_size ở horizon {horizon}")
    return [rows[(model, horizon)] for horizon in horizons for model in models]


def write_summary(results_dir: Path, session_id: str) -> Path:
    root = session_directory(results_dir, session_id)
    rows = _summary_rows(root, session_id)
    output = root / "summary.csv"
    with output.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    return output


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", type=Path, default=Path("results"))
    parser.add_argument("--session", required=True, help="ID của phiên cần tổng hợp")
    args = parser.parse_args(argv)
    try:
        print(write_summary(args.results_dir, args.session))
    except (OSError, ValueError, KeyError, TypeError) as exc:
        parser.exit(1, f"Phiên factorized: {exc}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
