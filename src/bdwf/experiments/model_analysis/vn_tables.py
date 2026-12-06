"""Code nhóm viết (không thuộc thuml).

Bảng độ chính xác và chi phí của Baseline A / B / Proposed trên tập Việt Nam (G4, FR-ML-3..6, E4).

Đầu vào (do bdwf.ml.run_vn ghi qua bdwf.common.results.write_result):
    results/models/vietnam/runs/*.json   mse_norm, mae_norm, n_points, per_variable{kênh: mae_phys, rmse_phys, ...}
    results/benchmarks/E4/*.json            n_params, sec_per_epoch, epochs_run, train_seconds_total, peak_gpu_mem_mb, ...
Đầu ra (CLI):
    results/models/vietnam/summary/accuracy.csv      mỗi dòng một (model, horizon), có result_file trỏ về file JSON nguồn
    results/models/vietnam/summary/cost.csv          mỗi dòng một (model, horizon): chi phí huấn luyện và suy luận

Quy tắc chọn bản ghi (Controller Ruling): hai bảng này CHỈ là cấu hình chuẩn:
    - lookback == LOOKBACK (96);
    - seed == STANDARD_SEED (2021, bằng `train.params.seed` trong config/vn_models.yaml);
    - toàn bộ trạm: `config.stations_arg == "all"` (run_vn ghi lại giá trị `--stations`). Bản ghi cũ không có khóa
      này KHÔNG phải chuẩn (không suy ra từ số trạm).
Bản ghi khác lookback/trạm/seed (phân tích Task 7) bị bỏ qua ở đây. Nếu một (model, horizon) có nhiều bản ghi chuẩn
thì lấy bản có `timestamp_utc` mới nhất; hòa thì lấy file có tên sắp xếp sau cùng (quyết định xác định).
Nhãn model = chữ cái vai trò A (iTransformer theo trạm), B (DLinear theo trạm), P (Proposed, iTransformer gộp trạm).

Công bằng (CLAUDE.md mục 3): trong bảng độ chính xác, các model của cùng một horizon phải có cùng n_points (cùng
tập điểm đích có mask = 1) và cùng data_meta_commit (cùng dữ liệu); khác nhau thì ValueError, không sửa ngầm.

Chạy: python -m bdwf.experiments.vn_tables [--results-dir results] [--out-dir results/models/vietnam/summary]
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pandas as pd

from bdwf.common.results import result_files
from bdwf.common.splits import LOOKBACK

STANDARD_SEED = 2021
MODEL_ORDER = ["A", "B", "P"]
_ACC_BASE = ["model", "horizon", "mse_norm", "mae_norm"]
_ACC_TAIL = ["n_points", "result_file"]
_COST_COLS = ["model", "horizon", "n_params", "sec_per_epoch_mean", "epochs_run", "train_seconds_total",
              "peak_gpu_mem_mb", "latency_ms_per_batch", "samples_per_s", "network_windows_per_s", "device",
              "result_file"]
_RUN_COLS = ["model", "horizon", "lookback", "seed", "stations_arg", "n_stations", "data_meta_commit", "device",
             "batch_size", "timestamp_utc", "git_commit", "result_file", "metrics"]


def load_runs(results_dir: Path, experiment: str) -> pd.DataFrame:
    """Đọc bản ghi theo mã thí nghiệm thành bảng phẳng, mỗi file một dòng.

    Cột: model (A/B/P), horizon, lookback, seed, stations_arg (None nếu bản ghi cũ), n_stations, data_meta_commit,
    device, batch_size, timestamp_utc, git_commit, result_file (đường dẫn với dấu `/`), metrics (dict nguyên bản). Thư mục thiếu -> bảng rỗng.
    """
    rows = []
    for path in result_files(results_dir, experiment):
        rec = json.loads(path.read_text(encoding="utf-8"))
        if rec.get("experiment") != experiment:
            continue
        cfg = rec["config"]
        rows.append({"model": cfg["model"], "horizon": int(cfg["horizon"]), "lookback": int(cfg["lookback"]),
                     "seed": cfg["seed"], "stations_arg": cfg.get("stations_arg"),
                     "n_stations": int(cfg.get("n_stations", len(cfg["stations"]))),
                     "data_meta_commit": cfg["data_meta_commit"], "device": cfg.get("device"),
                     "batch_size": cfg.get("train", {}).get("batch_size"),
                     "timestamp_utc": rec["timestamp_utc"], "git_commit": rec.get("git_commit"),
                     "result_file": path.as_posix(), "metrics": rec["metrics"]})
    return pd.DataFrame(rows, columns=_RUN_COLS)


def _standard_latest(runs: pd.DataFrame) -> pd.DataFrame:
    """Giữ bản ghi cấu hình chuẩn, mỗi (model, horizon) bản mới nhất; sắp theo model (A,B,P) rồi horizon."""
    if runs.empty:
        return runs
    std = runs[(runs["lookback"] == LOOKBACK) & (runs["seed"] == STANDARD_SEED) & (runs["stations_arg"] == "all")]
    std = std.sort_values(["timestamp_utc", "result_file"]).drop_duplicates(["model", "horizon"], keep="last")
    order = {m: i for i, m in enumerate(MODEL_ORDER)}
    std = std.assign(_o=std["model"].map(lambda m: order.get(m, len(order))))
    return std.sort_values(["_o", "horizon"]).drop(columns="_o").reset_index(drop=True)


def _check_fair(std: pd.DataFrame) -> None:
    """Cùng horizon: n_points và data_meta_commit phải giống nhau giữa các model."""
    for col in ("n_points", "data_meta_commit"):
        vals = std["metrics"].map(lambda m: m["n_points"]) if col == "n_points" else std[col]
        for h, g in std.assign(_v=vals).groupby("horizon"):
            if g["_v"].nunique() > 1:
                detail = ", ".join(f"{m}={v}" for m, v in zip(g["model"], g["_v"]))
                raise ValueError(f"Không công bằng ở horizon {h}: {col} khác nhau giữa các model ({detail})")


def build_accuracy_table(results_dir: Path) -> pd.DataFrame:
    """Bảng độ chính xác: mỗi dòng một (model, horizon) cấu hình chuẩn.

    Cột: model, horizon, mse_norm, mae_norm, <kênh>_mae_phys, <kênh>_rmse_phys (chỉ kênh có số vật lý; sin/cos của
    hướng gió không có; None -> NaN), n_points, result_file. ValueError nếu cùng horizon mà n_points hoặc
    data_meta_commit khác nhau giữa các model. Không có bản ghi -> bảng rỗng với các cột cơ bản.
    """
    std = _standard_latest(load_runs(results_dir, "vn_accuracy"))
    if std.empty:
        return pd.DataFrame(columns=_ACC_BASE + _ACC_TAIL)
    _check_fair(std)
    channels: list[str] = []
    for m in std["metrics"]:
        for ch, v in m["per_variable"].items():
            if v.get("mae_phys") is not None and ch not in channels:
                channels.append(ch)
    rows = []
    for _, r in std.iterrows():
        m = r["metrics"]
        row = {"model": r["model"], "horizon": r["horizon"], "mse_norm": m["mse_norm"], "mae_norm": m["mae_norm"]}
        for ch in channels:
            v = m["per_variable"].get(ch, {})
            for k in ("mae_phys", "rmse_phys"):
                row[f"{ch}_{k}"] = float("nan") if v.get(k) is None else v[k]
        row.update(n_points=m["n_points"], result_file=r["result_file"])
        rows.append(row)
    return pd.DataFrame(rows)


def build_cost_table(results_dir: Path) -> pd.DataFrame:
    """Bảng chi phí (E4): mỗi dòng một (model, horizon), lấy bản E4 chuẩn mới nhất.

    Cột: model, horizon, n_params, sec_per_epoch_mean, epochs_run, train_seconds_total, peak_gpu_mem_mb,
    latency_ms_per_batch, samples_per_s, network_windows_per_s, device, result_file. peak_gpu_mem_mb là NaN khi
    chạy CPU. Không có bản ghi -> bảng rỗng với các cột trên. ValueError nếu n_points hoặc data_meta_commit của bản
    E4 được chọn khác bản vn_accuracy được chọn cùng (model, horizon) (hai bản không cùng một lần chạy).
    """
    std = _standard_latest(load_runs(results_dir, "E4"))
    acc = _standard_latest(load_runs(results_dir, "vn_accuracy"))
    acc_by = {(r["model"], r["horizon"]): r for _, r in acc.iterrows()}
    rows = []
    for _, r in std.iterrows():
        m = r["metrics"]
        a = acc_by.get((r["model"], r["horizon"]))
        if a is not None:
            for col, e4_val, acc_val in (("n_points", m["n_points"], a["metrics"]["n_points"]),
                                         ("data_meta_commit", r["data_meta_commit"], a["data_meta_commit"])):
                if e4_val != acc_val:
                    raise ValueError(f"E4 và vn_accuracy không khớp ở model {r['model']}, horizon {r['horizon']}: "
                                     f"{col} {e4_val} != {acc_val}")
        spe = m["sec_per_epoch"]
        rows.append({"model": r["model"], "horizon": r["horizon"], "n_params": m["n_params"],
                     "sec_per_epoch_mean": sum(spe) / len(spe) if spe else float("nan"),
                     "epochs_run": m["epochs_run"], "train_seconds_total": m["train_seconds_total"],
                     "peak_gpu_mem_mb": m["peak_gpu_mem_mb"], "latency_ms_per_batch": m["latency_ms_per_batch"],
                     "samples_per_s": m["samples_per_s"], "network_windows_per_s": m["network_windows_per_s"],
                     "device": m["device"], "result_file": r["result_file"]})
    return pd.DataFrame(rows, columns=_COST_COLS)


def main(argv: list[str] | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    ap = argparse.ArgumentParser(description="Bảng độ chính xác và chi phí A/B/Proposed trên tập Việt Nam")
    ap.add_argument("--results-dir", default="results", help="thư mục gốc chứa kết quả Việt Nam và E4/")
    ap.add_argument("--out-dir", default="results/models/vietnam/summary", help="thư mục ghi accuracy.csv và cost.csv")
    args = ap.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):  # stdout bị pipe trên Windows mặc định cp1252, không in được tiếng Việt
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")

    acc = build_accuracy_table(Path(args.results_dir))
    cost = build_cost_table(Path(args.results_dir))
    if acc.empty or cost.empty:
        sys.exit(f"LỖI: thiếu bản ghi chuẩn vn_accuracy/E4 (lookback {LOOKBACK}, seed {STANDARD_SEED}, stations_arg \"all\") "
                 f"trong {args.results_dir}")
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    acc.to_csv(out / "accuracy.csv", index=False)
    cost.to_csv(out / "cost.csv", index=False)
    for name, t in (("accuracy.csv", acc), ("cost.csv", cost)):
        if len(t) != 12:
            print(f"CẢNH BÁO: {name} kỳ vọng 12 dòng (3 model x 4 horizon), thực tế {len(t)}", file=sys.stderr)
    print(f"Đã ghi {len(acc)} dòng vào {out / 'accuracy.csv'} và {len(cost)} dòng vào {out / 'cost.csv'}")
    return acc, cost


if __name__ == "__main__":
    main()
