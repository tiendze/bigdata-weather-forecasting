"""Code nhóm viết (không thuộc thuml).

Kiểm tra checkpoint export (FR-ML-9, Phase 4) nạp và chạy được trên CPU, rồi ghi bằng chứng vào repo:

    python scripts/check_checkpoints.py [--checkpoints-dir checkpoints] [--data data/vn_3h]
        [--results-dir results] [--n-windows 3]

Với mọi thư mục trực tiếp dưới `--checkpoints-dir` có `model.ts` (gồm cả chạy hậu tố `_s10`, `_s20`):
1. nạp `model.ts` bằng `torch.jit.load(map_location="cpu")` (bộ lọc cảnh báo deprecated nằm ở `bdwf.ml.export`);
2. kiểm `config.json` có đủ khóa REQUIRED_KEYS;
3. chạy forward trên cửa sổ THẬT của tập test trong `--data` (`n_windows` cửa sổ rải đều: đầu, giữa, cuối), cùng đầu vào
   đã z-score như lúc huấn luyện (`load_vn_arrays`, `window_starts`, tập trạm lấy từ `config.json`);
4. nếu có `test_preds.npz` (do `run_vn --save-preds` ghi từ GPU) thì so đầu ra CPU với `pred` đã lưu ở cùng chỉ số cửa sổ.
   Bố cục npz là wide (N, H, S*K) cho cả A, B, P (N = số cửa sổ test theo thứ tự `window_starts`); A/B chạy từng trạm s với
   cột `s*K:(s+1)*K`, P chạy mọi cột.
Đạt khi: hình đầu ra (B, H, n_channels), hữu hạn, và (nếu có npz) max|CPU - GPU| <= TOLERANCE_ABS.
Kết quả ghi bằng `write_result("vn_ckpt_check", ...)` vào `<results-dir>/models/vietnam/checks/`; thoát mã 1 nếu có checkpoint hỏng.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Callable

import numpy as np
import torch

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

from bdwf.common.results import write_result  # noqa: E402
from bdwf.common.splits import split_index_range  # noqa: E402
from bdwf.ml.export import load_torchscript_cpu  # noqa: E402
from bdwf.ml.vn_data import VNArrays, load_vn_arrays  # noqa: E402
from bdwf.ml.windows import slice_window, window_starts  # noqa: E402

REQUIRED_KEYS = ("model", "role", "n_channels", "lookback", "horizon", "channels", "data_meta_commit", "code_commit",
                 "mean", "std", "columns")
# Sai khác tuyệt đối tối đa giữa CPU (TorchScript) và GPU (eager) trên đầu ra đã z-score. Sai khác CPU/GPU chỉ do thứ tự
# cộng float32 nên rất nhỏ; 1e-4 là dung sai rộng nhưng vẫn bắt được trọng số/chuẩn hóa/bố cục cột sai (lệch cỡ 1e-2 trở lên).
TOLERANCE_ABS = 1e-4
NORM_ATOL = 1e-6    # mean/std trong config.json phải khớp stats.json của tập đang đọc

ArraysLoader = Callable[[list[str] | None], VNArrays]


def _record(name: str, role, status: str, reason: str | None = None, out_shape=None, diff=None, n_windows: int = 0) -> dict:
    return {"name": name, "role": role, "status": status, "reason": reason,
            "out_shape": None if out_shape is None else [int(v) for v in out_shape],
            "max_abs_diff_vs_gpu": diff, "n_windows": n_windows}


def _fail(name: str, role, reason: str, **kw) -> dict:
    return _record(name, role, "fail", reason, **kw)


def check_checkpoint(ckpt_dir: str | Path, get_arrays: ArraysLoader, n_windows: int = 3) -> dict:
    """Kiểm một thư mục checkpoint; trả về {name, role, status, reason, out_shape, max_abs_diff_vs_gpu, n_windows}.

    `get_arrays(stations)` trả `VNArrays` cho tập trạm trong config (None = mọi trạm); lỗi bất kỳ khi nạp/chạy được ghi
    thành status "fail" kèm lý do thay vì làm dừng cả lượt kiểm."""
    d = Path(ckpt_dir)
    cfg_path = d / "config.json"
    if not cfg_path.is_file():
        return _fail(d.name, None, "thiếu config.json")
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    role = cfg.get("role")
    missing = [k for k in REQUIRED_KEYS if k not in cfg]
    if missing:
        return _fail(d.name, role, f"config.json thiếu khóa: {missing}")
    if role not in ("A", "B", "P"):
        return _fail(d.name, role, f"role không hợp lệ: {role!r}")
    try:
        return _check(d, cfg, get_arrays, n_windows)
    except Exception as e:  # noqa: BLE001  ghi lại thành fail để một checkpoint hỏng không che các checkpoint còn lại
        return _fail(d.name, role, f"{type(e).__name__}: {e}")


def _check(d: Path, cfg: dict, get_arrays: ArraysLoader, n_windows: int) -> dict:
    name, role = d.name, cfg["role"]
    arr = get_arrays(cfg.get("stations"))
    if list(arr.columns) != list(cfg["columns"]):
        return _fail(name, role, "cột của dữ liệu khác columns trong config.json")
    if not (np.allclose(arr.mean, cfg["mean"], atol=NORM_ATOL) and np.allclose(arr.std, cfg["std"], atol=NORM_ATOL)):
        return _fail(name, role, "mean/std trong config.json khác stats.json của dữ liệu")

    L, H = int(cfg["lookback"]), int(cfg["horizon"])
    starts = window_starts(len(arr.ts), L, H, split_index_range(arr.ts, "test"))
    if len(starts) == 0:
        return _fail(name, role, "không có cửa sổ test")
    idx = np.unique(np.linspace(0, len(starts) - 1, n_windows).round().astype(int))
    x = np.stack([slice_window(arr.values, int(starts[i]), L, H)[0] for i in idx])          # (B, L, C_wide)

    model = load_torchscript_cpu(d / "model.ts")
    n_ch, n_st, K = int(cfg["n_channels"]), len(arr.stations), len(arr.channels)
    with torch.no_grad():
        if role == "P":
            out = model(torch.from_numpy(x))
            shapes, wide = [tuple(out.shape)], out.numpy()
        else:   # A/B: mỗi trạm một lần chạy, cột s*K:(s+1)*K
            outs = [model(torch.from_numpy(np.ascontiguousarray(x[:, :, s * K:(s + 1) * K]))) for s in range(n_st)]
            shapes, wide = [tuple(o.shape) for o in outs], np.concatenate([o.numpy() for o in outs], axis=2)
    out_shape = shapes[0]
    if any(s != (len(idx), H, n_ch) for s in shapes):
        return _fail(name, role, f"hình đầu ra {shapes[0]} khác (B, H, n_channels) = {(len(idx), H, n_ch)}",
                     out_shape=out_shape, n_windows=len(idx))
    if not np.isfinite(wide).all():
        return _fail(name, role, "đầu ra có NaN/Inf", out_shape=out_shape, n_windows=len(idx))

    diff = None
    npz_path = d / "test_preds.npz"
    if npz_path.is_file():
        with np.load(npz_path) as z:
            pred = z["pred"]
        if pred.shape != (len(starts), H, len(arr.columns)):
            return _fail(name, role, f"test_preds.npz có hình {pred.shape}, kỳ vọng {(len(starts), H, len(arr.columns))}",
                         out_shape=out_shape, n_windows=len(idx))
        diff = float(np.abs(wide - pred[idx]).max())
        if not diff <= TOLERANCE_ABS:
            return _fail(name, role, f"max|CPU - GPU| = {diff:.3g} > {TOLERANCE_ABS:g}", out_shape=out_shape, diff=diff,
                         n_windows=len(idx))
    return _record(name, role, "ok", out_shape=out_shape, diff=diff, n_windows=len(idx))


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Kiểm tra checkpoint export nạp và chạy được trên CPU, ghi vn_ckpt_check")
    p.add_argument("--checkpoints-dir", default="checkpoints")
    p.add_argument("--data", default="data/vn_3h")
    p.add_argument("--results-dir", default="results")
    p.add_argument("--n-windows", type=int, default=3, help="số cửa sổ test rải đều (đầu, giữa, cuối)")
    return p


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    ckpt_root, data_dir = Path(args.checkpoints_dir), Path(args.data)
    dirs = sorted(p for p in ckpt_root.iterdir() if p.is_dir() and (p / "model.ts").is_file()) if ckpt_root.is_dir() else []

    cache: dict[tuple | None, VNArrays] = {}

    def get_arrays(stations: list[str] | None) -> VNArrays:
        key = None if stations is None else tuple(stations)
        if key not in cache:
            cache[key] = load_vn_arrays(data_dir, None if stations is None else list(stations))
        return cache[key]

    records = [check_checkpoint(d, get_arrays, args.n_windows) for d in dirs]
    n_ok = sum(r["status"] == "ok" for r in records)
    all_ok = bool(records) and n_ok == len(records)

    print(f"{'checkpoint':<20}{'role':<6}{'status':<8}{'out_shape':<18}{'max|CPU-GPU|':<14}ghi chú")
    for r in records:
        diff = "-" if r["max_abs_diff_vs_gpu"] is None else f"{r['max_abs_diff_vs_gpu']:.2e}"
        print(f"{r['name']:<20}{str(r['role']):<6}{r['status']:<8}{str(r['out_shape']):<18}{diff:<14}{r['reason'] or ''}")
    print(f"n_checked={len(records)} n_ok={n_ok} all_ok={all_ok}")
    if not records:
        print(f"LỖI: không có thư mục nào chứa model.ts dưới {ckpt_root}", file=sys.stderr)

    path = write_result(
        "vn_ckpt_check",
        config={"checkpoints_dir": ckpt_root.as_posix(), "data_dir": data_dir.as_posix(), "n_windows": args.n_windows,
                "device": "cpu", "tolerance_abs": TOLERANCE_ABS, "norm_atol": NORM_ATOL,
                "required_config_keys": list(REQUIRED_KEYS), "split": "test"},
        metrics={"n_checked": len(records), "n_ok": n_ok, "all_ok": all_ok, "checkpoints": records},
        out_dir=args.results_dir,
        notes=(f"Nạp model.ts trên CPU, forward cửa sổ test thật; so với pred GPU trong test_preds.npz khi có "
               f"(dung sai tuyệt đối {TOLERANCE_ABS:g} trên đầu ra z-score). max_abs_diff_vs_gpu = null khi không có npz."))
    print(f"Đã ghi {path.as_posix()}")
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
